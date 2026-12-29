package inbox

import (
	"bytes"
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// records answers a lookup by name or by account, and with err while the records aren't listed.
type records struct {
	answers  map[string]people.Answer
	accounts map[v1alpha1.Account]people.Answer
	err      error
	// accountErr fails a lookup by account alone.
	accountErr error
}

func (r records) Account(_ context.Context, account v1alpha1.Account) (people.Answer, error) {
	return r.accounts[account], cmp.Or(r.accountErr, r.err)
}

func (r records) Holds(_ context.Context, system v1alpha1.AccountSystem) (bool, error) {
	for account := range r.accounts {
		if account.System == system {
			return true, r.err
		}
	}
	return false, r.err
}

func (r records) Lookup(_ context.Context, user string) (people.Answer, error) {
	return r.answers[user], r.err
}

const refusalReason = "the Person bob is suspended"

// Bob's record is suspended. Alice has a record, and carol has none. Each entrance refuses
// bob, with a reason in the log that the answer doesn't carry, and lets the others in.
func TestASuspendedPersonIsRefusedAtEveryEntrance(t *testing.T) {
	o, sign := testIssuer(t)
	o.UserClaim, o.UserPrefix = "sub", ""
	var log bytes.Buffer
	ib := &Inbox{
		Temporal: &fakeTemporal{}, OIDC: o, Impersonation: anyone{}, Logger: slog.New(slog.NewJSONHandler(&log, nil)),
		Tokens: Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}, "carol-token": {User: "carol"}, "bridge-token": {User: "bridge"}},
		People: records{answers: map[string]people.Answer{
			"alice": {Person: &v1alpha1.Person{}},
			"bob":   {Refused: refusalReason},
		}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	tasks := func(token, as string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		if as != "" {
			r.Header.Set("Impersonate-User", as)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	codec := func(token string) error {
		r := httptest.NewRequest(http.MethodPost, "/codec/decode", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		_, err := ib.Authorize(r, ir.Policy{Users: []string{"alice", "bob", "carol"}})
		return err
	}

	for name, w := range map[string]*httptest.ResponseRecorder{
		"static token": tasks("bob-token", ""),
		"OIDC sign-in": tasks(sign(standard(map[string]any{"sub": "bob"})), ""),
		"bridge":       tasks("bridge-token", "bob"),
	} {
		require.Equal(t, http.StatusForbidden, w.Code, name)
		require.Equal(t, PersonRefused, w.Header().Get(httpx.ReasonHeader), name)
		require.JSONEq(t, `{"error": "this person may not use kworkflow. Ask an administrator"}`, w.Body.String(), name)
	}
	require.ErrorIs(t, codec("bob-token"), errRefused)
	require.Contains(t, log.String(), refusalReason)

	for name, w := range map[string]*httptest.ResponseRecorder{
		"static token with a record":    tasks("alice-token", ""),
		"static token without a record": tasks("carol-token", ""),
		"OIDC sign-in without a record": tasks(sign(standard(map[string]any{"sub": "carol"})), ""),
		"bridge with a record":          tasks("bridge-token", "alice"),
		"bridge without a record":       tasks("bridge-token", "carol"),
	} {
		require.Equal(t, http.StatusOK, w.Code, name+": "+w.Body.String())
	}
	require.NoError(t, codec("alice-token"))
	require.NoError(t, codec("carol-token"))
}

// Until the records are listed, nobody is let in as "no record", and the answer is 503.
func TestNobodySignsInBeforeThePeopleAreListed(t *testing.T) {
	ib := &Inbox{Temporal: &fakeTemporal{}, Impersonation: anyone{}, Logger: slog.New(slog.DiscardHandler),
		Tokens: Tokens{"alice-token": {User: "alice"}}, People: records{err: people.ErrNotListed}}
	mux := http.NewServeMux()
	ib.Routes(mux)
	require.Equal(t, http.StatusServiceUnavailable, call(mux, http.MethodGet, "/v1/tasks", "alice-token", "").Code)
	r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
	r.Header.Set("Authorization", "Bearer alice-token")
	r.Header.Set("Impersonate-User", "bob")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestLoadTokensRefusesReservedNames(t *testing.T) {
	for _, content := range []string{
		`{"t": {"user": "system:admin"}}`,
		`{"t": {"user": "kworkflow:slack-bridge"}}`,
		`{"t": {"user": "machine:ci"}}`,
		`{"t": {"user": "alice", "groups": ["dev", "system:masters"]}}`,
		`{"t": {"user": "alice", "groups": ["machine:ci"]}}`,
	} {
		path := filepath.Join(t.TempDir(), "tokens.json")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		_, err := LoadTokens(t.Context(), path, slog.New(slog.DiscardHandler))
		require.ErrorContains(t, err, "reserved", content)
	}
}
