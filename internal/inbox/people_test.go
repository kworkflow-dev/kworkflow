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
	"slices"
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
	// groupsErr and groupsRefused make the lookup of a person's groups fail or refuse.
	groupsErr     error
	groupsRefused string
	// pushed are groups that the lookup of a person's groups gives besides the record's own.
	pushed []string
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

// Groups gives the record's own groups and pushed, and what groupsErr and groupsRefused say.
func (r records) Groups(_ context.Context, p *v1alpha1.Person) ([]string, string, error) {
	groups := slices.Clone(r.pushed)
	for _, g := range p.Spec.Groups {
		groups = append(groups, string(g))
	}
	slices.Sort(groups)
	return groups, r.groupsRefused, r.groupsErr
}

// named are records of users that list no account and no group.
func named(users ...string) records {
	answers := map[string]people.Answer{}
	for _, user := range users {
		answers[user] = record(user)
	}
	return records{answers: answers}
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
			"alice": record("alice"),
			"bob":   {Refused: refusalReason},
		}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	tasks := func(token, as string) *httptest.ResponseRecorder { return callFor(mux, "/v1/tasks", token, "", as) }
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
	require.Contains(t, log.String(), `"msg":"person refused","audit":true,"person":"bob","reason":"`+refusalReason)

	for name, w := range map[string]*httptest.ResponseRecorder{
		"static token with a record":    tasks("alice-token", ""),
		"static token without a record": tasks("carol-token", ""),
		"OIDC sign-in without a record": tasks(sign(standard(map[string]any{"sub": "carol"})), ""),
		"bridge with a record":          tasks("bridge-token", "alice"),
		"reader without a record":       tasks("bridge-token", "carol"),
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
	for _, as := range []string{"", "bob"} {
		require.Equal(t, http.StatusServiceUnavailable, callFor(mux, "/v1/tasks", "alice-token", "", as).Code, as)
	}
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

// The groups of a person are the ones that the people index gives, and a refusal or a failure there refuses
// or stops the person, with the reason in the log and none in the answer.
func TestTheGroupsOfAPersonComeFromThePeopleIndex(t *testing.T) {
	slack := slackAccount("T1/U1")
	for name, c := range map[string]struct {
		records records
		err     error
	}{
		"groups":  {records{pushed: []string{"pocket-id:Site Team"}}, nil},
		"refused": {records{groupsRefused: "the Person alice is in more than 200 pushed groups"}, errRefused},
		"failed":  {records{groupsErr: people.ErrOld}, errUnavailable},
	} {
		c.records.answers = map[string]people.Answer{"alice": aliceRecord()}
		c.records.accounts = map[v1alpha1.Account]people.Answer{slack: aliceRecord()}
		var log bytes.Buffer
		ib := &Inbox{People: c.records, Logger: slog.New(slog.NewJSONHandler(&log, nil))}
		who, found, err := ib.Account(t.Context(), "slack", "T1/U1")
		require.ErrorIs(t, err, c.err, name)
		if c.err == nil {
			require.True(t, found)
			require.Equal(t, []string{"ops", "pocket-id:Site Team"}, who.Groups, "the groups are the lookup's, not the record's alone")
		}
		if c.records.groupsRefused != "" {
			require.Contains(t, log.String(), c.records.groupsRefused)
		}
	}
}
