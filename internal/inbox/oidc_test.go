package inbox

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/temporal"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const issuer = "https://idp.example"

func testIssuer(t *testing.T) (*OIDC, func(claims map[string]any) string) {
	t.Helper()
	return testIssuerAt(t, issuer)
}

// testIssuerAt signs ID tokens and verifies them as the inbox would for issuer, with no discovery.
func testIssuerAt(t *testing.T, issuer string) (*OIDC, func(claims map[string]any) string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	require.NoError(t, err)
	verifier := oidc.NewVerifier(issuer, &oidc.StaticKeySet{PublicKeys: []crypto.PublicKey{key.Public()}}, verifierConfig)
	sign := func(claims map[string]any) string {
		token, err := jwt.Signed(signer).Claims(claims).Serialize()
		require.NoError(t, err)
		return token
	}
	o := &OIDC{Issuer: issuer, clientIDs: []string{"inbox", "kw"}, UserClaim: "email", GroupsClaim: "groups", GroupsPrefix: "oidc:"}
	o.verifier.Store(verifier)
	return o, sign
}

func standard(overrides map[string]any) map[string]any {
	claims := map[string]any{
		"iss": issuer, "aud": "inbox", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(),
		"email": "alice@example.com", "groups": []string{"team-a", "reviewers"},
	}
	for k, v := range overrides {
		if v == nil {
			delete(claims, k)
		} else {
			claims[k] = v
		}
	}
	return claims
}

func TestOIDCIdentifiesFromTheConfiguredClaims(t *testing.T) {
	o, sign := testIssuer(t)
	bearer := func(token string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		return r
	}
	id, err := o.identify(bearer(sign(standard(nil))))
	require.NoError(t, err)
	require.Equal(t, Identity{User: "alice@example.com", Groups: []string{"oidc:team-a", "oidc:reviewers"}}, id)

	for name, token := range map[string]string{
		"unverified email":      sign(standard(map[string]any{"email_verified": false})),
		"email_verified text":   sign(standard(map[string]any{"email_verified": "true"})),
		"another audience":      sign(standard(map[string]any{"aud": "someone-else"})),
		"another issuer":        sign(standard(map[string]any{"iss": "https://evil.example"})),
		"expired":               sign(standard(map[string]any{"exp": time.Now().Add(-time.Minute).Unix()})),
		"no user claim":         sign(standard(map[string]any{"email": nil})),
		"not a token":           "secret",
		"signed by a stranger":  func() string { _, s := testIssuer(t); return s(standard(nil)) }(),
		"over the length limit": sign(standard(map[string]any{"pad": strings.Repeat("a", maxOIDCToken)})),
	} {
		_, err := o.identify(bearer(token))
		require.Error(t, err, name)
	}
}

func TestOIDCAcceptsEachOfItsClients(t *testing.T) {
	o, sign := testIssuer(t)
	for name, c := range map[string]struct {
		aud any
		ok  bool
	}{
		"the web page's":   {"inbox", true},
		"kw's":             {"kw", true},
		"one of several":   {[]string{"other", "kw"}, true},
		"another client's": {"other", false},
		"part of a name":   {"inbox,kw", false},
		"empty":            {"", false},
		"none":             {nil, false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+sign(standard(map[string]any{"aud": c.aud})))
		_, err := o.identify(r)
		require.Equal(t, c.ok, err == nil, "%s: %v", name, err)
	}

	o.clientIDs = nil
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer "+sign(standard(nil)))
	_, err := o.identify(r)
	require.ErrorContains(t, err, "not for a client of the inbox")
}

func TestOIDCReadsAccountsInOtherSystemsFromTheirClaims(t *testing.T) {
	o, sign := testIssuer(t)
	o.AccountClaims = map[string]string{"github": "github_login", "githubID": "github_id", "kubernetes": "k8s_user"}
	accounts := func(claims map[string]any) map[string]string {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+sign(standard(claims)))
		id, err := o.identify(r)
		require.NoError(t, err)
		return id.Accounts
	}
	require.Equal(t, map[string]string{"github": "octocat", "githubID": "583231"},
		accounts(map[string]any{"github_login": " octocat\n", "github_id": 583231, "k8s_user": 7}), "a login is trimmed, and a number names no account but an ID")
	for claim, want := range map[any]string{
		"583231": "583231", "9223372036854775807": "9223372036854775807", 123456789012: "123456789012",
		"0583231": "", "+583231": "", "583231.0": "", "５８３２３１": "", " 583231": "", "583231\n": "", "octocat": "", "": "",
		"92233720368547758070": "", 0: "", -5: "", 1.5: "", uint64(1)<<53 + 1: "", true: "",
	} {
		require.Equal(t, want, accounts(map[string]any{"github_id": claim})["githubID"], "%v", claim)
	}
	require.True(t, (&Inbox{OIDC: o}).Maps("github"))
	require.True(t, (&Inbox{OIDC: &OIDC{AccountClaims: map[string]string{"githubID": "github_id"}}}).Maps("github"))
	require.False(t, (&Inbox{OIDC: o}).Maps("gitlab"))
}

// A username from any claim but email names the issuer, as the Kubernetes API server's
// does, so it can't pass for an email, a static token's user or another issuer's user.
func TestOIDCPrefixesUsernamesAsTheAPIServerDoes(t *testing.T) {
	o, sign := testIssuer(t)
	// email_verified matters only when the username is the email.
	token := sign(standard(map[string]any{"sub": "alice", "email_verified": false}))
	verified := sign(standard(map[string]any{"email_verified": true}))

	for _, c := range []struct{ claim, flag, token, want string }{
		{"sub", "", token, issuer + "#alice"},
		{"sub", "-", token, "alice"},
		{"sub", "oidc:", token, "oidc:alice"},
		{"email", "", verified, "alice@example.com"},
		{"email", "oidc:", verified, "oidc:alice@example.com"},
	} {
		o.UserClaim, o.UserPrefix = c.claim, UsernamePrefix(c.flag, c.claim, issuer)
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+c.token)
		id, err := o.identify(r)
		require.NoError(t, err, c)
		require.Equal(t, c.want, id.User, c)
	}
}

// A token can't name a Kubernetes system user or group such as system:masters, which
// tenancy would send to the API server's authorizer. As with the API server's documented
// userValidationRules, the check runs after the prefixes, and it refuses the whole token.
func TestOIDCRefusesSystemIdentities(t *testing.T) {
	o, sign := testIssuer(t)
	masters := sign(standard(map[string]any{"groups": []string{"team-a", "system:masters"}}))
	systemSub := sign(standard(map[string]any{"sub": "system:admin"}))
	systemEmail := sign(standard(map[string]any{"email": "system:admin"}))

	for _, c := range []struct {
		name                  string
		claim, flag, groupsPx string
		token                 string
		want                  *Identity
	}{
		{"unprefixed system group", "email", "", "-", masters, nil},
		{"default-prefixed system group", "email", "", "", masters,
			&Identity{User: "alice@example.com", Groups: []string{"oidc:team-a", "oidc:system:masters"}}},
		{"prefixed system group", "email", "", "idp:", masters,
			&Identity{User: "alice@example.com", Groups: []string{"idp:team-a", "idp:system:masters"}}},
		{"system group prefix", "email", "", "system:", sign(standard(nil)), nil},
		{"unprefixed system sub", "sub", "-", "oidc:", systemSub, nil},
		{"issuer-prefixed system sub", "sub", "", "oidc:", systemSub,
			&Identity{User: issuer + "#system:admin", Groups: []string{"oidc:team-a", "oidc:reviewers"}}},
		{"system email", "email", "", "oidc:", systemEmail, nil},
		{"system username prefix", "email", "system:", "oidc:", sign(standard(nil)), nil},
		{"machine sub", "sub", "-", "oidc:", sign(standard(map[string]any{"sub": "machine:ci"})), nil},
		{"kworkflow group", "email", "", "-", sign(standard(map[string]any{"groups": []string{"kworkflow:admins"}})), nil},
	} {
		o.UserClaim, o.UserPrefix, o.GroupsPrefix = c.claim, UsernamePrefix(c.flag, c.claim, issuer), GroupsPrefix(c.groupsPx)
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+c.token)
		id, err := o.identify(r)
		if c.want == nil {
			require.Error(t, err, c.name)
			continue
		}
		require.NoError(t, err, c.name)
		id.signIn = ""
		require.Equal(t, *c.want, id, c.name)
	}
}

// A static token keeps working beside OIDC, and an ID token works on the API.
func TestInboxAcceptsStaticTokensAndIDTokens(t *testing.T) {
	o, sign := testIssuer(t)
	f := &fakeTemporal{}
	mux := http.NewServeMux()
	(&Inbox{Temporal: f, Tokens: Tokens{"alice-token": {User: "alice"}}, OIDC: o, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	require.Equal(t, http.StatusOK, call(mux, http.MethodGet, "/v1/tasks", "alice-token", "").Code)
	require.Equal(t, http.StatusOK, call(mux, http.MethodGet, "/v1/tasks", sign(standard(nil)), "").Code)
	require.Equal(t, http.StatusUnauthorized, call(mux, http.MethodGet, "/v1/tasks", sign(standard(map[string]any{"aud": "x"})), "").Code)
}

// signals is what one request that a person's token may not make leaves behind.
type signals struct {
	status int
	logs   []map[string]any
	events int
	count  float64
}

// observe sends r to ib with its own log and span, and counts it under route and outcome.
func observe(t *testing.T, ib *Inbox, r *http.Request, route, outcome string) signals {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	var logs bytes.Buffer
	ib.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	mux := http.NewServeMux()
	ib.Routes(mux)
	added := counted(t, route, outcome)
	w := httptest.NewRecorder()
	otelhttp.NewHandler(mux, "server", otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))).ServeHTTP(w, r)
	span := rec.Ended()[0]
	require.Contains(t, span.Attributes(), attribute.String("kworkflow.outcome", outcome))
	s := signals{status: w.Code, events: len(span.Events()), count: added()}
	for dec := json.NewDecoder(&logs); dec.More(); {
		var line map[string]any
		require.NoError(t, dec.Decode(&line))
		s.logs = append(s.logs, line)
	}
	return s
}

func TestAnIssuerOutageIsNotABadToken(t *testing.T) {
	token := forged(t)
	ib := &Inbox{Temporal: &fakeTemporal{}, Tokens: Tokens{"alice-token": {User: "alice"}}, OIDC: unreachable(t, refuseDial)}
	send := func(token, outcome string) signals {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		return observe(t, ib, r, "tasks", outcome)
	}

	got := send(token, "unavailable")
	require.Equal(t, http.StatusServiceUnavailable, got.status)
	require.EqualValues(t, 1, got.count)
	require.Equal(t, 1, got.events, "the span holds the cause")
	require.Equal(t, "ERROR", got.logs[0]["level"])
	require.Contains(t, got.logs[0]["error"], "fetching keys")

	require.Equal(t, http.StatusOK, send("alice-token", "ok").status, "a static token needs no issuer")

	got = send("not-a-token", "unauthenticated")
	require.Equal(t, http.StatusUnauthorized, got.status)
	require.EqualValues(t, 1, got.count)
	require.Zero(t, got.events)
	require.Equal(t, "INFO", got.logs[0]["level"])
	require.Contains(t, got.logs[0]["oidc"], "malformed jwt")
	require.NotContains(t, fmt.Sprint(got.logs), "not-a-token")
}

// unreachable is an issuer whose keys can't be fetched, because dial fails or hangs.
func unreachable(t *testing.T, dial func(context.Context, string, string) (net.Conn, error)) *OIDC {
	t.Helper()
	client, err := httpx.IssuerClient("")
	require.NoError(t, err)
	transport := client.Transport.(*http.Transport)
	transport.Proxy, transport.DialContext = nil, dial
	o := &OIDC{UserClaim: "email"}
	o.verifier.Store(oidc.NewVerifier(issuer,
		oidc.NewRemoteKeySet(oidc.ClientContext(t.Context(), client), "http://idp.example/keys"), verifierConfig))
	return o
}

func refuseDial(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("connection refused")
}

// forged is a token with the claims that the inbox wants and a signature by nobody it knows.
func forged(t *testing.T) string {
	t.Helper()
	_, sign := testIssuer(t)
	return sign(standard(nil))
}

func TestAStrangersFloodWritesFewLines(t *testing.T) {
	token := forged(t)
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		ib := &Inbox{OIDC: unreachable(t, refuseDial), Logger: slog.New(slog.NewTextHandler(&logs, nil))}
		mux := http.NewServeMux()
		ib.Routes(mux)
		unavailable := counted(t, "tasks", "unavailable")
		for authorization, want := range map[string]struct {
			status int
			line   string
		}{
			"":                {http.StatusUnauthorized, "level=INFO .* oidc=\"no bearer token\""},
			"Bearer junk":     {http.StatusUnauthorized, "level=INFO .* malformed jwt"},
			"Bearer " + token: {http.StatusServiceUnavailable, "level=ERROR .* connection refused"},
		} {
			logs.Reset()
			for range 200 {
				r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
				r.Header.Set("Authorization", authorization)
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				require.Equal(t, want.status, w.Code)
			}
			require.Equal(t, 10, strings.Count(logs.String(), "\n"), logs.String())
			require.Regexp(t, want.line, logs.String())
		}
		require.EqualValues(t, 200, unavailable())
	})
}

// A request that waits on an issuer that never answers would count as nothing once the caller gives up.
func TestAnIssuerThatHangsIsAnOutage(t *testing.T) {
	token := forged(t)
	synctest.Test(t, func(t *testing.T) {
		ib := &Inbox{OIDC: unreachable(t, func(context.Context, string, string) (net.Conn, error) {
			conn, _ := net.Pipe()
			return conn, nil
		})}
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		start := time.Now()
		require.EqualValues(t, 1, observe(t, ib, r, "tasks", "unavailable").count)
		require.Equal(t, 10*time.Second, time.Since(start))
	})
}

// The unavailable outcome fires an alert.
func TestACallerWhoHangsUpIsNoOutage(t *testing.T) {
	ib := &Inbox{Temporal: &fakeTemporal{listErr: context.Canceled}, Tokens: Tokens{"alice-token": {User: "alice"}}, OIDC: unreachable(t, refuseDial)}
	for token, outcome := range map[string]string{"alice-token": "canceled", forged(t): "unauthenticated"} {
		unavailable := counted(t, "tasks", "unavailable")
		ctx, hangUp := context.WithCancel(t.Context())
		hangUp()
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer "+token)
		require.EqualValues(t, 1, observe(t, ib, r, "tasks", outcome).count)
		require.Zero(t, unavailable())
	}
}

// Only the routes that no test counts as unavailable show that the series start before the first one.
func TestEachRoutesUnavailableCountStartsAtZero(t *testing.T) {
	newMux(&fakeTemporal{})
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	var routes []string
	for _, f := range families {
		if f.GetName() != "kw_inbox_requests_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["outcome"] == "unavailable" {
				routes = append(routes, labels["route"])
			}
		}
	}
	require.ElementsMatch(t, []string{"tasks", "task", "respond", "admitted", "runs", "run", "requests", "start", "message", "cancel", "interrupt", "connect", "connect_link", "none", "converse", "conversations", "conversation"}, routes)
}

// Each request a person or a bridge isn't allowed names who asked, for what, and why not.
func TestARefusedRequestLeavesAnAuditLine(t *testing.T) {
	ib := &Inbox{
		Temporal:      &fakeTemporal{getErr: temporal.NewApplicationError("no", engine.ErrIneligible)},
		Workflows:     fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).Build(),
		Tokens:        Tokens{"alice-token": {User: "alice"}},
		Impersonation: impersonates{},
		SigningKey:    inboxkey.Key,
	}
	for _, tt := range []struct {
		method, path, body, as string
		route, outcome, msg    string
		status                 int
		about                  map[string]string
	}{
		{http.MethodPost, "/v1/tasks/respond", `{"id":"task-1","approved":true}`, "", "respond", "forbidden", "answer refused", http.StatusForbidden, map[string]string{"task": "task-1"}},
		{http.MethodPost, "/v1/tasks/respond", `{"id":"task-1","approved":true}`, "bob", "respond", "forbidden", "caller may not act", http.StatusForbidden, map[string]string{"as": "bob"}},
		{http.MethodPost, "/v1/tasks/respond", `{}`, strings.Repeat("b", 3000), "respond", "invalid", "caller may not act", http.StatusBadRequest, map[string]string{"as": strings.Repeat("b", 1024)}},
		{http.MethodPost, "/v1/runs/team-a/w", `{"input":{}}`, "", "start", "not_found", "run not started", http.StatusNotFound, map[string]string{"namespace": "team-a", "workflow": "w"}},
		{http.MethodPost, "/v1/runs/team-a/w/1/messages", `{"text":"hi"}`, "", "message", "not_found", "message refused", http.StatusNotFound, map[string]string{"run": "run/team-a/w/1"}},
		{http.MethodPost, "/v1/runs/team-a/w/1/cancel", ``, "", "cancel", "not_found", "run not cancelled", http.StatusNotFound, map[string]string{"run": "run/team-a/w/1"}},
		{http.MethodPost, "/v1/runs/team-a/w/1/interrupt", `{"message":1}`, "", "interrupt", "not_found", "agent not interrupted", http.StatusNotFound, map[string]string{"run": "run/team-a/w/1"}},
	} {
		t.Run(tt.msg, func(t *testing.T) {
			r := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			r.Header.Set("Authorization", "Bearer alice-token")
			if tt.as != "" {
				r.Header.Set("Impersonate-User", tt.as)
			}
			got := observe(t, ib, r, tt.route, tt.outcome)
			require.Equal(t, tt.status, got.status)
			require.EqualValues(t, 1, got.count)
			require.Len(t, got.logs, 1)
			line := got.logs[0]
			require.Equal(t, [4]any{"INFO", tt.msg, true, "alice"}, [4]any{line["level"], line["msg"], line["audit"], line["person"]})
			require.NotEmpty(t, line["error"])
			for name, want := range tt.about {
				require.Equal(t, want, line[name])
			}
		})
	}
}

// syncBuffer is a bytes.Buffer safe for a retry goroutine and the test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func shortOIDCRetry(t *testing.T) {
	t.Helper()
	old := oidcRetry
	oidcRetry = 10 * time.Millisecond
	t.Cleanup(func() { oidcRetry = old })
}

var aliceClaims = map[string]any{"email": "alice@example.com", "groups": []string{"team-a"}}

func oidcInbox(t *testing.T, idp *testutil.Issuer, logger *slog.Logger) (*OIDC, func(string) int) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	o, err := NewOIDC(ctx, idp.URL, []string{"inbox"}, "", logger)
	require.NoError(t, err)
	o.UserClaim, o.UserPrefix = "email", ""
	o.GroupsClaim, o.GroupsPrefix = "groups", "oidc:"
	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{}, Tokens: Tokens{"alice-token": {User: "alice"}}, OIDC: o, Logger: logger}).Routes(mux)
	return o, func(token string) int {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
}

func TestNewOIDCStartsWhenIssuerIsDownAndRecovers(t *testing.T) {
	shortOIDCRetry(t)
	idp := testutil.NewIssuer(t)
	idp.SetMode(testutil.IssuerDown)
	var logs syncBuffer
	o, send := oidcInbox(t, idp, slog.New(slog.NewJSONHandler(&logs, nil)))
	require.Nil(t, o.verifier.Load())
	require.Equal(t, http.StatusOK, send("alice-token"))
	require.Equal(t, http.StatusServiceUnavailable, send(idp.Sign(aliceClaims)))
	require.Equal(t, http.StatusUnauthorized, send("not-a-token"))
	require.Equal(t, http.StatusUnauthorized, send("a.b.c.d"))
	require.Eventually(t, func() bool { return idp.Discoveries() >= 3 }, testutil.Scale(10*time.Second), 5*time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer not reachable"), logs.String())

	idp.SetMode(testutil.IssuerUp)
	require.Eventually(t, func() bool { return send(idp.Sign(aliceClaims)) == http.StatusOK }, testutil.Scale(10*time.Second), 10*time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer reachable"), logs.String())
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer not reachable"), logs.String())
}

func TestNewOIDCFailsWhenFirstDiscoveryNamesAnotherIssuer(t *testing.T) {
	idp := testutil.NewIssuer(t)
	idp.SetMode(testutil.IssuerWrong)
	o, err := NewOIDC(t.Context(), idp.URL, []string{"inbox"}, "", slog.New(slog.DiscardHandler))
	require.Error(t, err)
	require.Nil(t, o)
	var mismatch *oidc.IssuerMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, idp.URL, mismatch.Provided)
	require.Equal(t, "https://other.example", mismatch.Discovered)
}

func TestNewOIDCRetriesPastALaterMismatch(t *testing.T) {
	shortOIDCRetry(t)
	idp := testutil.NewIssuer(t)
	idp.SetMode(testutil.IssuerDown)
	var logs syncBuffer
	o, send := oidcInbox(t, idp, slog.New(slog.NewJSONHandler(&logs, nil)))
	require.Nil(t, o.verifier.Load())
	require.Equal(t, http.StatusOK, send("alice-token"))
	require.Equal(t, http.StatusServiceUnavailable, send(idp.Sign(aliceClaims)))

	idp.SetMode(testutil.IssuerWrong)
	require.Eventually(t, func() bool { return strings.Count(logs.String(), "oidc issuer names another issuer") >= 1 }, testutil.Scale(10*time.Second), 5*time.Millisecond)
	asked := idp.Discoveries()
	require.Eventually(t, func() bool { return idp.Discoveries() > asked+2 }, testutil.Scale(10*time.Second), 5*time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer names another issuer"), logs.String())
	require.Contains(t, logs.String(), idp.URL)
	require.Contains(t, logs.String(), "https://other.example")
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer not reachable"), logs.String())
	require.Equal(t, http.StatusOK, send("alice-token"))
	require.Equal(t, http.StatusServiceUnavailable, send(idp.Sign(aliceClaims)))

	// A down try ends the mismatch run, so naming another issuer again logs again.
	idp.SetMode(testutil.IssuerDown)
	asked = idp.Discoveries()
	require.Eventually(t, func() bool { return idp.Discoveries() > asked }, testutil.Scale(10*time.Second), 5*time.Millisecond)
	idp.SetMode(testutil.IssuerWrong)
	require.Eventually(t, func() bool { return strings.Count(logs.String(), "oidc issuer names another issuer") == 2 }, testutil.Scale(10*time.Second), 5*time.Millisecond)

	idp.SetMode(testutil.IssuerUp)
	require.Eventually(t, func() bool { return send(idp.Sign(aliceClaims)) == http.StatusOK }, testutil.Scale(10*time.Second), 10*time.Millisecond)
	require.Equal(t, 2, strings.Count(logs.String(), "oidc issuer names another issuer"), logs.String())
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer reachable"), logs.String())
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer not reachable"), logs.String())
}

func TestNewOIDCRetriesPastADocumentWithoutJWKSURI(t *testing.T) {
	shortOIDCRetry(t)
	idp := testutil.NewIssuer(t)
	idp.SetMode(testutil.IssuerNoKeys)
	var logs syncBuffer
	o, send := oidcInbox(t, idp, slog.New(slog.NewJSONHandler(&logs, nil)))
	require.Nil(t, o.verifier.Load())
	require.Equal(t, http.StatusOK, send("alice-token"))
	require.Equal(t, http.StatusServiceUnavailable, send(idp.Sign(aliceClaims)))
	require.Eventually(t, func() bool { return idp.Discoveries() >= 3 }, testutil.Scale(10*time.Second), 5*time.Millisecond)
	require.Zero(t, strings.Count(logs.String(), "oidc issuer reachable"), logs.String())

	idp.SetMode(testutil.IssuerUp)
	require.Eventually(t, func() bool { return send(idp.Sign(aliceClaims)) == http.StatusOK }, testutil.Scale(10*time.Second), 10*time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "oidc issuer reachable"), logs.String())
}

// An issuer behind a private CA is reached only when that CA is given.
func TestNewOIDCTrustsTheGivenCA(t *testing.T) {
	var idp *httptest.Server
	idp = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": idp.URL, "jwks_uri": idp.URL + "/keys"})
	}))
	t.Cleanup(idp.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: idp.Certificate().Raw}), 0o600))

	discard := slog.New(slog.DiscardHandler)
	o, err := NewOIDC(t.Context(), idp.URL, []string{"inbox"}, ca, discard)
	require.NoError(t, err)
	require.Equal(t, idp.URL, o.Issuer)
	require.NotNil(t, o.verifier.Load())
	untrusted, err := NewOIDC(t.Context(), idp.URL, []string{"inbox"}, "", discard)
	require.NoError(t, err)
	require.Nil(t, untrusted.verifier.Load(), "the system roots trusted a private CA")
	_, err = NewOIDC(t.Context(), idp.URL, []string{"inbox"}, filepath.Join(t.TempDir(), "missing.pem"), discard)
	require.Error(t, err, "a CA file that is not there")
}

// TestAPersonsRefusedIDTokenGets401WithTokenReviewOn sends ID tokens the inbox or the
// gateway refuses, with ServiceAccount tokens accepted too. Their key ID isn't one of the
// cluster's, and a 503 would tell the person to retry a token that never works.
func TestAPersonsRefusedIDTokenGets401WithTokenReviewOn(t *testing.T) {
	cluster, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: cluster.Public(), KeyID: "cluster"}}})
	}))
	t.Cleanup(api.Close)
	keys, err := gateway.NewServiceAccountKeys(&rest.Config{Host: api.URL}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	go keys.Run(t.Context())

	person, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: person, KeyID: "idp"}}, nil)
	require.NoError(t, err)
	sign := func(overrides map[string]any) string {
		token, err := jwt.Signed(signer).Claims(standard(overrides)).Serialize()
		require.NoError(t, err)
		return token
	}
	src := &v1alpha1.EventSource{Namespace: "kw", Name: "api", Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}}}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(src).Build()
	mux := http.NewServeMux()
	oidcInbox := &OIDC{clientIDs: []string{"inbox"}, UserClaim: "email", GroupsClaim: "groups"}
	oidcInbox.verifier.Store(oidc.NewVerifier(issuer, &oidc.StaticKeySet{PublicKeys: []crypto.PublicKey{person.Public()}}, verifierConfig))
	(&Inbox{Temporal: &fakeTemporal{}, Logger: slog.New(slog.DiscardHandler),
		OIDC:        oidcInbox,
		TokenReview: &gateway.Callers{Kube: kube, Audience: "kworkflow-inbox", Keys: keys}}).Routes(mux)
	(&gateway.Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler),
		Callers: &gateway.Callers{Kube: kube, Audience: "kworkflow", Keys: keys}}).Routes(mux)
	send := func(method, path, token string) int {
		r := httptest.NewRequest(method, path, strings.NewReader("{}"))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
	live := sign(nil)
	require.Eventually(t, func() bool { return send(http.MethodPost, "/v1/events/kw/api", live) == http.StatusUnauthorized },
		testutil.Scale(10*time.Second), 10*time.Millisecond, "a person's ID token at the gateway")
	require.Equal(t, http.StatusOK, send(http.MethodGet, "/v1/tasks", live))
	for name, overrides := range map[string]map[string]any{
		"expired":          {"exp": time.Now().Add(-time.Minute).Unix()},
		"another client":   {"aud": "someone-else"},
		"unverified email": {"email_verified": false},
	} {
		require.Equal(t, http.StatusUnauthorized, send(http.MethodGet, "/v1/tasks", sign(overrides)), name)
	}
	unavailable, unauthenticated := counted(t, "tasks", "unavailable"), counted(t, "tasks", "unauthenticated")
	require.Equal(t, http.StatusServiceUnavailable, send(http.MethodGet, "/v1/tasks", sign(map[string]any{"aud": "kworkflow-inbox"})),
		"a token for the inbox's ServiceAccount audience, whose key may load later")
	require.Equal(t, [2]float64{0, 1}, [2]float64{unavailable(), unauthenticated()}, "anyone can name an unknown key, so it is no outage")
}
