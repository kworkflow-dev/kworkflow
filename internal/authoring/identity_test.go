package authoring_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent/apiv1"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// idp is a fake Substrate issuer: discovery, a JWKS and a signer.
type idp struct {
	url    string
	signer jose.Signer
	down   atomic.Bool // the keys can't be fetched
}

func newIDP(t *testing.T, key crypto.Signer, alg jose.SignatureAlgorithm) (*idp, string) {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "k1"))
	require.NoError(t, err)
	mux := http.NewServeMux()
	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": srv.URL, "jwks_uri": srv.URL + "/keys"})
	})
	i := &idp{url: srv.URL, signer: signer}
	mux.HandleFunc("/keys", func(w http.ResponseWriter, _ *http.Request) {
		if i.down.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k1", Algorithm: string(alg), Use: "sig"}}})
	})
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	return i, ca
}

func (i *idp) token(t *testing.T, audiences []string, exp time.Time) string {
	t.Helper()
	claims := jwt.Claims{Issuer: i.url, Subject: "actor/kagent/session-1", Audience: audiences, Expiry: jwt.NewNumericDate(exp), IssuedAt: jwt.NewNumericDate(time.Now())}
	raw, err := jwt.Signed(i.signer).Claims(claims).Serialize()
	require.NoError(t, err)
	return raw
}

// fakeKagent answers ResolveAgentIdentity for one token with one agent.
func fakeKagent(t *testing.T, token string, agent *apiv1.AgentIdentity) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		md, _ := metadata.FromIncomingContext(stream.Context())
		if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer "+token {
			return status.Error(codes.Unauthenticated, "not the token kagent expects")
		}
		if err := stream.RecvMsg(&apiv1.ResolveAgentIdentityRequest{}); err != nil {
			return err
		}
		return stream.SendMsg(&apiv1.ResolveAgentIdentityResponse{Agent: agent, SessionId: "1"})
	}))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func TestActorJWTNamesTheAgentKagentResolves(t *testing.T) {
	issuer, ca := newIDP(t, ecKey(t, elliptic.P256()), jose.ES256)
	good := issuer.token(t, []string{authoring.Audience, "kagent-agent-info"}, time.Now().Add(time.Hour))
	kagent := fakeKagent(t, good, &apiv1.AgentIdentity{Namespace: "kagent", Name: "assistant"})
	verify, err := authoring.NewActorJWT(context.Background(), issuer.url, ca, kagent, "kagent")
	require.NoError(t, err)
	t.Cleanup(func() { verify.Close() })

	info, err := verify.Verify(t.Context(), good, nil)
	require.NoError(t, err)
	require.Equal(t, "assistant", info.UserID)
	require.WithinDuration(t, time.Now().Add(time.Hour), info.Expiration, time.Minute)

	for name, token := range map[string]string{
		"for another audience":      issuer.token(t, []string{"someone-else"}, time.Now().Add(time.Hour)),
		"carrying kagent's runtime": issuer.token(t, []string{authoring.Audience, "kagent-runtime"}, time.Now().Add(time.Hour)),
		"expired":                   issuer.token(t, []string{authoring.Audience}, time.Now().Add(-time.Hour)),
		"unknown to kagent":         issuer.token(t, []string{authoring.Audience, "kagent-agent-info"}, time.Now().Add(2*time.Hour)),
		"not a token":               "garbage",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := verify.Verify(t.Context(), token, nil)
			require.ErrorIs(t, err, auth.ErrInvalidToken)
		})
	}
	for name, agent := range map[string]*apiv1.AgentIdentity{
		"an agent outside the server's namespace":           {Namespace: "elsewhere", Name: "assistant"},
		"an agent whose name is too long for a label value": {Namespace: "kagent", Name: strings.Repeat("x", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			other := issuer.token(t, []string{authoring.Audience}, time.Now().Add(time.Hour))
			verify, err := authoring.NewActorJWT(context.Background(), issuer.url, ca, fakeKagent(t, other, agent), "kagent")
			require.NoError(t, err)
			t.Cleanup(func() { verify.Close() })
			_, err = verify.Verify(t.Context(), other, nil)
			require.ErrorIs(t, err, auth.ErrInvalidToken)
		})
	}
}

// refusal is what Handler does with one request it doesn't pass on: its answer, its log lines, the
// span's events and how much the counter rose for outcome.
type refusal struct {
	status int
	retry  string
	body   string
	logs   string
	events int
	count  float64
}

func refuse(t *testing.T, verify auth.TokenVerifier, authorization, outcome string) refusal {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	var logs bytes.Buffer
	srv, err := authoring.NewGitOps(authoring.GitHub{API: "https://api.github.com/"}, nil, testNS, nil, 0, slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	h := otelhttp.NewHandler(srv.Handler(verify), "authoring", otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))))
	labels := map[string]string{"tool": "", "outcome": outcome}
	before := metricstest.Value(t, "kw_authoring_calls_total", labels)
	r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader("{}"))
	r.Header.Set("Authorization", authorization)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return refusal{w.Code, w.Header().Get("Retry-After"), strings.TrimSpace(w.Body.String()), logs.String(), len(rec.Ended()[0].Events()), metricstest.Value(t, "kw_authoring_calls_total", labels) - before}
}

func TestACallerLearnsNothingAboutARefusal(t *testing.T) {
	issuer, ca := newIDP(t, ecKey(t, elliptic.P256()), jose.ES256)
	verify, err := authoring.NewActorJWT(t.Context(), issuer.url, ca, fakeKagent(t, "another", nil), "kagent")
	require.NoError(t, err)
	t.Cleanup(func() { verify.Close() })
	for authorization, reason := range map[string]string{
		"Bearer " + issuer.token(t, []string{"someone-else"}, time.Now().Add(time.Hour)):     "expected audience",
		"Bearer " + issuer.token(t, []string{authoring.Audience}, time.Now().Add(time.Hour)): "not the token kagent expects",
		"":              "no bearer token",
		"Bearer":        "no bearer token",
		"Bearer ":       "no bearer token",
		"Bearer  ":      "invalid token",
		"Bearer a b":    "invalid token",
		"Bearer\ttoken": "no bearer token",
		"Basic abc":     "no bearer token",
	} {
		got := refuse(t, verify.Verify, authorization, "refused")
		require.Equal(t, http.StatusUnauthorized, got.status)
		require.Contains(t, []string{`{"error":"invalid token"}`, `{"error":"no bearer token"}`}, got.body)
		require.Equal(t, 1, strings.Count(got.logs, "\n"), got.logs)
		require.Contains(t, got.logs, "level=WARN")
		require.Contains(t, got.logs, reason)
		require.EqualValues(t, 1, got.count, reason)
	}
}

func TestAnIssuerOutageIsNotABadToken(t *testing.T) {
	issuer, ca := newIDP(t, ecKey(t, elliptic.P256()), jose.ES256)
	token := issuer.token(t, []string{authoring.Audience}, time.Now().Add(time.Hour))
	check := func(kagent, reason string) {
		t.Helper()
		verify, err := authoring.NewActorJWT(t.Context(), issuer.url, ca, kagent, "kagent")
		require.NoError(t, err)
		t.Cleanup(func() { verify.Close() })
		got := refuse(t, verify.Verify, "Bearer "+token, "unavailable")
		require.Equal(t, http.StatusServiceUnavailable, got.status)
		require.Equal(t, "30", got.retry)
		require.Equal(t, `{"error":"temporarily unavailable"}`, got.body)
		require.Contains(t, got.logs, "level=ERROR")
		require.Contains(t, got.logs, reason)
		require.Equal(t, 1, got.events, "the span holds the cause")
		require.EqualValues(t, 1, got.count)
	}
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	check(closed.Addr().String(), "ask kagent for the agent")
	issuer.down.Store(true)
	check(closed.Addr().String(), "fetching keys")
}

func TestACallerWhoHangsUpIsNoOutage(t *testing.T) {
	ctx, hangUp := context.WithCancel(t.Context())
	srv, err := authoring.NewGitOps(authoring.GitHub{API: "https://api.github.com/"}, nil, testNS, nil, 0, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	labels := map[string]string{"tool": "", "outcome": "unavailable"}
	before := metricstest.Value(t, "kw_authoring_calls_total", labels)
	r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader("{}")).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer token")
	srv.Handler(func(ctx context.Context, _ string, _ *http.Request) (*auth.TokenInfo, error) {
		hangUp()
		return nil, ctx.Err()
	}).ServeHTTP(httptest.NewRecorder(), r)
	require.Equal(t, before, metricstest.Value(t, "kw_authoring_calls_total", labels))
}

// A code that kagent v1.1.0 never answers ResolveAgentIdentity with says nothing about its health.
func TestOnlyAFailureThatKagentNamesIsAnOutage(t *testing.T) {
	issuer, ca := newIDP(t, ecKey(t, elliptic.P256()), jose.ES256)
	token := issuer.token(t, []string{authoring.Audience}, time.Now().Add(time.Hour))
	for code, outcome := range map[codes.Code]string{
		codes.Unauthenticated: "refused", codes.PermissionDenied: "refused", codes.NotFound: "refused",
		codes.InvalidArgument: "refused", codes.FailedPrecondition: "refused", codes.ResourceExhausted: "refused",
		codes.Unknown: "refused", codes.Unimplemented: "refused",
		codes.Internal: "unavailable", codes.Unavailable: "unavailable", codes.DeadlineExceeded: "unavailable", codes.Canceled: "unavailable",
	} {
		t.Run(code.String(), func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			srv := grpc.NewServer(grpc.UnknownServiceHandler(func(any, grpc.ServerStream) error { return status.Error(code, "no") }))
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			verify, err := authoring.NewActorJWT(t.Context(), issuer.url, ca, lis.Addr().String(), "kagent")
			require.NoError(t, err)
			t.Cleanup(func() { verify.Close() })
			require.EqualValues(t, 1, refuse(t, verify.Verify, "Bearer "+token, outcome).count)
		})
	}
}

func TestAStrangersFloodWritesFewLines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		srv, err := authoring.NewGitOps(authoring.GitHub{API: "https://api.github.com/"}, nil, testNS, nil, 0, slog.New(slog.NewTextHandler(&logs, nil)))
		require.NoError(t, err)
		h := srv.Handler(func(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
			if token == "during-an-outage" {
				return nil, errors.New("the issuer is down")
			}
			return nil, auth.ErrInvalidToken
		})
		for authorization, line := range map[string]string{
			"": "no bearer token", "Bearer junk": `reason="invalid token"`, "Bearer during-an-outage": "level=ERROR .*the issuer is down",
		} {
			logs.Reset()
			for range 200 {
				r := httptest.NewRequest(http.MethodPost, "/mcp", nil)
				r.Header.Set("Authorization", authorization)
				h.ServeHTTP(httptest.NewRecorder(), r)
			}
			require.Equal(t, 10, strings.Count(logs.String(), "\n"), logs.String())
			require.Regexp(t, line, logs.String())
		}
	})
}

// The test runs itself again as a process where nothing has been refused yet.
func TestTheRefusalCountsStartAtZero(t *testing.T) {
	if os.Getenv("KW_TEST_COUNTS") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "KW_TEST_COUNTS=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return
	}
	srv, err := authoring.NewGitOps(authoring.GitHub{API: "https://api.github.com/"}, nil, testNS, nil, 0, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	srv.Handler(authoring.Tokens{}.Verify)
	w := httptest.NewRecorder()
	promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, outcome := range []string{"refused", "unavailable"} {
		require.Regexp(t, `kw_authoring_calls_total\{.*outcome="`+outcome+`".*tool="".*\} 0\n`, w.Body.String())
	}
}

func TestAPanicInAToolStaysInTheLog(t *testing.T) {
	var logs bytes.Buffer
	// Without a Kubernetes client, its tools panic.
	srv := authoring.NewDirect(nil, nil, testNS, ir.Policy{}, nil, nil, 0, slog.New(slog.NewTextHandler(&logs, nil)))
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	_, msg := call(t, connect(t, web.URL, "assistant-token"), "listMine", nil)
	require.Equal(t, "temporarily unavailable", msg)
	web.Close()
	require.Contains(t, logs.String(), "level=ERROR msg=panic")
	require.Contains(t, logs.String(), "nil pointer")
}

func ecKey(t *testing.T, curve elliptic.Curve) crypto.Signer {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	require.NoError(t, err)
	return key
}

func rsaKey(t *testing.T) crypto.Signer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return key
}

// kagent 1.1.0's install has Substrate sign actor JWTs with ES384. The RSA algorithms are
// the others kagent's own verifier accepts.
func TestActorJWTAcceptsKagentsAlgorithms(t *testing.T) {
	for alg, key := range map[jose.SignatureAlgorithm]crypto.Signer{
		jose.ES384: ecKey(t, elliptic.P384()),
		jose.RS384: rsaKey(t),
		jose.RS512: rsaKey(t),
	} {
		t.Run(string(alg), func(t *testing.T) {
			issuer, ca := newIDP(t, key, alg)
			token := issuer.token(t, []string{authoring.Audience}, time.Now().Add(time.Hour))
			verify, err := authoring.NewActorJWT(context.Background(), issuer.url, ca, fakeKagent(t, token, &apiv1.AgentIdentity{Namespace: "kagent", Name: "assistant"}), "kagent")
			require.NoError(t, err)
			t.Cleanup(func() { verify.Close() })
			info, err := verify.Verify(t.Context(), token, nil)
			require.NoError(t, err)
			require.Equal(t, "assistant", info.UserID)
		})
	}
}

func TestTokensFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"s3cret": "assistant"}`), 0o600))
	tokens, err := authoring.LoadTokens(path)
	require.NoError(t, err)
	info, err := tokens.Verify(t.Context(), "s3cret", nil)
	require.NoError(t, err)
	require.Equal(t, "assistant", info.UserID)
	_, err = tokens.Verify(t.Context(), "", nil)
	require.ErrorIs(t, err, auth.ErrInvalidToken)

	require.NoError(t, os.WriteFile(path, []byte(`{"t": "`+strings.Repeat("x", 64)+`"}`), 0o600))
	_, err = authoring.LoadTokens(path)
	require.ErrorContains(t, err, "agent name", "a name that can't be a label value is refused at load")
}
