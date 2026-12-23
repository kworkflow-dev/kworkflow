package gateway

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// testIssuer is an API server's ServiceAccount issuer: it serves the discovery document
// and the keys, signs tokens, and answers a TokenReview for the tokens it signed.
type testIssuer struct {
	server  *httptest.Server
	mu      sync.Mutex
	key     *rsa.PrivateKey
	served  []*rsa.PrivateKey
	failing bool
	// unreadable are keys go-jose can't decode, served after the real ones.
	unreadable []json.RawMessage
	signed     map[string]bool
	reviews    atomic.Int32
}

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()
	i := &testIssuer{signed: map[string]bool{}}
	i.key = i.newKey(t)
	i.served = []*rsa.PrivateKey{i.key}
	i.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i.mu.Lock()
		defer i.mu.Unlock()
		if i.failing {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"issuer": i.server.URL, "jwks_uri": i.server.URL + "/openid/v1/jwks"})
		case "/openid/v1/jwks":
			var set struct {
				Keys []any `json:"keys"`
			}
			set.Keys = []any{}
			for n, k := range i.served {
				set.Keys = append(set.Keys, jose.JSONWebKey{Key: &k.PublicKey, KeyID: fmt.Sprint(n), Algorithm: string(jose.RS256), Use: "sig"})
			}
			for _, k := range i.unreadable {
				set.Keys = append(set.Keys, k)
			}
			_ = json.NewEncoder(w).Encode(set)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(i.server.Close)
	return i
}

func (i *testIssuer) newKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func (i *testIssuer) config() *rest.Config { return &rest.Config{Host: i.server.URL} }

// mint signs a token for audience with key, from issuer, that expires after ttl. Its
// TokenReview refuses it.
func (i *testIssuer) mint(t *testing.T, key any, issuer, audience string, ttl time.Duration) string {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithType("JWT"))
	require.NoError(t, err)
	now := time.Now()
	token, err := jwt.Signed(signer).Claims(jwt.Claims{
		Issuer: issuer, Subject: "system:serviceaccount:kw:bridge", Audience: jwt.Audience{audience},
		IssuedAt: jwt.NewNumericDate(now.Add(-time.Minute)), Expiry: jwt.NewNumericDate(now.Add(ttl)),
	}).Serialize()
	require.NoError(t, err)
	return token
}

// token is a token the issuer signs now for audience, valid for ten minutes.
func (i *testIssuer) token(t *testing.T, audience string) string {
	i.mu.Lock()
	key := i.key
	i.mu.Unlock()
	token := i.mint(t, key, i.server.URL, audience, 10*time.Minute)
	i.mu.Lock()
	i.signed[token] = true
	i.mu.Unlock()
	return token
}

// kube answers a TokenReview as the API server would for the issuer's tokens, and allows
// every SubjectAccessReview. It counts both.
func (i *testIssuer) kube() ctrlclient.Client {
	return fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			i.reviews.Add(1)
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				i.mu.Lock()
				ok := i.signed[review.Spec.Token]
				i.mu.Unlock()
				if ok {
					review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences,
						User: authenticationv1.UserInfo{Username: "system:serviceaccount:kw:bridge"}}
				}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = true
			}
			return nil
		},
	}).Build()
}

// junk is a JWT with a random key ID, random claims and a random signature.
func junk(n int) string {
	part := func(v any) string {
		data, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(data)
	}
	sig := make([]byte, 256)
	_, _ = rand.Read(sig)
	return part(map[string]string{"alg": "RS256", "kid": fmt.Sprintf("kid-%d-%x", n, sig[:4])}) + "." +
		part(map[string]any{"iss": "https://evil.example", "sub": fmt.Sprintf("system:serviceaccount:kw:x%d", n), "aud": "kworkflow-inbox"}) + "." +
		base64.RawURLEncoding.EncodeToString(sig)
}

// TestBadTokensCostNoReviews floods both paths through Callers, the inbox's Review and a
// direct source's authorize, with tokens the issuer didn't sign for the audience. None
// costs an API call, and a real token passes after the flood.
func TestBadTokensCostNoReviews(t *testing.T) {
	issuer := newTestIssuer(t)
	other := issuer.newKey(t)
	keys, err := NewServiceAccountKeys(issuer.config(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, keys.refresh(t.Context()))
	c := &Callers{Kube: issuer.kube(), Audience: "kworkflow-inbox", Keys: keys}
	src := &v1alpha1.EventSource{Namespace: ns, Name: "api"}
	bad := []string{
		issuer.mint(t, other, issuer.server.URL, "kworkflow-inbox", time.Hour),
		issuer.mint(t, issuer.key, issuer.server.URL, "kworkflow-inbox", -time.Minute),
		issuer.mint(t, issuer.key, issuer.server.URL, "kworkflow", time.Hour),
		strings.Repeat("A", maxServiceAccountToken+1),
		strings.Repeat("A", 900<<10),
	}
	for n := range 3 * reviewBurst {
		bad = append(bad, junk(n))
	}
	for n, token := range bad {
		_, err := c.Review(t.Context(), token)
		require.ErrorIs(t, err, errBadToken, "token %d of %d, after %d API calls", n+1, len(bad), issuer.reviews.Load())
		_, err = c.authorize(t.Context(), token, src)
		require.ErrorIs(t, err, errBadToken, "token %d of %d, after %d API calls", n+1, len(bad), issuer.reviews.Load())
	}
	require.Zero(t, issuer.reviews.Load(), "API calls for %d bad tokens", 2*len(bad))

	long := junk(0) + strings.Repeat("A", 900<<10)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.ErrorIs(t, keys.verify(t.Context(), long, "kworkflow-inbox"), errBadToken)
	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<10), "bytes allocated to refuse a 900 KiB token")

	user, err := c.Review(t.Context(), issuer.token(t, "kworkflow-inbox"))
	require.NoError(t, err, "a real token after the flood")
	require.Equal(t, "system:serviceaccount:kw:bridge", user.Username)
}

// TestServiceAccountKeysRefresh rotates the issuer's keys. Before the first read every token
// gets 503. A refresh picks up an added key and drops a removed one, and a failed refresh
// keeps the keys from the last good one.
func TestServiceAccountKeysRefresh(t *testing.T) {
	issuer := newTestIssuer(t)
	keys, err := NewServiceAccountKeys(issuer.config(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	old, next := issuer.key, issuer.newKey(t)
	signed := func(key *rsa.PrivateKey) error {
		return keys.verify(t.Context(), issuer.mint(t, key, issuer.server.URL, "kworkflow-inbox", time.Hour), "kworkflow-inbox")
	}
	serve := func(failing bool, keys ...*rsa.PrivateKey) {
		issuer.mu.Lock()
		defer issuer.mu.Unlock()
		issuer.failing, issuer.served = failing, keys
	}

	serve(true, old)
	require.Error(t, keys.refresh(t.Context()))
	require.ErrorIs(t, signed(old), errNoKeys, "no read has succeeded")
	serve(false, old)
	require.NoError(t, keys.refresh(t.Context()))
	require.NoError(t, signed(old))
	require.ErrorIs(t, signed(next), errBadToken, "a key the issuer hasn't published")

	serve(false, old, next)
	require.ErrorIs(t, signed(next), errBadToken, "a key published since the last refresh")
	require.NoError(t, keys.refresh(t.Context()))
	require.NoError(t, signed(next), "a key published before the refresh")

	serve(false, next)
	require.NoError(t, keys.refresh(t.Context()))
	require.ErrorIs(t, signed(old), errBadToken, "a key removed before the refresh")

	serve(true, next)
	require.Error(t, keys.refresh(t.Context()))
	require.NoError(t, signed(next), "a failed refresh keeps the keys")

	serve(false)
	require.Error(t, keys.refresh(t.Context()), "an empty key set")
	require.NoError(t, signed(next), "an empty key set keeps the keys")

	issuer.mu.Lock()
	issuer.unreadable = []json.RawMessage{
		json.RawMessage(`{"kty":"unknown","kid":"x"}`),
		json.RawMessage(`{"kty":"RSA","kid":"y","n":"!","e":"AQAB"}`),
	}
	issuer.mu.Unlock()
	serve(false, next)
	require.NoError(t, keys.refresh(t.Context()), "unreadable keys beside a good one")
	require.NoError(t, signed(next))

	require.NoError(t, keys.verify(t.Context(), issuer.mint(t, next, "https://older-issuer.example", "kworkflow-inbox", time.Hour), "kworkflow-inbox"),
		"an issuer other than the current one is left to the TokenReview")
}

// TestOneTokenHasOneSpelling sends a real token with the unused bits of its signature's
// last character set. go-jose would verify it, and it would miss the kept answer.
func TestOneTokenHasOneSpelling(t *testing.T) {
	issuer := newTestIssuer(t)
	keys, err := NewServiceAccountKeys(issuer.config(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, keys.refresh(t.Context()))
	token := issuer.token(t, "kworkflow-inbox")
	require.NoError(t, keys.verify(t.Context(), token, "kworkflow-inbox"))

	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, token[len(token)-1])
	respelled := token[:len(token)-1] + string(alphabet[last^1])
	require.NotEqual(t, token, respelled)
	require.ErrorIs(t, keys.verify(t.Context(), respelled, "kworkflow-inbox"), errBadToken)
}

// TestAnUnknownKeyIDGetsA503WithoutAnAlert posts tokens whose key ID isn't loaded. Only one
// for our audience that hasn't expired gets 503, and none counts as unavailable, which
// fires KworkflowGatewayUnavailable.
func TestAnUnknownKeyIDGetsA503WithoutAnAlert(t *testing.T) {
	issuer := newTestIssuer(t)
	keys, err := NewServiceAccountKeys(issuer.config(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.NoError(t, keys.refresh(t.Context()))
	src := &v1alpha1.EventSource{Namespace: ns, Name: "unknown-kid", Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}}}
	mux := http.NewServeMux()
	(&Gateway{Kube: fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(src).Build(), Logger: slog.New(slog.DiscardHandler),
		Callers: &Callers{Kube: issuer.kube(), Audience: "kworkflow", Keys: keys}}).Routes(mux)
	count := func(outcome Outcome) float64 {
		return metricstest.Value(t, "kw_events_total", map[string]string{"source": src.Name, "outcome": string(outcome)})
	}
	next := jose.JSONWebKey{Key: issuer.newKey(t), KeyID: "next"}
	for name, c := range map[string]struct {
		token  string
		status int
	}{
		"our audience":     {issuer.mint(t, next, issuer.server.URL, "kworkflow", time.Hour), http.StatusServiceUnavailable},
		"another audience": {issuer.mint(t, next, issuer.server.URL, "someone-else", time.Hour), http.StatusUnauthorized},
		"expired":          {issuer.mint(t, next, issuer.server.URL, "kworkflow", -time.Minute), http.StatusUnauthorized},
		"junk":             {junk(0), http.StatusUnauthorized},
	} {
		unavailable, rejected := count(OutcomeUnavailable), count(OutcomeRejected)
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/"+src.Name, strings.NewReader("{}"))
		r.Header.Set("Authorization", "Bearer "+c.token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		require.Equal(t, c.status, w.Code, name)
		require.Equal(t, c.status == http.StatusServiceUnavailable, w.Header().Get("Retry-After") != "", name)
		require.Equal(t, unavailable, count(OutcomeUnavailable), name)
		require.Equal(t, rejected+1, count(OutcomeRejected), name)
	}
	require.Zero(t, issuer.reviews.Load())
}
