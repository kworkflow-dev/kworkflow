package chat_test

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
)

func call(t *testing.T, url, token, body string) (status int, answer string) {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/chat/tell", strings.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(data)
}

type nobody struct{}

func (nobody) Review(context.Context, string) (authenticationv1.UserInfo, error) {
	return authenticationv1.UserInfo{}, nil
}

// TestABridgeWithoutAWorker refuses everyone, also a caller without a name.
func TestABridgeWithoutAWorker(t *testing.T) {
	fake := chattest.New(time.Now)
	srv := httptest.NewServer((&chat.Handler{Bridge: fake, Tokens: nobody{}, Logger: slog.New(slog.DiscardHandler)}).Routes())
	defer srv.Close()
	status, answer := call(t, srv.URL, "token", `{}`)
	require.Equal(t, http.StatusForbidden, status)
	require.JSONEq(t, `{"outcome":"refused","reason":"caller"}`, answer)
	require.Zero(t, fake.Calls("Tell"))
}

// The API server says who a token belongs to, with and without the signing keys in the bridge.
func TestOnlyTheWorkerCallsABridge(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	for _, ns := range []string{"kw", "team-a"} {
		require.NoError(t, kube.Create(t.Context(), &corev1.Namespace{Name: ns}))
	}
	mint := func(ns, name string, audiences ...string) string {
		_ = kube.Create(t.Context(), &corev1.ServiceAccount{Namespace: ns, Name: name})
		seconds := int64(600)
		req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: audiences, ExpirationSeconds: &seconds}}
		require.NoError(t, kube.SubResource("token").Create(t.Context(), &corev1.ServiceAccount{Namespace: ns, Name: name}, req))
		return req.Status.Token
	}
	const audience, body = "kworkflow-chat", `{"place":{"channel":"C1"},"person":"U1","post":{}}`
	worker := mint("kw", "worker", audience)
	claims := func(until time.Time) string {
		return resign(t, filepath.Join(env.ControlPlane.GetAPIServer().CertDir, "sa-signer.key"), worker, until)
	}
	refused := map[string]struct {
		token  string
		status int
	}{
		"no token":                     {"", http.StatusUnauthorized},
		"not a token":                  {"a.b.c", http.StatusUnauthorized},
		"the bridge itself":            {mint("kw", "bridge", audience), http.StatusForbidden},
		"the same name elsewhere":      {mint("team-a", "worker", audience), http.StatusForbidden},
		"the worker's kagent audience": {mint("kw", "worker", "kagent-invocation"), http.StatusUnauthorized},
		"the API server's audience":    {mint("kw", "worker"), http.StatusUnauthorized},
		"an expired token":             {claims(time.Now().Add(-time.Minute)), http.StatusUnauthorized},
	}
	for name, keys := range map[string]*gateway.ServiceAccountKeys{"with keys": signingKeys(t, cfg), "without keys": nil} {
		t.Run(name, func(t *testing.T) {
			fake := chattest.New(time.Now)
			h := &chat.Handler{Bridge: fake, Tokens: &gateway.Callers{Kube: kube, Audience: audience, Keys: keys}, Worker: "system:serviceaccount:kw:worker", Logger: slog.New(slog.DiscardHandler)}
			srv := httptest.NewServer(h.Routes())
			defer srv.Close()
			require.Eventually(t, func() bool { status, _ := call(t, srv.URL, worker, body); return status == http.StatusOK }, 10*time.Second, 10*time.Millisecond)
			status, _ := call(t, srv.URL, claims(time.Now().Add(time.Hour)), body)
			require.Equal(t, http.StatusOK, status, "resign makes good tokens")
			took := fake.Calls("Tell")
			for name, c := range refused {
				status, answer := call(t, srv.URL, c.token, body)
				require.Equal(t, c.status, status, name)
				require.JSONEq(t, `{"outcome":"refused","reason":"caller"}`, answer, name)
			}
			require.Equal(t, took, fake.Calls("Tell"))

			status, answer := call(t, srv.URL, worker, "not JSON")
			require.Equal(t, http.StatusBadRequest, status)
			require.JSONEq(t, `{"outcome":"refused","reason":"invalid"}`, answer)
		})
	}

	t.Run("the API server is down", func(t *testing.T) {
		require.NoError(t, env.Stop())
		h := &chat.Handler{Bridge: chattest.New(time.Now), Tokens: &gateway.Callers{Kube: kube, Audience: audience}, Worker: "system:serviceaccount:kw:worker", Logger: slog.New(slog.DiscardHandler)}
		srv := httptest.NewServer(h.Routes())
		defer srv.Close()
		status, answer := call(t, srv.URL, worker, body)
		require.Equal(t, http.StatusServiceUnavailable, status)
		require.JSONEq(t, `{"outcome":"later","reason":"unavailable"}`, answer)
	})
}

// resign is token with another expiry, signed with the API server's key. The API server itself mints no
// token for less than ten minutes.
func resign(t *testing.T, keyFile, token string, until time.Time) string {
	data, err := os.ReadFile(keyFile)
	require.NoError(t, err)
	block, _ := pem.Decode(data)
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	require.NoError(t, err)
	parsed, err := jose.ParseSignedCompact(token, []jose.SignatureAlgorithm{jose.ES256})
	require.NoError(t, err)
	var claims map[string]any
	require.NoError(t, json.Unmarshal(parsed.UnsafePayloadWithoutVerification(), &claims))
	claims["exp"], claims["iat"], claims["nbf"] = until.Unix(), until.Add(-2*time.Hour).Unix(), until.Add(-2*time.Hour).Unix()
	payload, err := json.Marshal(claims)
	require.NoError(t, err)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", parsed.Signatures[0].Header.KeyID))
	require.NoError(t, err)
	signed, err := signer.Sign(payload)
	require.NoError(t, err)
	out, err := signed.CompactSerialize()
	require.NoError(t, err)
	return out
}

func signingKeys(t *testing.T, cfg *rest.Config) *gateway.ServiceAccountKeys {
	keys, err := gateway.NewServiceAccountKeys(cfg, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	go keys.Run(t.Context())
	return keys
}
