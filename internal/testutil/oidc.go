package testutil

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

// IssuerMode controls what an Issuer's discovery endpoint returns.
type IssuerMode int

const (
	// IssuerUp serves the discovery document for the issuer's own URL.
	IssuerUp IssuerMode = iota
	// IssuerDown refuses discovery, as a provider that is down.
	IssuerDown
	// IssuerWrong serves a discovery document naming another issuer.
	IssuerWrong
	// IssuerNoKeys serves a discovery document with no jwks_uri.
	IssuerNoKeys
)

// Issuer is a test OIDC provider, answering and signing as itself. Its mode
// starts at IssuerUp; SetMode changes what discovery returns.
type Issuer struct {
	URL         string
	sign        func(claims map[string]any) string
	mode        atomic.Int32
	discoveries atomic.Int32
}

// NewIssuer starts a test OIDC provider at IssuerUp.
func NewIssuer(t *testing.T) *Issuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: "k1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	issuer := &Issuer{}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	issuer.URL = srv.URL
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		issuer.discoveries.Add(1)
		switch IssuerMode(issuer.mode.Load()) {
		case IssuerDown:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case IssuerWrong:
			_ = json.NewEncoder(w).Encode(map[string]any{"issuer": "https://other.example", "jwks_uri": srv.URL + "/keys"})
			return
		case IssuerNoKeys:
			_ = json.NewEncoder(w).Encode(map[string]any{"issuer": srv.URL})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer": srv.URL, "jwks_uri": srv.URL + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"},
			"authorization_endpoint": srv.URL + "/auth", "token_endpoint": srv.URL + "/token",
		})
	})
	mux.HandleFunc("/keys", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k1", Algorithm: "RS256", Use: "sig"}}})
	})
	issuer.sign = func(claims map[string]any) string {
		all := map[string]any{"iss": srv.URL, "aud": "inbox", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()}
		maps.Copy(all, claims)
		token, err := jwt.Signed(signer).Claims(all).Serialize()
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	return issuer
}

// OIDCIssuer serves an OIDC discovery document and signing keys at the URL it returns. sign makes an
// ID token of that issuer for the audience "inbox", valid for an hour, with claims on top.
func OIDCIssuer(t *testing.T) (issuer string, sign func(claims map[string]any) string) {
	t.Helper()
	i := NewIssuer(t)
	return i.URL, i.sign
}

// SetMode changes what discovery returns.
func (i *Issuer) SetMode(mode IssuerMode) { i.mode.Store(int32(mode)) }

// Discoveries is how many times the discovery endpoint has been asked.
func (i *Issuer) Discoveries() int { return int(i.discoveries.Load()) }

// Sign makes an ID token of this issuer for the audience "inbox", valid for an
// hour, with claims on top.
func (i *Issuer) Sign(claims map[string]any) string { return i.sign(claims) }
