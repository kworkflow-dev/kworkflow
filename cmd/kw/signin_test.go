package main

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/require"
)

// fakeProvider signs one person in with a device code. Each refresh token works once, and using one again
// ends the sign-in.
type fakeProvider struct {
	*httptest.Server
	key *rsa.PrivateKey

	mu      sync.Mutex
	codes   int
	pending int    // how often the token endpoint still says that the person hasn't entered the code
	refuse  string // the error for a device code
	lasts   time.Duration
	refresh int // the number of the refresh token that works, or 0
	renewed int
	scope   string
}

func newFakeProvider(t *testing.T) *fakeProvider {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p := &fakeProvider{key: key, lasts: time.Hour}
	mux := http.NewServeMux()
	p.Server = httptest.NewServer(mux)
	t.Cleanup(p.Close)
	answer := func(w http.ResponseWriter, status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		answer(w, http.StatusOK, map[string]any{
			"issuer": p.URL, "jwks_uri": p.URL + "/keys", "token_endpoint": p.URL + "/token", "device_authorization_endpoint": p.URL + "/code",
			"id_token_signing_alg_values_supported": []string{"RS256"}, "scopes_supported": []string{"openid", "groups", "offline_access"},
		})
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, _ *http.Request) {
		answer(w, http.StatusOK, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k", Algorithm: "RS256"}}})
	})
	mux.HandleFunc("POST /code", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.codes++
		p.scope = r.PostFormValue("scope")
		answer(w, http.StatusOK, map[string]any{"device_code": "device", "user_code": "ABCD\x1b[2J-EFGH", "verification_uri": p.URL + "/device", "expires_in": 60, "interval": 1})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		refused := ""
		switch {
		case r.PostFormValue("client_id") != "kw":
			refused = "invalid_client"
		case r.PostFormValue("grant_type") == "refresh_token":
			if p.refresh == 0 || r.PostFormValue("refresh_token") != fmt.Sprint("refresh-", p.refresh) {
				p.refresh = 0
				refused = "invalid_grant"
			}
			p.renewed++
		case p.refuse != "":
			refused = p.refuse
		case p.pending > 0:
			p.pending--
			refused = "authorization_pending"
		}
		if refused != "" {
			answer(w, http.StatusBadRequest, map[string]string{"error": refused})
			return
		}
		p.refresh++
		answer(w, http.StatusOK, map[string]any{"access_token": "access", "token_type": "bearer", "refresh_token": fmt.Sprint("refresh-", p.refresh), "id_token": p.idToken(t)})
	})
	return p
}

func (p *fakeProvider) idToken(t *testing.T) string {
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: p.key, KeyID: "k"}}, nil)
	if err != nil {
		t.Error(err)
		return ""
	}
	raw, err := jwt.Signed(signer).Claims(map[string]any{"iss": p.URL, "aud": "kw", "sub": "alice", "exp": time.Now().Add(p.lasts).Unix(), "n": p.refresh}).Serialize()
	if err != nil {
		t.Error(err)
	}
	return raw
}

func (p *fakeProvider) set(change func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	change()
}

func (p *fakeProvider) signIn(t *testing.T, path string) *signIn {
	t.Helper()
	s, err := newSignIn(p.URL, "kw", path)
	require.NoError(t, err)
	return s
}

func TestSignInWithACode(t *testing.T) {
	p := newFakeProvider(t)
	p.pending = 1
	path := filepath.Join(t.TempDir(), "kworkflow", "sign-in.json")
	var out bytes.Buffer
	s := p.signIn(t, path)
	require.NoError(t, s.start(t.Context(), &out))
	require.Contains(t, out.String(), p.URL+"/device\n")
	require.Contains(t, out.String(), "  ABCD[2J-EFGH\n")
	require.Equal(t, "openid groups offline_access", p.scope)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	first, err := s.token(t.Context())
	require.NoError(t, err)
	again, err := s.token(t.Context())
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.Zero(t, p.renewed)

	s.expiry = time.Now().Add(renewBefore)
	renewed, err := s.token(t.Context())
	require.NoError(t, err)
	require.NotEqual(t, first, renewed)

	out.Reset()
	require.NoError(t, p.signIn(t, path).start(t.Context(), &out))
	require.Empty(t, out.String())
	require.Equal(t, 1, p.codes)
}

func TestTwoProgramsShareASignIn(t *testing.T) {
	p := newFakeProvider(t)
	path := filepath.Join(t.TempDir(), "sign-in.json")
	require.NoError(t, p.signIn(t, path).start(t.Context(), io.Discard))
	p.set(func() { p.lasts = renewBefore / 2 }) // Each request renews.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			s := p.signIn(t, path)
			if err := s.start(t.Context(), io.Discard); err != nil {
				t.Error(err)
				return
			}
			for range 10 {
				if _, err := s.token(t.Context()); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, 1, p.codes)
	require.Equal(t, 44, p.renewed)
}

func TestASignInThatEnded(t *testing.T) {
	p := newFakeProvider(t)
	path := filepath.Join(t.TempDir(), "sign-in.json")
	s := p.signIn(t, path)
	require.NoError(t, s.start(t.Context(), io.Discard))
	s.expiry = time.Time{}
	p.set(func() { p.refresh = 0 })
	c := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("a request without a token") })
	c.signIn = s
	_, err := c.send(t.Context(), "run/team-a/ship/1", "key", "go on")
	require.EqualError(t, err, errSignedOut.Error())
	require.False(t, mayHaveArrived(err))

	require.NoError(t, p.signIn(t, path).start(t.Context(), io.Discard))
	require.Equal(t, 2, p.codes)

	for name, saved := range map[string]string{
		"half written":       `{"issuer":"`,
		"another client's":   `{"issuer":"` + p.URL + `","clientID":"other","refreshToken":"refresh-1"}`,
		"another provider's": `{"issuer":"https://idp.example.com","clientID":"kw","refreshToken":"refresh-1"}`,
	} {
		require.NoError(t, os.WriteFile(path, []byte(saved), 0o600))
		before := p.codes
		require.NoError(t, p.signIn(t, path).start(t.Context(), io.Discard), name)
		require.Equal(t, before+1, p.codes, name)
	}
}

func TestAProviderOutageKeepsTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	path := filepath.Join(t.TempDir(), "sign-in.json")
	s := p.signIn(t, path)
	require.NoError(t, s.start(t.Context(), io.Discard))
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	s.expiry = time.Time{}
	p.Close()
	_, err = s.token(t.Context())
	require.ErrorContains(t, err, "renew your sign-in: ")
	require.ErrorContains(t, p.signIn(t, path).start(t.Context(), io.Discard), "reach the OIDC provider: ")
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestACodeThatNobodyEnters(t *testing.T) {
	p := newFakeProvider(t)
	for refuse, want := range map[string]string{"expired_token": "nobody entered the code in time", "access_denied": "sign in: "} {
		p.set(func() { p.refuse = refuse })
		require.ErrorContains(t, p.signIn(t, filepath.Join(t.TempDir(), "sign-in.json")).start(t.Context(), io.Discard), want)
	}
}

func TestOthersCantReadTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	path := filepath.Join(t.TempDir(), "sign-in.json")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	require.NoError(t, os.Chmod(path, 0o640))
	require.ErrorContains(t, p.signIn(t, path).start(t.Context(), io.Discard), "other users can read")
	require.Zero(t, p.codes)
}
