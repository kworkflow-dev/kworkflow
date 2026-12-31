package main

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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

	mu        sync.Mutex
	codes     int
	pending   int    // how often the token endpoint still says that the person hasn't entered the code
	refuse    string // the error for a device code
	lasts     time.Duration
	refresh   int // the number of the refresh token that works, or 0
	renewed   int
	scope     string
	codeLasts int                                               // in seconds
	noRefresh bool                                              // gives no refresh token
	claims    map[string]any                                    // in the ID token, over the usual ones
	noID      bool                                              // answers a renewal without an ID token
	broken    func(w http.ResponseWriter, r *http.Request) bool // answers instead, when it returns true
	extra     map[string]any                                    // in the discovery document
}

func newFakeProvider(t *testing.T) *fakeProvider {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p := &fakeProvider{key: key, lasts: time.Hour, codeLasts: 60}
	mux := http.NewServeMux()
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		broken := p.broken
		p.mu.Unlock()
		if broken == nil || !broken(w, r) {
			mux.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(p.Close)
	answer := func(w http.ResponseWriter, status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		doc := map[string]any{
			"issuer": p.URL, "jwks_uri": p.URL + "/keys", "token_endpoint": p.URL + "/token", "device_authorization_endpoint": p.URL + "/code",
			"id_token_signing_alg_values_supported": []string{"RS256"}, "scopes_supported": []string{"openid", "groups", "offline_access"},
		}
		maps.Copy(doc, p.extra)
		answer(w, http.StatusOK, doc)
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, _ *http.Request) {
		answer(w, http.StatusOK, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k", Algorithm: "RS256"}}})
	})
	mux.HandleFunc("POST /code", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.codes++
		p.scope = r.PostFormValue("scope")
		answer(w, http.StatusOK, map[string]any{"device_code": "device", "user_code": "ABCD\x1b[2J\n-EFGH", "verification_uri": p.URL + "/device\x1b[2J\n", "expires_in": p.codeLasts, "interval": 1})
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
		tokens := map[string]any{"access_token": "access", "token_type": "bearer", "refresh_token": fmt.Sprint("refresh-", p.refresh), "id_token": p.idToken(t)}
		if p.noID && r.PostFormValue("grant_type") == "refresh_token" {
			delete(tokens, "id_token")
		}
		if p.noRefresh {
			delete(tokens, "refresh_token")
		}
		answer(w, http.StatusOK, tokens)
	})
	return p
}

func (p *fakeProvider) idToken(t *testing.T) string {
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: p.key, KeyID: "k"}}, nil)
	if err != nil {
		t.Error(err)
		return ""
	}
	claims := map[string]any{"iss": p.URL, "aud": "kw", "sub": "alice", "exp": time.Now().Add(p.lasts).Unix(), "n": p.refresh}
	maps.Copy(claims, p.claims)
	raw, err := jwt.Signed(signer).Claims(claims).Serialize()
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

func (p *fakeProvider) signIn(t *testing.T, dir string) *signIn {
	t.Helper()
	s, err := newSignIn(p.URL, "kw", dir)
	require.NoError(t, err)
	return s
}

func TestSignInWithACode(t *testing.T) {
	p := newFakeProvider(t)
	p.pending = 1
	dir := filepath.Join(t.TempDir(), "kworkflow")
	var out bytes.Buffer
	s := p.signIn(t, dir)
	require.NoError(t, s.start(t.Context(), &out))
	require.Contains(t, out.String(), "  "+p.URL+"/device[2J\n")
	require.Contains(t, out.String(), "  ABCD[2J -EFGH\n")
	require.Equal(t, "openid groups offline_access", p.scope)
	info, err := os.Stat(s.path)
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
	require.NoError(t, p.signIn(t, dir).start(t.Context(), &out))
	require.Empty(t, out.String())
	require.Equal(t, 1, p.codes)
}

func TestTwoProgramsShareASignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	p.set(func() { p.lasts = renewBefore / 2 }) // Each request renews.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			s := p.signIn(t, dir)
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
	dir := t.TempDir()
	s := p.signIn(t, dir)
	require.NoError(t, s.start(t.Context(), io.Discard))
	s.expiry = time.Time{}
	p.set(func() { p.refresh = 0 })
	c := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("a request without a token") })
	c.signIn = s
	_, err := c.send(t.Context(), "run/team-a/ship/1", "key", "go on")
	require.EqualError(t, err, errSignedOut.Error())
	require.False(t, mayHaveArrived(err))

	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	require.Equal(t, 2, p.codes)
	_, err = s.token(t.Context()) // The other kw signed in for this one too.
	require.NoError(t, err)
}

func TestAProviderOutageKeepsTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	s := p.signIn(t, dir)
	require.NoError(t, s.start(t.Context(), io.Discard))
	before, err := os.ReadFile(s.path)
	require.NoError(t, err)
	s.expiry = time.Time{}
	p.Close()
	_, err = s.token(t.Context())
	require.ErrorContains(t, err, "renew your sign-in: ")
	require.ErrorContains(t, p.signIn(t, dir).start(t.Context(), io.Discard), "reach the OIDC provider. ")
	after, err := os.ReadFile(s.path)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestACodeThatNobodyEnters(t *testing.T) {
	p := newFakeProvider(t)
	for refuse, want := range map[string]string{"expired_token": "nobody entered the code in time", "access_denied": "refused the sign-in", "invalid_client": "refuses kw's client", "invalid_request": "sign in: the OIDC provider answered with status 400"} {
		p.set(func() { p.refuse = refuse })
		require.ErrorContains(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard), want)
	}
}

func TestOthersCantReadTheSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	s := p.signIn(t, dir)
	require.NoError(t, os.WriteFile(s.path, nil, 0o600))
	require.NoError(t, os.Chmod(s.path, 0o640))
	require.ErrorContains(t, s.start(t.Context(), io.Discard), "other users can read")
	require.Zero(t, p.codes)
}

func TestARenewalThatNeverWorksAsksForACode(t *testing.T) {
	refuse := func(status int, code string) func(*fakeProvider) {
		return func(p *fakeProvider) {
			p.broken = func(w http.ResponseWriter, r *http.Request) bool {
				if r.PostFormValue("grant_type") != "refresh_token" {
					return false
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				fmt.Fprintf(w, `{"error":%q}`, code)
				return true
			}
		}
	}
	for name, change := range map[string]func(*fakeProvider){
		"no ID token":                       func(p *fakeProvider) { p.noID = true },
		"status 400":                        refuse(http.StatusBadRequest, "unauthorized_client"),
		"status 401":                        refuse(http.StatusUnauthorized, "unauthorized_client"),
		"invalid_grant with another status": refuse(http.StatusForbidden, "invalid_grant"),
	} {
		t.Run(name, func(t *testing.T) {
			p := newFakeProvider(t)
			dir := t.TempDir()
			require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
			p.set(func() { change(p) })
			require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
			require.Equal(t, 2, p.codes)
		})
	}
}

func TestAPollThatFailsIsTriedAgain(t *testing.T) {
	p := newFakeProvider(t)
	p.codeLasts = 0 // The provider doesn't say.
	var polls []time.Time
	p.broken = func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/token" {
			return false
		}
		polls = append(polls, time.Now())
		switch len(polls) {
		case 1:
			time.Sleep(100 * time.Millisecond) // longer than the client waits
		case 2:
			http.Error(w, "busy", http.StatusBadGateway)
		}
		return len(polls) <= 2
	}
	s := p.signIn(t, t.TempDir())
	s.http.Timeout = 50 * time.Millisecond
	require.NoError(t, s.start(t.Context(), io.Discard))
	require.Len(t, polls, 3)
	require.GreaterOrEqual(t, polls[2].Sub(polls[1]), 3*time.Second) // The first wait was 1 s, and each failure doubles it.
}

func TestTheRefreshTokenGoesOnlyToTheProvider(t *testing.T) {
	stranger := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("a stranger got a request") }))
	t.Cleanup(stranger.Close)
	p := newFakeProvider(t)
	dir := t.TempDir()
	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	p.set(func() {
		p.broken = func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/token" {
				http.Redirect(w, r, stranger.URL, http.StatusTemporaryRedirect)
			}
			return r.URL.Path == "/token"
		}
	})
	require.ErrorContains(t, p.signIn(t, dir).start(t.Context(), io.Discard), "sent a redirect")

	for _, endpoint := range []string{"token_endpoint", "device_authorization_endpoint"} {
		p := newFakeProvider(t)
		p.extra = map[string]any{endpoint: "http://idp.example.com/x"}
		require.ErrorContains(t, p.signIn(t, dir).start(t.Context(), io.Discard), "isn't https")
	}
}

func TestAProviderThatListsNoScopes(t *testing.T) {
	p := newFakeProvider(t)
	p.extra = map[string]any{"scopes_supported": nil}
	require.NoError(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard))
	require.Equal(t, "openid profile email groups offline_access", p.scope)
}

func TestAnIDTokenThatLooksExpired(t *testing.T) {
	p := newFakeProvider(t)
	p.lasts = -time.Minute
	require.ErrorContains(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard), "check this machine's clock")
}

func TestAnErrorIsSafeToPrint(t *testing.T) {
	p := newFakeProvider(t)
	for _, path := range []string{"/.well-known/openid-configuration", "/code"} {
		p.set(func() {
			p.broken = func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == path {
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, `{"error":"no","error_description":"a\u001b[2J\nb"}`+"\x1b[2J\n")
				}
				return r.URL.Path == path
			}
		})
		err := p.signIn(t, t.TempDir()).start(t.Context(), io.Discard)
		require.ErrorContains(t, err, "\x1b", path)
		var out bytes.Buffer
		report(&out, err)
		require.NotContains(t, out.String(), "\x1b", path)
		require.Equal(t, 1, strings.Count(out.String(), "\n"), path)
	}
}

func TestAProviderThatStopsAnsweringIsNotAnIdlePerson(t *testing.T) {
	p := newFakeProvider(t)
	p.broken = func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/token" {
			http.Error(w, "down for maintenance", http.StatusServiceUnavailable)
		}
		return r.URL.Path == "/token"
	}
	p.codeLasts = 2
	require.ErrorContains(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard), "answered with status 503")
}

func TestACodeThatEnds(t *testing.T) {
	p := newFakeProvider(t)
	p.codeLasts, p.pending = 2, 10
	require.ErrorContains(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard), "nobody entered the code in time")
}

func TestEachProviderAndClientHasItsOwnSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	first := p.signIn(t, dir)
	require.NoError(t, first.start(t.Context(), io.Discard))
	for _, other := range [][2]string{{p.URL, "other"}, {"https://idp.example.com", "kw"}} {
		s, err := newSignIn(other[0], other[1], dir)
		require.NoError(t, err)
		require.NotEqual(t, first.path, s.path)
		_, err = s.token(t.Context())
		require.ErrorIs(t, err, errSignedOut)
	}
	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	require.Equal(t, 1, p.codes)
}

func TestAKilledSaveLeavesNoHalfWrittenSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	s := p.signIn(t, dir)
	require.NoError(t, s.start(t.Context(), io.Discard))
	require.NoError(t, os.WriteFile(s.path+".new", []byte("a longer token that isn't whole"), 0o600))
	require.NoError(t, os.Chmod(s.path+".new", 0o644))
	old, err := os.Open(s.path)
	require.NoError(t, err)
	defer old.Close()
	for range 2 {
		require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	}
	require.Equal(t, 1, p.codes)
	b, err := io.ReadAll(old)
	require.NoError(t, err)
	require.Equal(t, "refresh-1", string(b)) // A save writes nothing into the file that it replaces.
	b, err = os.ReadFile(s.path)
	require.NoError(t, err)
	require.Equal(t, "refresh-3", string(b))
	info, err := os.Stat(s.path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestAnErrorDoesntShowASecret(t *testing.T) {
	for name, answer := range map[string]func(w http.ResponseWriter, r *http.Request, secret string){
		"refusal": func(w http.ResponseWriter, _ *http.Request, secret string) {
			http.Error(w, secret, http.StatusForbidden)
		},
		"failure": func(w http.ResponseWriter, _ *http.Request, secret string) {
			http.Error(w, secret, http.StatusInternalServerError)
		},
		"redirect": func(w http.ResponseWriter, r *http.Request, secret string) {
			http.Redirect(w, r, "/?echo="+secret, http.StatusTemporaryRedirect)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newFakeProvider(t)
			p.codeLasts = 2
			dir := t.TempDir()
			require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
			p.set(func() {
				p.broken = func(w http.ResponseWriter, r *http.Request) bool {
					if r.URL.Path == "/token" {
						answer(w, r, "secret-"+r.PostFormValue("refresh_token")+r.PostFormValue("device_code"))
					}
					return r.URL.Path == "/token"
				}
			})
			for _, dir := range []string{dir, t.TempDir()} { // a renewal and a new sign-in
				err := p.signIn(t, dir).start(t.Context(), io.Discard)
				require.ErrorContains(t, err, "the OIDC provider")
				require.NotContains(t, err.Error(), "secret-")
			}
		})
	}
}

func TestA401WithoutAReason(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	s := p.signIn(t, dir)
	require.NoError(t, s.start(t.Context(), io.Discard))
	p.set(func() {
		p.broken = func(w http.ResponseWriter, r *http.Request) bool {
			refresh := r.PostFormValue("grant_type") == "refresh_token"
			if refresh {
				http.Error(w, "no", http.StatusUnauthorized)
			}
			return refresh
		}
	})
	s.expiry = time.Time{}
	_, err := s.token(t.Context())
	require.ErrorIs(t, err, errRefused)
	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	require.Equal(t, 2, p.codes)
}

func TestARefusedClientIsNotAnEndedSignIn(t *testing.T) {
	p := newFakeProvider(t)
	dir := t.TempDir()
	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	p.set(func() {
		p.broken = func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/token" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"error":"invalid_client"}`)
			}
			return r.URL.Path == "/token"
		}
	})
	require.ErrorContains(t, p.signIn(t, dir).start(t.Context(), io.Discard), "refuses kw's client")
	p.set(func() { p.broken = nil })
	require.NoError(t, p.signIn(t, dir).start(t.Context(), io.Discard))
	require.Equal(t, 1, p.codes)
}

func TestAProviderWithoutRefreshTokens(t *testing.T) {
	p := newFakeProvider(t)
	p.noRefresh = true
	require.ErrorContains(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard), "gave kw no refresh token")
}

func TestAnIDTokenForSomethingElse(t *testing.T) {
	for claim, want := range map[string]string{"aud": "expected audience", "iss": "issued by a different provider"} {
		p := newFakeProvider(t)
		p.claims = map[string]any{claim: "https://other.example.com"}
		require.ErrorContains(t, p.signIn(t, t.TempDir()).start(t.Context(), io.Discard), want)
	}
}
