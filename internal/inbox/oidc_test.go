package inbox

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/require"
)

const issuer = "https://idp.example"

// testIssuer signs ID tokens and verifies them as the inbox would, with no discovery.
func testIssuer(t *testing.T) (*OIDC, func(claims map[string]any) string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	require.NoError(t, err)
	verifier := oidc.NewVerifier(issuer, &oidc.StaticKeySet{PublicKeys: []crypto.PublicKey{key.Public()}}, &oidc.Config{ClientID: "inbox"})
	sign := func(claims map[string]any) string {
		token, err := jwt.Signed(signer).Claims(claims).Serialize()
		require.NoError(t, err)
		return token
	}
	return &OIDC{Verifier: verifier, UserClaim: "email", GroupsClaim: "groups", GroupsPrefix: "oidc:"}, sign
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
	id, ok := o.identify(bearer(sign(standard(nil))))
	require.True(t, ok)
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
		_, ok := o.identify(bearer(token))
		require.False(t, ok, name)
	}
}

func TestOIDCReadsAccountsInOtherSystemsFromTheirClaims(t *testing.T) {
	o, sign := testIssuer(t)
	o.AccountClaims = map[string]string{"github": "github_login", "kubernetes": "k8s_user"}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer "+sign(standard(map[string]any{"github_login": " octocat\n", "k8s_user": 7})))
	id, ok := o.identify(r)
	require.True(t, ok)
	require.Equal(t, map[string]string{"github": "octocat"}, id.Accounts, "the account is trimmed, and a claim that isn't a string names no account")
	require.True(t, (&Inbox{OIDC: o}).Maps("github"))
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
		id, ok := o.identify(r)
		require.True(t, ok, c)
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
	} {
		o.UserClaim, o.UserPrefix, o.GroupsPrefix = c.claim, UsernamePrefix(c.flag, c.claim, issuer), GroupsPrefix(c.groupsPx)
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+c.token)
		id, ok := o.identify(r)
		if c.want == nil {
			require.False(t, ok, c.name)
			continue
		}
		require.True(t, ok, c.name)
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

// An issuer behind a private CA is reached only when that CA is given.
func TestNewVerifierTrustsTheGivenCA(t *testing.T) {
	var idp *httptest.Server
	idp = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": idp.URL, "jwks_uri": idp.URL + "/keys"})
	}))
	t.Cleanup(idp.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: idp.Certificate().Raw}), 0o600))

	_, err := NewVerifier(t.Context(), idp.URL, "inbox", ca)
	require.NoError(t, err)
	_, err = NewVerifier(t.Context(), idp.URL, "inbox", "")
	require.Error(t, err, "the system roots trusted a private CA")
}
