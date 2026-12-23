package inbox

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// OIDC accepts ID tokens from one issuer, the way the Kubernetes API server does: the
// username and groups come from configurable claims and take a prefix, and an email
// username is refused when the token says email_verified is not true. A token whose
// prefixed username or any prefixed group starts with system: is refused, as
// TestOIDCRefusesSystemIdentities shows. The API server's userValidationRules can be set to
// do the same.
// A browser reaches the inbox through a proxy such as oauth2-proxy that logs the person in
// and forwards the ID token as a bearer token; the inbox verifies it itself, because a
// forwarded user header could be set by anything in the cluster.
type OIDC struct {
	Verifier     *oidc.IDTokenVerifier
	UserClaim    string
	UserPrefix   string
	GroupsClaim  string
	GroupsPrefix string
	// AccountClaims names, by system, the claim that holds the person's account there, such
	// as {"github": "github_login"}. Only the issuer may set these claims, or a person
	// could name someone else's account and approve their own run.
	AccountClaims map[string]string
}

// NewVerifier reads the issuer's discovery document. caFile, if set, is the only CA the
// issuer is trusted under.
func NewVerifier(ctx context.Context, issuer, clientID, caFile string) (*oidc.IDTokenVerifier, error) {
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no certificate", caFile)
		}
		ctx = oidc.ClientContext(ctx, &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}})
	}
	provider, err := oidc.NewProvider(ctx, issuer)
	if err != nil {
		return nil, fmt.Errorf("oidc issuer %s: %w", issuer, err)
	}
	return provider.Verifier(&oidc.Config{ClientID: clientID}), nil
}

// UsernamePrefix resolves a prefix flag as the Kubernetes API server resolves
// --oidc-username-prefix: empty means the issuer and # unless the claim is email, and "-"
// means none.
func UsernamePrefix(flag, claim, issuer string) string {
	switch {
	case flag == "-":
		return ""
	case flag == "" && claim != "email":
		return issuer + "#"
	}
	return flag
}

// GroupsPrefix resolves a groups prefix flag: empty means "oidc:", and "-" means none.
// oidc is the name of the inbox's one issuer, so its groups differ from groups the
// cluster binds for another source, such as kubeadm:cluster-admins.
func GroupsPrefix(flag string) string {
	switch flag {
	case "-":
		return ""
	case "":
		return "oidc:"
	}
	return flag
}

// maxOIDCToken fits an Entra ID token at its 200-group limit, past which Entra sends a
// link in place of the groups. A longer token is refused before any parse
// (TestOIDCIdentifiesFromTheConfiguredClaims).
const maxOIDCToken = 16 << 10

func (o *OIDC) identify(r *http.Request) (Identity, bool) {
	raw := httpx.BearerToken(r.Header)
	if raw == "" || len(raw) > maxOIDCToken {
		return Identity{}, false
	}
	token, err := o.Verifier.Verify(r.Context(), raw)
	if err != nil {
		return Identity{}, false
	}
	var claims map[string]any
	if token.Claims(&claims) != nil {
		return Identity{}, false
	}
	user, _ := claims[o.UserClaim].(string)
	if user == "" {
		return Identity{}, false
	}
	if verified, ok := claims["email_verified"]; ok && o.UserClaim == "email" && verified != true {
		return Identity{}, false
	}
	id := Identity{User: o.UserPrefix + user}
	if strings.HasPrefix(id.User, "system:") {
		return Identity{}, false
	}
	for system, claim := range o.AccountClaims {
		account, _ := claims[claim].(string)
		if account = strings.TrimSpace(account); account != "" {
			if id.Accounts == nil {
				id.Accounts = map[string]string{}
			}
			id.Accounts[system] = account
		}
	}
	groups, _ := claims[o.GroupsClaim].([]any)
	for _, g := range groups {
		if name, ok := g.(string); ok && name != "" {
			group := o.GroupsPrefix + name
			if strings.HasPrefix(group, "system:") {
				return Identity{}, false
			}
			id.Groups = append(id.Groups, group)
		}
	}
	return id, true
}
