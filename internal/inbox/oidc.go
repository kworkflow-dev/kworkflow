package inbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// OIDC accepts ID tokens from one issuer, the way the Kubernetes API server does: the
// username and groups come from configurable claims and take a prefix, and an email
// username is refused when the token says email_verified is not true. A token whose
// prefixed username or any prefixed group starts with system:, kworkflow: or machine: is
// refused, as TestOIDCRefusesSystemIdentities shows. The API server's userValidationRules can be set to
// do the same.
// A browser reaches the inbox through a proxy such as oauth2-proxy that logs the person in
// and forwards the ID token as a bearer token; the inbox verifies it itself, because a
// forwarded user header could be set by anything in the cluster.
type OIDC struct {
	verifier atomic.Pointer[oidc.IDTokenVerifier]
	// Issuer is the issuer as the server is configured with it. A sign-in is Issuer, # and the token's
	// subject, and not the token's own iss, which go-oidc also accepts without https:// for Google
	// (TestASignInIsNamedByTheConfiguredIssuer).
	Issuer       string
	UserClaim    string
	UserPrefix   string
	GroupsClaim  string
	GroupsPrefix string
	// AccountClaims names, by system, the claim that holds the person's account there, such
	// as {"githubID": "github_id"}. Only the issuer may set these claims, or a person
	// could name someone else's account and approve their own run.
	AccountClaims map[string]string

	client    *http.Client
	clientIDs []string
	logger    *slog.Logger
}

var oidcRetry = 10 * time.Second

// go-oidc checks for one client only, so identify checks the audience (TestOIDCAcceptsEachOfItsClients).
var verifierConfig = &oidc.Config{SkipClientIDCheck: true}

// errOIDCNotReady says that the server has not read the discovery document yet. Inbox.identify answers it with a 503.
var errOIDCNotReady = errors.New("oidc issuer not loaded")

// NewOIDC reads the issuer's discovery document. caFile, if set, is the only CA the
// issuer is trusted under. It fails on a bad CA file and on a document that names another
// issuer. After any other failure it returns an OIDC that refuses ID tokens with
// errOIDCNotReady, and tries again every oidcRetry until ctx ends. The caller sets the
// claims and prefixes.
func NewOIDC(ctx context.Context, issuer string, clientIDs []string, caFile string, logger *slog.Logger) (*OIDC, error) {
	client, err := httpx.IssuerClient(caFile)
	if err != nil {
		return nil, err
	}
	o := &OIDC{Issuer: issuer, client: client, clientIDs: clientIDs, logger: logger}
	verifier, err := o.discover(ctx)
	if err == nil {
		o.verifier.Store(verifier)
		return o, nil
	}
	if _, ok := errors.AsType[*oidc.IssuerMismatchError](err); ok {
		return nil, fmt.Errorf("oidc issuer %s: %w", issuer, err)
	}
	logger.ErrorContext(ctx, "oidc issuer not reachable, retrying discovery", "issuer", issuer, "error", err)
	go o.retry(ctx, oidcRetry)
	return o, nil
}

func (o *OIDC) discover(ctx context.Context) (*oidc.IDTokenVerifier, error) {
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, o.client), o.Issuer)
	if err != nil {
		return nil, err
	}
	var doc struct {
		JWKSURI string `json:"jwks_uri"`
	}
	if err := provider.Claims(&doc); err != nil {
		return nil, err
	}
	if doc.JWKSURI == "" {
		return nil, fmt.Errorf("oidc issuer %s: discovery document has no jwks_uri", o.Issuer)
	}
	return provider.Verifier(verifierConfig), nil
}

// retry logs another issuer's name once until the answer changes. It logs no other
// failure, because NewOIDC logged the outage.
func (o *OIDC) retry(ctx context.Context, every time.Duration) {
	mismatched := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		verifier, err := o.discover(ctx)
		if err == nil {
			o.verifier.Store(verifier)
			o.logger.InfoContext(ctx, "oidc issuer reachable", "issuer", o.Issuer)
			return
		}
		if mismatch, ok := errors.AsType[*oidc.IssuerMismatchError](err); ok {
			if !mismatched {
				mismatched = true
				o.logger.ErrorContext(ctx, "oidc issuer names another issuer, retrying discovery",
					"issuer", mismatch.Provided, "discovered", mismatch.Discovered, "error", err)
			}
			continue
		}
		mismatched = false
	}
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

// accountFrom reads a person's account under key from decoded JSON, or returns "". An ID may
// be a number or text, and any other account is text.
func accountFrom(key string, v any) string {
	if key == engine.GitHubIDAccount {
		return engine.GitHubID(v)
	}
	name, _ := v.(string)
	return strings.TrimSpace(name)
}

var errReservedName = errors.New("the token names a user or group that starts with system:, kworkflow: or machine:, which are reserved")

// identify is the person whose ID token r carries, or why it carries none. An error quotes no part
// of the token but its signed claims.
func (o *OIDC) identify(r *http.Request) (Identity, error) {
	raw := httpx.BearerToken(r.Header)
	if raw == "" {
		return Identity{}, errors.New("no bearer token")
	}
	if len(raw) > maxOIDCToken {
		return Identity{}, fmt.Errorf("the token is over %d bytes", maxOIDCToken)
	}
	verifier := o.verifier.Load()
	if verifier == nil {
		if strings.Count(raw, ".") != 2 {
			return Identity{}, errors.New("malformed jwt")
		}
		return Identity{}, errOIDCNotReady
	}
	token, err := verifier.Verify(r.Context(), raw)
	if err != nil {
		return Identity{}, err
	}
	if !slices.ContainsFunc(token.Audience, func(aud string) bool { return slices.Contains(o.clientIDs, aud) }) {
		return Identity{}, fmt.Errorf("the token is for %q, not for a client of the inbox", token.Audience)
	}
	var claims map[string]any
	if err := token.Claims(&claims); err != nil {
		return Identity{}, err
	}
	user, _ := claims[o.UserClaim].(string)
	if user == "" {
		return Identity{}, fmt.Errorf("the token has no %s claim", o.UserClaim)
	}
	if verified, ok := claims["email_verified"]; ok && o.UserClaim == "email" && verified != true {
		return Identity{}, errors.New("the token's email_verified isn't true")
	}
	id := Identity{User: o.UserPrefix + user}
	if address, _ := claims["email"].(string); claims["email_verified"] == true {
		id.address = address
	}
	if token.Subject != "" {
		id.signIn = o.Issuer + "#" + token.Subject
	}
	if people.Reserved(id.User) {
		return Identity{}, errReservedName
	}
	for system, claim := range o.AccountClaims {
		if account := accountFrom(system, claims[claim]); account != "" {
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
			if people.Reserved(group) {
				return Identity{}, errReservedName
			}
			id.Groups = append(id.Groups, group)
		}
	}
	return id, nil
}
