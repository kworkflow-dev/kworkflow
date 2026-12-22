package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"k8s.io/client-go/rest"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// ServiceAccountKeys checks a token's signature, issuer, audience and expiry against the
// cluster's ServiceAccount issuer, with no API call per token. Run reads the issuer and its
// keys from the API server on a timer only, so a token that names an unknown key ID can't
// make it read them again. Until the first read succeeds, every token gets 503, and a failed
// read keeps the keys it has (TestServiceAccountKeysRefresh).
type ServiceAccountKeys struct {
	http   *http.Client
	host   string
	logger *slog.Logger
	keys   atomic.Pointer[issuerKeys]
}

type issuerKeys struct {
	issuer string
	set    *oidc.StaticKeySet
}

// keysRefresh is how often Run reads the keys, and keysRetry how soon it tries again after
// a failed read.
const (
	keysRefresh = 5 * time.Minute
	keysRetry   = 10 * time.Second
)

// signingAlgs are the algorithms the API server signs ServiceAccount tokens with.
var signingAlgs = []string{oidc.RS256, oidc.ES256, oidc.ES384, oidc.ES512}

var errNoKeys = httpx.Error(http.StatusServiceUnavailable, "the ServiceAccount issuer's keys aren't loaded yet")

// NewServiceAccountKeys reads keys from the API server cfg names. The server's
// ServiceAccount needs get on /.well-known/openid-configuration and /openid/v1/jwks.
func NewServiceAccountKeys(cfg *rest.Config, logger *slog.Logger) (*ServiceAccountKeys, error) {
	client, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	client.Transport = otelhttp.NewTransport(client.Transport)
	return &ServiceAccountKeys{http: client, host: strings.TrimSuffix(cfg.Host, "/"), logger: logger}, nil
}

// Run reads the keys now and every keysRefresh until ctx ends, or every keysRetry while
// reads fail.
func (k *ServiceAccountKeys) Run(ctx context.Context) {
	for {
		wait := keysRefresh
		if err := k.refresh(ctx); err != nil {
			k.logger.ErrorContext(ctx, "read the ServiceAccount issuer's keys", "error", err)
			wait = keysRetry
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (k *ServiceAccountKeys) refresh(ctx context.Context) error {
	var discovery struct {
		Issuer string `json:"issuer"`
	}
	if err := k.get(ctx, "/.well-known/openid-configuration", &discovery); err != nil {
		return err
	}
	var set jose.JSONWebKeySet
	if err := k.get(ctx, "/openid/v1/jwks", &set); err != nil {
		return err
	}
	keys := &oidc.StaticKeySet{}
	for _, key := range set.Keys {
		keys.PublicKeys = append(keys.PublicKeys, key.Key)
	}
	k.keys.Store(&issuerKeys{issuer: discovery.Issuer, set: keys})
	return nil
}

func (k *ServiceAccountKeys) get(ctx context.Context, path string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, k.host+path, nil)
	if err != nil {
		return err
	}
	resp, err := k.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", path, resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

// verify returns errBadToken unless the issuer signed token for audience and it hasn't
// expired, or errNoKeys before the first read.
func (k *ServiceAccountKeys) verify(ctx context.Context, token, audience string) error {
	keys := k.keys.Load()
	if keys == nil {
		return errNoKeys
	}
	// go-jose ignores a part's unused trailing bits, so one token has many spellings, each a
	// new cache key that would spend the budget (TestOneTokenHasOneSpelling).
	for part := range strings.SplitSeq(token, ".") {
		if _, err := base64.RawURLEncoding.Strict().DecodeString(part); err != nil {
			return errBadToken
		}
	}
	verifier := oidc.NewVerifier(keys.issuer, keys.set, &oidc.Config{ClientID: audience, SupportedSigningAlgs: signingAlgs})
	if _, err := verifier.Verify(ctx, token); err != nil {
		return errBadToken
	}
	return nil
}
