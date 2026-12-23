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

// ServiceAccountKeys checks a token's signature, audience and expiry against the cluster's
// ServiceAccount signing keys, with no API call per token. Run reads the keys from the API
// server on a timer only, so a token that names an unknown key ID can't make it read them
// again. Until the first read succeeds every token gets 503. A read that yields no usable
// key keeps the keys it has, and a key it can't decode is skipped
// (TestServiceAccountKeysRefresh).
type ServiceAccountKeys struct {
	http   *http.Client
	host   string
	logger *slog.Logger
	keys   atomic.Pointer[signingKeys]
}

type signingKeys struct {
	ids map[string]bool
	set *oidc.StaticKeySet
}

// keysRefresh is how often Run reads the keys, and keysRetry how soon it tries again after
// a failed read.
const (
	keysRefresh = 5 * time.Minute
	keysRetry   = 10 * time.Second
)

// maxServiceAccountToken is more than twice the largest ServiceAccount token, one with a
// 4096-bit RSA signature and names of the maximum length, which is about 3 KiB. Longer
// tokens get 401 before any parse (TestBadTokensCostNoReviews).
const maxServiceAccountToken = 8 << 10

// signingAlgs are the algorithms the API server signs ServiceAccount tokens with.
var signingAlgs = []string{oidc.RS256, oidc.ES256, oidc.ES384, oidc.ES512}

var (
	errNoKeys = httpx.Error(http.StatusServiceUnavailable, "the ServiceAccount signing keys aren't loaded yet")
	// errUnknownKey is a 503, so a sender such as Alertmanager, which retries only a 5xx,
	// sends again after the next read picks up a new key
	// (TestAnUnknownKeyIDGetsA503WithoutAnAlert).
	errUnknownKey = httpx.Error(http.StatusServiceUnavailable, "the token's signing key isn't loaded")
)

// NewServiceAccountKeys reads keys from the API server cfg names. The server's
// ServiceAccount needs get on /openid/v1/jwks.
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
			k.logger.ErrorContext(ctx, "read the ServiceAccount signing keys", "error", err)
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
	var set struct{ Keys []json.RawMessage }
	if err := k.get(ctx, "/openid/v1/jwks", &set); err != nil {
		return err
	}
	keys := &signingKeys{ids: map[string]bool{}, set: &oidc.StaticKeySet{}}
	for _, raw := range set.Keys {
		var key jose.JSONWebKey
		if err := key.UnmarshalJSON(raw); err != nil || !key.Valid() {
			k.logger.WarnContext(ctx, "skip a ServiceAccount signing key that can't be read", "error", err)
			continue
		}
		keys.ids[key.KeyID] = true
		keys.set.PublicKeys = append(keys.set.PublicKeys, key.Key)
	}
	if len(keys.set.PublicKeys) == 0 {
		return fmt.Errorf("GET /openid/v1/jwks: no usable key in %d", len(set.Keys))
	}
	k.keys.Store(keys)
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

// verify returns nil when a loaded key signed token for audience and it hasn't expired. It
// returns errNoKeys before the first read, errUnknownKey when an unexpired token for
// audience names a key ID that isn't loaded, and errBadToken otherwise. It doesn't check
// the issuer, because the API server may trust more than one, and the TokenReview that
// follows decides.
func (k *ServiceAccountKeys) verify(ctx context.Context, token, audience string) error {
	keys := k.keys.Load()
	if keys == nil {
		return errNoKeys
	}
	if len(token) > maxServiceAccountToken {
		return errBadToken
	}
	// go-jose ignores a part's unused trailing bits, so one token has many spellings, each a
	// new cache key that would spend the budget (TestOneTokenHasOneSpelling).
	for part := range strings.SplitSeq(token, ".") {
		if _, err := base64.RawURLEncoding.Strict().DecodeString(part); err != nil {
			return errBadToken
		}
	}
	jws, err := jose.ParseSignedCompact(token, []jose.SignatureAlgorithm{jose.RS256, jose.ES256, jose.ES384, jose.ES512})
	if err != nil {
		return errBadToken
	}
	kid := jws.Signatures[0].Header.KeyID
	unknown := kid != "" && !keys.ids[kid]
	// With no key to check the signature, the claims only choose between a 503 and a 401.
	verifier := oidc.NewVerifier("", keys.set, &oidc.Config{ClientID: audience, SupportedSigningAlgs: signingAlgs, SkipIssuerCheck: true, InsecureSkipSignatureCheck: unknown})
	if _, err := verifier.Verify(ctx, token); err != nil {
		return errBadToken
	}
	if unknown {
		return errUnknownKey
	}
	return nil
}
