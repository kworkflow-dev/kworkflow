package kagent

import (
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// InvokerTokens calls each namespace's agents as that namespace's invoker ServiceAccount,
// minting tokens through the TokenRequest API. kagent binds a session and an agent's
// memory to the caller, so one identity per namespace keeps tenants' sessions apart.
// kagent itself authorizes nothing per caller; the compiler keeps agent references inside
// a workflow's namespace.
type InvokerTokens struct {
	Kube           ctrlclient.Client
	ServiceAccount string
	Audience       string

	mu      sync.Mutex
	tokens  map[string]invokerToken
	minting singleflight.Group
}

type invokerToken struct {
	value     string
	refreshAt time.Time
}

// tokenLifetime is what the worker asks for. A token is reused for most of it.
const tokenLifetime = time.Hour

// Token returns namespace's invoker token. Callers for one namespace share a mint, and a
// mint blocks no other namespace, as TestInvokerTokensShareAMintPerNamespace and
// TestInvokerTokensSlowMintBlocksOnlyItsNamespace show.
func (t *InvokerTokens) Token(ctx context.Context, namespace string) (string, error) {
	t.mu.Lock()
	cached, ok := t.tokens[namespace]
	t.mu.Unlock()
	if ok && time.Now().Before(cached.refreshAt) {
		return cached.value, nil
	}
	token, err, _ := t.minting.Do(namespace, func() (any, error) { return t.mint(ctx, namespace) })
	if err != nil {
		return "", err
	}
	return token.(string), nil
}

func (t *InvokerTokens) mint(ctx context.Context, namespace string) (string, error) {
	seconds := int64(tokenLifetime.Seconds())
	req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{t.Audience}, ExpirationSeconds: &seconds}}
	sa := &corev1.ServiceAccount{Namespace: namespace, Name: t.ServiceAccount}
	if err := t.Kube.SubResource("token").Create(ctx, sa, req); err != nil {
		return "", fmt.Errorf("mint a token for %s/%s: %w", namespace, t.ServiceAccount, err)
	}
	issued := time.Now()
	// The granted expiry is on the API server's clock. Capping at what was asked for keeps
	// a server clock running ahead from stretching reuse past the real expiry.
	lifetime := min(req.Status.ExpirationTimestamp.Sub(issued), tokenLifetime)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tokens == nil {
		t.tokens = map[string]invokerToken{}
	}
	t.tokens[namespace] = invokerToken{value: req.Status.Token, refreshAt: issued.Add(lifetime * 4 / 5)}
	return req.Status.Token, nil
}
