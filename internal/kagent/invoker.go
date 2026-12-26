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

	mu     sync.Mutex
	tokens map[string]invokerToken
	// replaced is when each namespace's refused token last left the cache.
	replaced map[string]time.Time
	minting  singleflight.Group
}

type invokerToken struct {
	value     string
	refreshAt time.Time
}

const (
	// tokenLifetime is what the worker asks for. A token is reused for most of it.
	tokenLifetime = time.Hour
	// replaceEvery is how often a refused token can leave the cache, so that a kagent that
	// refuses every token doesn't cost a mint per call (TestARefusedInvokerTokenIsReplaced).
	replaceEvery = time.Minute
	mintTimeout  = 30 * time.Second
)

// Token returns namespace's invoker token. A refused one leaves the cache, because a
// ServiceAccount that was deleted and made again needs a new token. Callers for one namespace
// share a mint, and a mint blocks no other namespace, as
// TestInvokerTokensShareAMintPerNamespace and TestInvokerTokensSlowMintBlocksOnlyItsNamespace
// show. A caller whose context ends doesn't end the mint for the others
// (TestACancelledCallerLeavesTheMintToTheOthers).
func (t *InvokerTokens) Token(ctx context.Context, namespace, refused string) (string, error) {
	t.mu.Lock()
	cached, ok := t.tokens[namespace]
	if ok && cached.value == refused && time.Since(t.replaced[namespace]) >= replaceEvery {
		delete(t.tokens, namespace)
		if t.replaced == nil {
			t.replaced = map[string]time.Time{}
		}
		t.replaced[namespace] = time.Now()
		ok = false
	}
	t.mu.Unlock()
	if ok && time.Now().Before(cached.refreshAt) {
		return cached.value, nil
	}
	minted := t.minting.DoChan(namespace, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mintTimeout)
		defer cancel()
		return t.mint(ctx, namespace)
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-minted:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	}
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
