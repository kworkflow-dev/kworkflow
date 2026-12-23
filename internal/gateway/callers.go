package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/utils/clock"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// Callers lets Kubernetes identities send to a source that takes a bearer token: a direct
// source, or a webhook source with the alertmanager profile. A bearer token that is not
// one of the source's shared secrets is checked with a TokenReview for Audience, and its
// identity must be allowed to create eventsources/events on the source by name, so who may
// send to a source is ordinary RBAC in the source's namespace. Callers keeps each answer
// for answerTTL, so a revoked token or a removed binding still works until it ends
// (TestAKeptAnswerExpires). Tokens without a kept answer share one budget of reviews
// (TestNewTokensShareOneReviewBudget). When Keys is set, Callers refuses a token the cluster's
// ServiceAccount issuer didn't sign for Audience before it spends the budget, with no API
// call (TestBadTokensCostNoReviews). Review checks a token the same way without a source, for
// the inbox.
type Callers struct {
	Kube     ctrlclient.Client
	Audience string
	Keys     *ServiceAccountKeys

	once    sync.Once
	clock   cache.Clock
	answers *cache.LRUExpireCache
	reviews *rate.Limiter
	// inflight merges concurrent reviews of one token for one source into one review that
	// spends one budget token (TestConcurrentRequestsWithOneTokenShareAReview).
	inflight singleflight.Group
}

// A review costs one or two API calls.
const (
	answerTTL     = 10 * time.Second
	maxAnswers    = 4096
	reviewsPerSec = 50
	reviewBurst   = 100
)

var tokenChecks, _ = meter.Int64Counter("kw_kubernetes_tokens_total", metric.WithDescription("Kubernetes bearer tokens checked, by audience and outcome."))

var errReviewsSpent = httpx.Error(http.StatusServiceUnavailable, "too many new tokens")

type answer struct {
	user authenticationv1.UserInfo
	err  error
}

// callerCheck says whether a token may send to a source, and as whom.
type callerCheck interface {
	authorize(ctx context.Context, token string, src *v1alpha1.EventSource) (string, error)
}

func (c *Callers) authorize(ctx context.Context, token string, src *v1alpha1.EventSource) (string, error) {
	user, err := c.cached(ctx, token, src.Namespace+"/"+src.Name, func(ctx context.Context) (authenticationv1.UserInfo, error) {
		return c.review(ctx, token, src)
	})
	return user.Username, err
}

// Review returns who token authenticates as, for Audience, or errBadToken.
func (c *Callers) Review(ctx context.Context, token string) (authenticationv1.UserInfo, error) {
	return c.cached(ctx, token, "", func(ctx context.Context) (authenticationv1.UserInfo, error) {
		return c.authenticate(ctx, token)
	})
}

// cached answers check for token and scope from a kept answer, or runs it once for every
// caller waiting on it.
func (c *Callers) cached(ctx context.Context, token, scope string, check func(context.Context) (authenticationv1.UserInfo, error)) (authenticationv1.UserInfo, error) {
	if token == "" {
		return authenticationv1.UserInfo{}, errBadToken
	}
	c.once.Do(func() {
		if c.clock == nil {
			c.clock = clock.RealClock{}
		}
		c.answers = cache.NewLRUExpireCacheWithClock(maxAnswers, c.clock)
		c.reviews = rate.NewLimiter(reviewsPerSec, reviewBurst)
	})
	hash := sha256.Sum256([]byte(token))
	key := string(hash[:]) + scope
	count := func(outcome string) {
		tokenChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("audience", c.Audience), attribute.String("outcome", outcome)))
	}
	if v, ok := c.answers.Get(key); ok {
		count("kept")
		a := v.(answer)
		return a.user, a.err
	}
	if c.Keys != nil {
		if err := c.Keys.verify(ctx, token, c.Audience); err != nil {
			outcome := "invalid"
			switch err {
			case errNoKeys:
				outcome = "noKeys"
			case errUnknownKey:
				outcome = "unknownKey"
			}
			count(outcome)
			return authenticationv1.UserInfo{}, err
		}
	}
	v, _, _ := c.inflight.Do(key, func() (any, error) {
		if v, ok := c.answers.Get(key); ok {
			count("kept")
			return v, nil
		}
		if !c.reviews.Allow() {
			count("throttled")
			return answer{err: errReviewsSpent}, nil
		}
		count("reviewed")
		start := c.clock.Now()
		// The review outlives a caller that hangs up, because other callers wait on it.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), acceptTimeout)
		defer cancel()
		user, err := check(ctx)
		// Refusals are kept too, so a repeated bad token costs no API calls
		// (TestRefusedSendersDontSpendAPICalls). A failed review isn't (TestAFailedReviewIsNotKept).
		// The answer's TTL counts from the start of the review (TestAKeptAllowCountsFromTheReview).
		ttl := answerTTL - c.clock.Now().Sub(start)
		if _, refused := errors.AsType[*httpx.StatusError](err); (err == nil || refused) && ttl > 0 {
			c.answers.Add(key, answer{user, err}, ttl)
		}
		return answer{user, err}, nil
	})
	a := v.(answer)
	return a.user, a.err
}

// authenticate asks the API server who token belongs to.
func (c *Callers) authenticate(ctx context.Context, token string) (authenticationv1.UserInfo, error) {
	review := &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{c.Audience}}}
	if err := c.Kube.Create(ctx, review); err != nil {
		return authenticationv1.UserInfo{}, err
	}
	// An authenticator that ignores audiences answers with none, or with the API server's
	// own, so a token counts only when the review names ours.
	if !review.Status.Authenticated || !slices.Contains(review.Status.Audiences, c.Audience) {
		return authenticationv1.UserInfo{}, errBadToken
	}
	return review.Status.User, nil
}

func (c *Callers) review(ctx context.Context, token string, src *v1alpha1.EventSource) (authenticationv1.UserInfo, error) {
	user, err := c.authenticate(ctx, token)
	if err != nil {
		return user, err
	}
	extra := map[string]authorizationv1.ExtraValue{}
	for k, v := range user.Extra {
		extra[k] = authorizationv1.ExtraValue(v)
	}
	access := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		User: user.Username, Groups: user.Groups, UID: user.UID, Extra: extra,
		ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: src.Namespace, Verb: "create", Group: "kworkflow.dev",
			Resource: "eventsources", Subresource: "events", Name: src.Name,
		},
	}}
	if err := c.Kube.Create(ctx, access); err != nil {
		return authenticationv1.UserInfo{}, err
	}
	if !access.Status.Allowed {
		return authenticationv1.UserInfo{}, httpx.Error(http.StatusForbidden, "not allowed to send to this source")
	}
	return user, nil
}
