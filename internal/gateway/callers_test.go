package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/cache"
	clocktesting "k8s.io/utils/clock/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/httpx"
)

// callersAllow is a callerCheck: a token is allowed as the identity it names.
type callersAllow map[string]string

func (c callersAllow) authorize(_ context.Context, token string, _ *v1alpha1.EventSource) (string, error) {
	if user, ok := c[token]; ok {
		return user, nil
	}
	return "", httpx.Error(http.StatusForbidden, "not allowed to send to this source")
}

const ce = `{"specversion":"1.0","id":"e1","source":"ci","type":"build.done","initiator":"claimed-by-body"}`

// A source without a shared secret takes Kubernetes identities, and the identity is the
// initiator whatever the body says. A shared secret still works and is checked first.
func TestDirectSourceTakesKubernetesIdentities(t *testing.T) {
	open := &v1alpha1.EventSource{Namespace: ns, Name: "open", Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}}}
	starter := &fakeStarter{}
	mux := http.NewServeMux()
	(&Gateway{
		Kube:     newKube(t, open, trigger("on-build", "open", "review"), trigger("on-api", "api", "review")),
		Temporal: starter,
		Callers:  callersAllow{"sa-token": "system:serviceaccount:team-a:ci"},
		Maps:     func(s string) bool { return s == "kubernetes" },
		Logger:   slog.New(slog.DiscardHandler),
	}).Routes(mux)
	post := func(source, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/"+source, strings.NewReader(ce))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}

	require.Equal(t, http.StatusAccepted, post("open", "sa-token").Code)
	run := starter.starts[0].input.Target(0).Run
	require.Equal(t, "system:serviceaccount:team-a:ci", run.Initiator)
	require.Equal(t, "kubernetes", run.InitiatorSystem)
	require.False(t, run.InitiatorUnmapped)
	require.Equal(t, http.StatusForbidden, post("open", "someone-else").Code)

	require.Equal(t, http.StatusAccepted, post("api", "new-key").Code, "the shared secret still works")
	require.Equal(t, "claimed-by-body", starter.starts[1].input.Target(0).Run.Initiator)
	require.Equal(t, http.StatusAccepted, post("api", "sa-token").Code, "an identity may send where a secret is also set")

	without := http.NewServeMux()
	(&Gateway{Kube: newKube(t, open), Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler)}).Routes(without)
	r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/open", strings.NewReader(ce))
	r.Header.Set("Authorization", "Bearer sa-token")
	w := httptest.NewRecorder()
	without.ServeHTTP(w, r)
	require.Equal(t, http.StatusUnauthorized, w.Code, "with no caller check, only shared secrets work")
}

// The API server decides: a token for the right audience, from an identity bound to create
// events on this source by name.
func TestCallersAskTheAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	ctx := context.Background()
	require.NoError(t, kube.Create(ctx, &corev1.Namespace{Name: ns}))
	for _, sa := range []string{"ci", "stranger"} {
		require.NoError(t, kube.Create(ctx, &corev1.ServiceAccount{Namespace: ns, Name: sa}))
	}
	require.NoError(t, kube.Create(ctx, &rbacv1.Role{
		Namespace: ns, Name: "send-builds",
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"eventsources/events"}, ResourceNames: []string{"builds"}, Verbs: []string{"create"}}},
	}))
	require.NoError(t, kube.Create(ctx, &rbacv1.RoleBinding{
		Namespace: ns, Name: "ci-sends-builds",
		RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "send-builds"},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "ci", Namespace: ns}},
	}))
	token := func(sa, audience string) string {
		seconds := int64(600)
		req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{audience}, ExpirationSeconds: &seconds}}
		require.NoError(t, kube.SubResource("token").Create(ctx, &corev1.ServiceAccount{Namespace: ns, Name: sa}, req))
		return req.Status.Token
	}
	source := func(name string) *v1alpha1.EventSource { return &v1alpha1.EventSource{Namespace: ns, Name: name} }
	c := &Callers{Kube: kube, Audience: "kagent-workflows"}

	user, err := c.authorize(ctx, token("ci", "kagent-workflows"), source("builds"))
	require.NoError(t, err)
	require.Equal(t, "system:serviceaccount:"+ns+":ci", user)
	// The API server refuses to review an empty token, and that must not read as an outage.
	_, err = c.authorize(ctx, "", source("builds"))
	require.ErrorIs(t, err, errBadToken, "no token")
	for name, check := range map[string]func() error{
		"another source": func() error {
			_, err := c.authorize(ctx, token("ci", "kagent-workflows"), source("deploys"))
			return err
		},
		"another identity": func() error {
			_, err := c.authorize(ctx, token("stranger", "kagent-workflows"), source("builds"))
			return err
		},
		"another audience": func() error {
			_, err := c.authorize(ctx, token("ci", "kagent-invocation"), source("builds"))
			return err
		},
		"not a token": func() error { _, err := c.authorize(ctx, "garbage", source("builds")); return err },
	} {
		require.Error(t, check(), name)
	}
}

// An authenticator that ignores audiences, such as some webhooks, may authenticate a token
// meant for another audience. Its review names no audience of ours, so the token is refused.
func TestCallersRefuseAReviewWithoutOurAudience(t *testing.T) {
	for name, audiences := range map[string][]string{"none": nil, "the API server's": {"https://kubernetes.default.svc"}} {
		kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
				if review, ok := obj.(*authenticationv1.TokenReview); ok {
					review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: audiences, User: authenticationv1.UserInfo{Username: "admin"}}
					return nil
				}
				t.Fatalf("%s: asked about access after the token failed", name)
				return nil
			},
		}).Build()
		c := &Callers{Kube: kube, Audience: "kagent-workflows"}
		_, err := c.authorize(context.Background(), "api-server-token", &v1alpha1.EventSource{Namespace: ns, Name: "builds"})
		require.ErrorIs(t, err, errBadToken, name)
	}
}

// A kept answer is for one token on one source, so a token allowed on one source isn't let
// into another, in its namespace or in another.
func TestAKeptAnswerIsForOneSource(t *testing.T) {
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "ci"}}
			case *authorizationv1.SubjectAccessReview:
				attrs := review.Spec.ResourceAttributes
				review.Status.Allowed = attrs.Namespace == ns && attrs.Name == "builds"
			}
			return nil
		},
	}).Build()
	c := &Callers{Kube: kube, Audience: "kagent-workflows"}
	for _, src := range []string{ns + "/builds", ns + "/deploys", "team-b/builds", ns + "/builds", ns + "/deploys", "team-b/builds"} {
		namespace, name, _ := strings.Cut(src, "/")
		_, err := c.authorize(t.Context(), "ci-token", &v1alpha1.EventSource{Namespace: namespace, Name: name})
		if src == ns+"/builds" {
			require.NoError(t, err)
		} else {
			require.Error(t, err, src)
		}
	}
}

// An API server that fails to answer, or that API Priority and Fairness throttles, refuses
// no sender after it recovers.
func TestAFailedReviewIsNotKept(t *testing.T) {
	for name, failure := range map[string]error{
		"down":      errors.New("the API server is down"),
		"throttled": apierrors.NewTooManyRequests("the API server is busy", 1),
	} {
		t.Run(name, func(t *testing.T) { testAFailedReviewIsNotKept(t, failure) })
	}
}

func testAFailedReviewIsNotKept(t *testing.T, failure error) {
	down := true
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			if down {
				return failure
			}
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "ci"}}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = true
			}
			return nil
		},
	}).Build()
	c := &Callers{Kube: kube, Audience: "kagent-workflows"}
	src := &v1alpha1.EventSource{Namespace: ns, Name: "builds"}
	_, err := c.authorize(t.Context(), "ci-token", src)
	require.ErrorIs(t, err, failure)
	down = false
	user, err := c.authorize(t.Context(), "ci-token", src)
	require.NoError(t, err)
	require.Equal(t, "ci", user)
}

// A sender the gateway refuses costs API calls only the first time: the source comes from
// the informer, and the Secret's keys and the token's answer are kept for a while.
func TestRefusedSendersDontSpendAPICalls(t *testing.T) {
	var calls atomic.Int32
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(baseObjects()...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			calls.Add(1)
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			calls.Add(1)
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				if review.Spec.Token == "a-stranger" {
					review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "stranger"}}
				}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = false
			}
			return nil
		},
	}).Build()
	mux := http.NewServeMux()
	(&Gateway{
		Kube: kube, Cache: newKube(t), Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler),
		Callers: &Callers{Kube: kube, Audience: "kagent-workflows"},
	}).Routes(mux)
	for token, status := range map[string]int{"garbage": http.StatusUnauthorized, "a-stranger": http.StatusForbidden} {
		post := func() int {
			r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/api", strings.NewReader(ce))
			r.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			return w.Code
		}
		require.Equal(t, status, post(), token)
		first := calls.Load()
		for range 99 {
			require.Equal(t, status, post(), token)
		}
		require.Equal(t, first, calls.Load(), "%s: API calls after the first request", token)
	}
}

// A sender with a new token on each request spends one shared budget of reviews, then gets
// 503. A sender whose answer is kept still gets through.
func TestNewTokensShareOneReviewBudget(t *testing.T) {
	var creates atomic.Int32
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			creates.Add(1)
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				if review.Spec.Token == "ci-token" {
					review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "ci"}}
				}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = true
			}
			return nil
		},
	}).Build()
	mux := http.NewServeMux()
	callers := &Callers{Kube: kube, Audience: "kagent-workflows"}
	(&Gateway{
		Kube: newKube(t), Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler),
		Callers: callers,
	}).Routes(mux)
	post := func(token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/api", strings.NewReader(ce))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}

	require.Equal(t, http.StatusOK, post("ci-token").Code)
	start, before := time.Now(), creates.Load()
	for i := range 3 * reviewBurst {
		post(fmt.Sprintf("random-%d", i))
	}
	spent := creates.Load() - before
	require.LessOrEqual(t, float64(spent), reviewBurst+reviewsPerSec*time.Since(start).Seconds(), "reviews for %d new tokens", 3*reviewBurst)
	// A slow runner refills the budget during the flood, so its last token can still be
	// reviewed. Stop the refill and spend what is left, which is at most reviewBurst.
	callers.reviews.SetLimit(0)
	var last *httptest.ResponseRecorder
	for i := range reviewBurst + 1 {
		last = post(fmt.Sprintf("drain-%d", i))
	}
	require.Equal(t, http.StatusServiceUnavailable, last.Code)
	require.NotEmpty(t, last.Header().Get("Retry-After"))
	callers.reviews.SetLimit(reviewsPerSec)
	require.Eventually(t, func() bool {
		return post(fmt.Sprintf("drain-%d", reviewBurst)).Code == http.StatusUnauthorized
	}, time.Second, 10*time.Millisecond, "a token that got 503 is reviewed when it is sent again")

	before = creates.Load()
	require.Equal(t, http.StatusOK, post("ci-token").Code, "a kept answer gets through the flood")
	require.Equal(t, before, creates.Load())
}

// A kept answer lasts answerTTL: a sender refused a moment ago is let in once a RoleBinding
// allows it and the answer expires, and an allowed sender is refused once its RoleBinding
// is removed and the answer expires.
func TestAKeptAnswerExpires(t *testing.T) {
	allowed := false
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "ci"}}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = allowed
			}
			return nil
		},
	}).Build()
	clock := clocktesting.NewFakeClock(time.Now())
	c := &Callers{Kube: kube, Audience: "kagent-workflows", clock: clock}
	src := &v1alpha1.EventSource{Namespace: ns, Name: "builds"}
	_, err := c.authorize(t.Context(), "ci-token", src)
	require.Error(t, err)
	allowed = true
	clock.Step(answerTTL - time.Second)
	_, err = c.authorize(t.Context(), "ci-token", src)
	require.Error(t, err, "the refusal is kept")
	clock.Step(2 * time.Second)
	user, err := c.authorize(t.Context(), "ci-token", src)
	require.NoError(t, err, "the refusal has expired")
	require.Equal(t, "ci", user)

	allowed = false
	clock.Step(answerTTL - time.Second)
	_, err = c.authorize(t.Context(), "ci-token", src)
	require.NoError(t, err, "the allow is kept")
	clock.Step(2 * time.Second)
	_, err = c.authorize(t.Context(), "ci-token", src)
	require.Error(t, err, "the allow has expired")
}

// Kept Secret keys last keyTTL: a rotated key works once they expire.
func TestKeptSecretKeysExpire(t *testing.T) {
	kube := newKube(t)
	clock := clocktesting.NewFakeClock(time.Now())
	mux := http.NewServeMux()
	(&Gateway{
		Kube: kube, Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler),
		keys: cache.NewLRUExpireCacheWithClock(maxKeys, clock),
	}).Routes(mux)
	post := func(token string) int {
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/api", strings.NewReader(ce))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
	require.Equal(t, http.StatusOK, post("new-key"))
	secret := &corev1.Secret{}
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "hook"}, secret))
	secret.Data["current"] = []byte("rotated")
	require.NoError(t, kube.Update(t.Context(), secret))
	clock.Step(keyTTL - time.Second)
	require.Equal(t, http.StatusUnauthorized, post("rotated"), "the old keys are kept")
	clock.Step(2 * time.Second)
	require.Equal(t, http.StatusOK, post("rotated"), "the kept keys have expired")
}

// A source whose Secret is missing or not shared with it costs one Secret read per keyTTL,
// however many requests it gets. An API server error is kept for errTTL.
func TestAnUnreadableSecretIsKept(t *testing.T) {
	var gets atomic.Int32
	var failing atomic.Bool
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(baseObjects()...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok {
				gets.Add(1)
				if failing.Load() {
					return apierrors.NewInternalError(errors.New("etcd is down"))
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
	clock := clocktesting.NewFakeClock(time.Now())
	mux := http.NewServeMux()
	(&Gateway{
		Kube: kube, Cache: newKube(t), Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler),
		keys: cache.NewLRUExpireCacheWithClock(maxKeys, clock),
	}).Routes(mux)
	posts := func(n int) {
		for range n {
			require.Equal(t, http.StatusServiceUnavailable, direct(mux, "new-key", ce).Code)
		}
	}
	secret := &corev1.Secret{}
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: "hook"}, secret))
	secret.Annotations = nil
	require.NoError(t, kube.Update(t.Context(), secret))
	gets.Store(0)
	posts(100)
	require.Equal(t, int32(1), gets.Load(), "Secret reads for an unshared Secret")

	clock.Step(keyTTL + time.Second)
	require.NoError(t, kube.Delete(t.Context(), secret))
	posts(100)
	require.Equal(t, int32(2), gets.Load(), "Secret reads for a missing Secret")

	clock.Step(keyTTL + time.Second)
	failing.Store(true)
	posts(100)
	require.Equal(t, int32(3), gets.Load(), "Secret reads while the API server fails")
	clock.Step(errTTL + time.Millisecond)
	posts(1)
	require.Equal(t, int32(4), gets.Load(), "Secret reads once the kept error expires")
}

// A kept allow lasts answerTTL from when its review started, so a slow review doesn't keep
// it longer.
func TestAKeptAllowCountsFromTheReview(t *testing.T) {
	clock := clocktesting.NewFakeClock(time.Now())
	var allowed atomic.Bool
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "ci"}}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = allowed.Load()
				clock.Step(7 * time.Second)
			}
			return nil
		},
	}).Build()
	c := &Callers{Kube: kube, Audience: "kagent-workflows", clock: clock}
	src := &v1alpha1.EventSource{Namespace: ns, Name: "builds"}
	start := clock.Now()
	allowed.Store(true)
	_, err := c.authorize(t.Context(), "ci-token", src)
	require.NoError(t, err)
	allowed.Store(false)
	clock.SetTime(start.Add(answerTTL - time.Second))
	_, err = c.authorize(t.Context(), "ci-token", src)
	require.NoError(t, err, "the allow is kept")
	clock.SetTime(start.Add(answerTTL + time.Second))
	_, err = c.authorize(t.Context(), "ci-token", src)
	require.Error(t, err, "the allow has expired")
}

// Concurrent requests with one token for one source wait on one review, which spends one
// unit of the budget.
func TestConcurrentRequestsWithOneTokenShareAReview(t *testing.T) {
	var reviews atomic.Int32
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			switch review := obj.(type) {
			case *authenticationv1.TokenReview:
				reviews.Add(1)
				time.Sleep(20 * time.Millisecond)
				review.Status = authenticationv1.TokenReviewStatus{Authenticated: true, Audiences: review.Spec.Audiences, User: authenticationv1.UserInfo{Username: "ci"}}
			case *authorizationv1.SubjectAccessReview:
				review.Status.Allowed = true
			}
			return nil
		},
	}).Build()
	c := &Callers{Kube: kube, Audience: "kagent-workflows"}
	src := &v1alpha1.EventSource{Namespace: ns, Name: "builds"}
	var wg sync.WaitGroup
	var failed atomic.Int32
	for range 5 * reviewBurst {
		wg.Go(func() {
			if _, err := c.authorize(t.Context(), "ci-token", src); err != nil {
				failed.Add(1)
			}
		})
	}
	wg.Wait()
	require.Equal(t, int32(1), reviews.Load(), "TokenReviews")
	require.Zero(t, failed.Load(), "refused requests")
}

// Concurrent requests to one source wait on one read of its Secret.
func TestConcurrentRequestsReadTheSecretOnce(t *testing.T) {
	var gets atomic.Int32
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(baseObjects()...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok {
				gets.Add(1)
				time.Sleep(20 * time.Millisecond)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
	mux := http.NewServeMux()
	(&Gateway{Kube: kube, Cache: newKube(t), Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() { direct(mux, "garbage", ce) })
	}
	wg.Wait()
	require.Equal(t, int32(1), gets.Load(), "Secret reads")
}

// A source's kept Secret keys don't serve another source that the Secret isn't shared with.
func TestKeptKeysAreForOneSource(t *testing.T) {
	kube := newKube(t,
		&corev1.Secret{Namespace: ns, Name: "db", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "shared"}, Data: map[string][]byte{"password": []byte("hunter2")}},
		&v1alpha1.EventSource{Namespace: ns, Name: "shared", Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: "db", Keys: []string{"password"}}}}},
		&v1alpha1.EventSource{Namespace: ns, Name: "probe", Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: "db", Keys: []string{"password"}}}}},
	)
	mux := http.NewServeMux()
	(&Gateway{Kube: kube, Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	post := func(source string) int {
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/"+source, strings.NewReader(ce))
		r.Header.Set("Authorization", "Bearer hunter2")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
	require.Equal(t, http.StatusOK, post("shared"))
	require.Equal(t, http.StatusServiceUnavailable, post("probe"))
}
