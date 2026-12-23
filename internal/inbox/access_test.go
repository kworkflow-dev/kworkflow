package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	workflowpb "go.temporal.io/api/workflow/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// readableBy is a namespaceAccess that maps users to the namespaces they may read.
type readableBy map[string][]string

func (r readableBy) readable(_ context.Context, id Identity) (map[string]bool, error) {
	out := map[string]bool{}
	for _, ns := range r[id.User] {
		out[ns] = true
	}
	return out, nil
}

// With access checks on, each person sees only the runs of namespaces they may read.
func TestListRunsShowsOnlyReadableNamespaces(t *testing.T) {
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{
		execution("run/team-a/t/1"), execution("run/team-b/t/2"), execution("run/team-a/t/3"),
	}}
	mux := http.NewServeMux()
	(&Inbox{
		Temporal: f,
		Tokens:   Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}, "eve-token": {User: "eve"}},
		Access:   readableBy{"alice": {"team-a"}, "bob": {"team-a", "team-b"}},
		Logger:   slog.New(slog.DiscardHandler),
	}).Routes(mux)
	runs := func(token string) []string {
		w := call(mux, http.MethodGet, "/v1/runs", token, "")
		require.Equal(t, http.StatusOK, w.Code)
		var got struct{ Runs []struct{ ID string } }
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		ids := []string{}
		for _, r := range got.Runs {
			ids = append(ids, r.ID)
		}
		return ids
	}
	require.ElementsMatch(t, []string{"run/team-a/t/1", "run/team-a/t/3"}, runs("alice-token"))
	require.Contains(t, f.queries[0], " AND (WorkflowId STARTS_WITH 'run/team-a/')")
	require.ElementsMatch(t, []string{"run/team-a/t/1", "run/team-b/t/2", "run/team-a/t/3"}, runs("bob-token"))
	require.Contains(t, f.queries[2], " AND (WorkflowId STARTS_WITH 'run/team-a/' OR WorkflowId STARTS_WITH 'run/team-b/')")
	require.Empty(t, runs("eve-token"))
	require.Len(t, f.queries, 4, "a user who may read no namespace costs no list call")
}

// A bridge lists the runs of the namespaces the person it names may read.
func TestListRunsAsAnImpersonatedPerson(t *testing.T) {
	f := &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{execution("run/team-a/t/1"), execution("run/team-b/t/2")}}
	mux := http.NewServeMux()
	(&Inbox{
		Temporal:      f,
		Tokens:        Tokens{"bridge-token": {User: "system:serviceaccount:kw:slack-bridge"}},
		Access:        readableBy{"alice": {"team-a"}},
		Impersonation: impersonates{"system:serviceaccount:kw:slack-bridge": {"user:alice"}},
		Logger:        slog.New(slog.DiscardHandler),
	}).Routes(mux)
	list := func(as string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/v1/runs", nil)
		r.Header.Set("Authorization", "Bearer bridge-token")
		r.Header.Set("Impersonate-User", as)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	w := list("alice")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got struct{ Runs []struct{ ID string } }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Len(t, got.Runs, 1)
	require.Equal(t, "run/team-a/t/1", got.Runs[0].ID)
	require.Equal(t, http.StatusForbidden, list("bob").Code, "a person the bridge may not impersonate")
}

// A user who may read many namespaces still sees their runs when other namespaces' runs
// would fill a page, and each query names at most maxPrefixes namespaces.
func TestListRunsPastPrefixLimit(t *testing.T) {
	for _, n := range []int{maxPrefixes, maxPrefixes + 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			var execs []*workflowpb.WorkflowExecutionInfo
			for i := range 60 {
				execs = append(execs, execution(fmt.Sprintf("run/other/t/%d", i)))
			}
			var namespaces []string
			for i := range n {
				namespaces = append(namespaces, fmt.Sprintf("team-%d", i))
			}
			mine := fmt.Sprintf("run/team-%d/t/1", n-1)
			f := &fakeTemporal{executions: append(execs, execution(mine))}
			mux := http.NewServeMux()
			(&Inbox{Temporal: f, Tokens: Tokens{"alice-token": {User: "alice"}}, Access: readableBy{"alice": namespaces}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
			w := call(mux, http.MethodGet, "/v1/runs", "alice-token", "")
			require.Equal(t, http.StatusOK, w.Code)
			require.JSONEq(t, `{"runs":[{"id":"`+mine+`","status":"Running","start":"2026-01-02 03:04:05Z"}],"truncated":false}`, w.Body.String())
			require.Len(t, f.queries, 2*((n+maxPrefixes-1)/maxPrefixes))
			for _, q := range f.queries {
				require.LessOrEqual(t, strings.Count(q, "STARTS_WITH"), maxPrefixes)
			}
		})
	}
}

type accessDown struct{}

func (accessDown) readable(context.Context, Identity) (map[string]bool, error) {
	return nil, errors.New("connection refused")
}

// When the authorizer can't be asked, no run is shown rather than every run.
func TestListRunsFailsClosedWhenAccessIsUnknown(t *testing.T) {
	mux := http.NewServeMux()
	(&Inbox{
		Temporal: &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{execution("run/team-a/t/1")}},
		Tokens:   Tokens{"alice-token": {User: "alice"}},
		Access:   accessDown{},
		Logger:   slog.New(slog.DiscardHandler),
	}).Routes(mux)
	for _, path := range []string{"/v1/runs", "/v1/runs/team-a/t/1"} {
		w := call(mux, http.MethodGet, path, "alice-token", "")
		require.Equal(t, http.StatusServiceUnavailable, w.Code, path)
		require.NotEmpty(t, w.Header().Get("Retry-After"), "a 503 says when to retry")
		require.NotContains(t, w.Body.String(), "team-a")
	}
}

// An answer is reused only for the same user with the same groups, so a person who loses
// a group doesn't keep the group's view.
func TestAccessCachesEachIdentitysOwnAnswer(t *testing.T) {
	reviews := 0
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			review := obj.(*authorizationv1.SubjectAccessReview)
			reviews++
			review.Status.Allowed = slices.Contains(review.Spec.Groups, "team-a")
			return nil
		},
	}).Build()
	a := &Access{Kube: kube, Namespaces: []string{"team-a"}}
	ctx := context.Background()
	member := Identity{User: "alice", Groups: []string{"team-a"}}

	got, err := a.readable(ctx, member)
	require.NoError(t, err)
	require.True(t, got["team-a"])
	_, err = a.readable(ctx, member)
	require.NoError(t, err)
	require.Equal(t, 1, reviews, "the same identity within the TTL asks once")

	got, err = a.readable(ctx, Identity{User: "alice"})
	require.NoError(t, err)
	require.False(t, got["team-a"], "alice without the group got the group's answer")
}

// The cache holds only answers still in use, not one per identity ever seen.
func TestAccessDropsExpiredAnswers(t *testing.T) {
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, ctrlclient.WithWatch, ctrlclient.Object, ...ctrlclient.CreateOption) error {
			return nil
		},
	}).Build()
	a := &Access{Kube: kube, Namespaces: []string{"team-a"}}
	for _, user := range []string{"alice", "bob"} {
		_, err := a.readable(context.Background(), Identity{User: user})
		require.NoError(t, err)
	}
	for key, c := range a.cached {
		c.until = time.Now().Add(-time.Second)
		a.cached[key] = c
	}
	_, err := a.readable(context.Background(), Identity{User: "carol"})
	require.NoError(t, err)
	require.Len(t, a.cached, 1, "expired answers are still cached")
}

// The API server's own RBAC decides, for a user or for one of their groups.
func TestAccessAsksTheAuthorizer(t *testing.T) {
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
	for _, ns := range []string{"team-a", "team-b"} {
		require.NoError(t, kube.Create(ctx, &corev1.Namespace{Name: ns}))
		require.NoError(t, kube.Create(ctx, &rbacv1.Role{
			Namespace: ns, Name: "workflow-reader",
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflows"}, Verbs: []string{"get", "list"}}},
		}))
	}
	bind := func(ns string, subject rbacv1.Subject) {
		require.NoError(t, kube.Create(ctx, &rbacv1.RoleBinding{
			Namespace: ns, GenerateName: "readers-",
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "workflow-reader"},
			Subjects: []rbacv1.Subject{subject},
		}))
	}
	bind("team-a", rbacv1.Subject{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: "alice@example.com"})
	bind("team-b", rbacv1.Subject{Kind: "Group", APIGroup: "rbac.authorization.k8s.io", Name: "oidc:team-b"})

	// The authorizer reads bindings from an informer cache that lags their create. Access
	// caches its answers, so each try asks through a new one.
	readable := func(c *assert.CollectT, id Identity) map[string]bool {
		got, err := (&Access{Kube: kube, Namespaces: []string{"team-a", "team-b"}}).readable(ctx, id)
		assert.NoError(c, err)
		return got
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, map[string]bool{"team-a": true, "team-b": false}, readable(c, Identity{User: "alice@example.com"}))
		assert.Equal(c, map[string]bool{"team-a": false, "team-b": true}, readable(c, Identity{User: "bob@example.com", Groups: []string{"oidc:team-b"}}))
	}, 10*time.Second, 100*time.Millisecond)
}

// A bridge may impersonate only the users and groups its ClusterRole names in
// resourceNames, as docs/auth.md tells an operator to grant it.
func TestImpersonatorsAskTheAuthorizerByName(t *testing.T) {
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
	require.NoError(t, kube.Create(ctx, &rbacv1.ClusterRole{
		Name: "slack-bridge-impersonator",
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"people"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"alice@example.com"}},
			{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"peoplegroups"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"oidc:eng"}},
			{APIGroups: []string{""}, Resources: []string{"users", "groups"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"bob@example.com", "oidc:ops"}},
			{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"*"}, Verbs: []string{"*"}},
		},
	}))
	bridge := "kworkflow:slack-bridge"
	require.NoError(t, kube.Create(ctx, &rbacv1.ClusterRoleBinding{
		Name:     "slack-bridge-impersonator",
		RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "slack-bridge-impersonator"},
		Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: bridge}},
	}))
	// Impersonators keeps a refusal from before the authorizer sees the binding, so each check
	// asks through a new one.
	may := func(c *assert.CollectT, caller, user string, groups ...string) bool {
		ok, err := (&Impersonators{Kube: kube}).mayImpersonate(ctx, Identity{User: caller}, user, groups)
		assert.NoError(c, err)
		return ok
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.True(c, may(c, bridge, "alice@example.com"))
		assert.True(c, may(c, bridge, "alice@example.com", "oidc:eng"))
		assert.False(c, may(c, bridge, "bob@example.com"), "a grant on core users")
		assert.False(c, may(c, bridge, "alice@example.com", "oidc:ops"), "a grant on core groups")
		assert.False(c, may(c, bridge, "carol@example.com"), "a rule on all of kworkflow.dev")
		assert.False(c, may(c, bridge, "alice@example.com", "oidc:payments"), "a rule on all of kworkflow.dev")
		assert.False(c, may(c, bridge, "alice@example.com", "oidc:eng", "system:masters"))
		assert.False(c, may(c, "system:serviceaccount:kw:other", "alice@example.com"))
	}, 10*time.Second, 100*time.Millisecond)
}

// TestServiceAccountTokensActOnlyForAPerson signs a bridge in with a ServiceAccount token,
// which the inbox checks with a TokenReview for its own audience.
func TestServiceAccountTokensActOnlyForAPerson(t *testing.T) {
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
	require.NoError(t, kube.Create(ctx, &corev1.Namespace{Name: "kw"}))
	bridgeSA := &corev1.ServiceAccount{Namespace: "kw", Name: "slack-bridge"}
	require.NoError(t, kube.Create(ctx, bridgeSA))
	require.NoError(t, kube.Create(ctx, &rbacv1.ClusterRole{
		Name: "slack-bridge-impersonator",
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"people"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"alice@example.com"}},
			// A workflow author's or a GitOps controller's rule.
			{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"*"}, Verbs: []string{"*"}},
		},
	}))
	require.NoError(t, kube.Create(ctx, &rbacv1.ClusterRoleBinding{
		Name:     "slack-bridge-impersonator",
		RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "slack-bridge-impersonator"},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: "kw", Name: "slack-bridge"}},
	}))
	// token mints a token for audiences, or for the API server's own audience without any.
	token := func(audiences ...string) string {
		seconds := int64(600)
		req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: audiences, ExpirationSeconds: &seconds}}
		require.NoError(t, kube.SubResource("token").Create(ctx, bridgeSA, req))
		return req.Status.Token
	}
	keys, err := gateway.NewServiceAccountKeys(cfg, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	go keys.Run(t.Context())
	// inbox is a fresh inbox, so no answer is kept from an earlier review.
	inbox := func(review bool) http.Handler {
		b := &Inbox{Temporal: &fakeTemporal{}, Tokens: Tokens{}, Impersonation: &Impersonators{Kube: kube}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}
		if review {
			b.TokenReview = &gateway.Callers{Kube: kube, Audience: "kworkflow-inbox", Keys: keys}
		}
		mux := http.NewServeMux()
		b.Routes(mux)
		return mux
	}
	get := func(h http.Handler, path, token, as string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		if as != "" {
			r.Header.Set("Impersonate-User", as)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	valid := token("kworkflow-inbox")
	sig, flipped := len(valid)-10, "A"
	if valid[len(valid)-10] == 'A' {
		flipped = "B"
	}
	tampered := valid[:sig] + flipped + valid[sig+1:]

	// The authorizer reads bindings from an informer cache that lags their create.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := get(inbox(true), "/v1/tasks", valid, "alice@example.com")
		var list struct{ User Identity }
		if assert.Equal(c, http.StatusOK, w.Code, w.Body.String()) && assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &list)) {
			assert.Equal(c, "alice@example.com", list.User.User)
		}
	}, 10*time.Second, 100*time.Millisecond)
	for _, tt := range []struct {
		name            string
		review          bool
		path, token, as string
		want            int
	}{
		{"the ServiceAccount as itself", true, "/v1/tasks", valid, "", http.StatusForbidden},
		{"a person only the kworkflow.dev rule covers", true, "/v1/tasks", valid, "bob@example.com", http.StatusForbidden},
		{"the runs list as the ServiceAccount itself", true, "/v1/runs", valid, "", http.StatusForbidden},
		{"a token for another audience", true, "/v1/tasks", token("kworkflow"), "alice@example.com", http.StatusUnauthorized},
		{"a token that isn't one", true, "/v1/tasks", "garbage", "alice@example.com", http.StatusUnauthorized},
		{"a token whose signature doesn't verify", true, "/v1/tasks", tampered, "alice@example.com", http.StatusUnauthorized},
		{"with TokenReview off", false, "/v1/tasks", valid, "alice@example.com", http.StatusUnauthorized},
	} {
		w := get(inbox(tt.review), tt.path, tt.token, tt.as)
		require.Equal(t, tt.want, w.Code, "%s: %s", tt.name, w.Body.String())
	}
	// Authorize guards /codec/ and ignores the headers too.
	r := httptest.NewRequest(http.MethodPost, "/codec/decode", nil)
	r.Header.Set("Authorization", "Bearer "+valid)
	r.Header.Set("Impersonate-User", "alice@example.com")
	codec := &Inbox{Tokens: Tokens{}, TokenReview: &gateway.Callers{Kube: kube, Audience: "kworkflow-inbox", Keys: keys}, Logger: slog.New(slog.DiscardHandler)}
	_, err = codec.Authorize(r, ir.Policy{Users: []string{"alice@example.com"}})
	se, ok := errors.AsType[*httpx.StatusError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, http.StatusForbidden, se.Status)

	// The same grant lets the ServiceAccount impersonate no one at the API server.
	whoAmI := func(as string) (string, error) {
		sa := rest.AnonymousClientConfig(cfg)
		sa.BearerToken = token()
		sa.Impersonate = rest.ImpersonationConfig{UserName: as}
		review, err := kubernetes.NewForConfigOrDie(sa).AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
		if err != nil {
			return "", err
		}
		return review.Status.UserInfo.Username, nil
	}
	user, err := whoAmI("")
	require.NoError(t, err)
	require.Equal(t, "system:serviceaccount:kw:slack-bridge", user)
	_, err = whoAmI("alice@example.com")
	require.True(t, apierrors.IsForbidden(err), "impersonating alice at the API server: %v", err)
}
