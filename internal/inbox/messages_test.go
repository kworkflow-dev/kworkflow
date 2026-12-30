package inbox

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// impersonates maps a caller to the users and groups they may impersonate, as user:<name>
// and group:<name>, and to the readers they may read as, as reader:<name>.
type impersonates map[string][]string

func (m impersonates) MayActForAccounts(_ context.Context, caller Identity, system string) (bool, error) {
	return slices.Contains(m[caller.User], "accounts:"+system), nil
}

func (m impersonates) mayImpersonate(_ context.Context, caller Identity, user string, groups []string) (bool, error) {
	for _, g := range groups {
		if !slices.Contains(m[caller.User], "group:"+g) {
			return false, nil
		}
	}
	return slices.Contains(m[caller.User], "user:"+user), nil
}

func (m impersonates) mayReadAs(_ context.Context, caller Identity, user string, groups []string) (bool, error) {
	return len(groups) == 0 && slices.Contains(m[caller.User], "reader:"+user), nil
}

// openingData is the data an agent step's opening carried.
func openingData(t *testing.T, opening map[string]any) map[string]any {
	t.Helper()
	text := opening["parts"].([]map[string]any)[0]["text"].(string)
	_, body, ok := strings.Cut(text, "```json\n")
	require.True(t, ok, "the opening has no data: %s", text)
	body, _, _ = strings.Cut(body, "\n```")
	var data map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &data))
	return data
}

// TestSendMessage sends messages to a run waiting on an approval, on the Temporal dev
// server, and reads what the agent step after it received.
func TestSendMessage(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "done"}}
	})
	t.Cleanup(fake.Close)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	const bridge = "kworkflow:slack-bridge"
	mux := http.NewServeMux()
	(&Inbox{
		Temporal: tc,
		Tokens: Tokens{
			"alice-token":   {User: "alice"},
			"dave-token":    {User: "dave", Accounts: map[string]string{engine.SystemKubernetes: "dave"}},
			"eve-token":     {User: "eve"},
			"carol-token":   {User: "carol"},
			"bridge-token":  {User: bridge},
			"bridge2-token": {User: "system:serviceaccount:kw:other"},
		},
		Access:        readableBy{"alice": {"team-a"}, "dave": {"team-a"}, "eve": {"team-a"}},
		Impersonation: impersonates{bridge: {"user:alice", "user:eve", "group:eng"}},
		SigningKey:    inboxkey.Key,
		Logger:        slog.New(slog.DiscardHandler),
	}).Routes(mux)

	first := approve("first")
	first.Next = []ir.Transition{{To: "work"}}
	work := ir.Stage{Name: "work", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
		Agent: &ir.AgentStep{Agent: "coder", Message: "Work."}, Next: []ir.Transition{{To: ir.End}}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Start: "first", Stages: []ir.Stage{first, work}}
	trigger := strings.ToLower(queue)
	id := engine.RunID("team-a", trigger, "1")
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName,
		engine.RunInput{Definition: def, Initiator: "dave", InitiatorSystem: engine.SystemKubernetes})
	require.NoError(t, err)
	path := "/v1/runs/team-a/" + trigger + "/1/messages"
	send := func(token, body string, impersonate ...string) (int, string) {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		for i, name := range impersonate {
			if i == 0 {
				r.Header.Set("Impersonate-User", name)
			} else {
				r.Header.Add("Impersonate-Group", name)
			}
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}

	var task string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := call(mux, http.MethodGet, "/v1/runs/team-a/"+trigger+"/1", "alice-token", "")
		var v RunDetail
		assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &v))
		if assert.Len(c, v.Tasks, 1) {
			task = v.Tasks[0].ID
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)

	for _, tt := range []struct {
		name, token, body string
		impersonate       []string
		want              int
	}{
		{"a policy's user", "alice-token", `{"id": "m1", "text": "use the helper in pkg/foo"}`, nil, http.StatusAccepted},
		{"the same ID again, which is delivered once", "alice-token", `{"id": "m1", "text": "a retry with other text"}`, nil, http.StatusAccepted},
		{"the starter", "dave-token", `{"text": "skip the docs"}`, nil, http.StatusAccepted},
		{"the same text again without an ID, which is a second message", "dave-token", `{"text": "skip the docs"}`, nil, http.StatusAccepted},
		{"a bridge for a policy's user", "bridge-token", `{"id": "s1", "text": "from slack"}`, []string{"alice", "eng"}, http.StatusAccepted},
		{"a reader not in the list", "eve-token", `{"text": "hi"}`, nil, http.StatusForbidden},
		{"a caller who can't read the namespace", "carol-token", `{"text": "hi"}`, nil, http.StatusNotFound},
		{"text over 4 KiB", "alice-token", fmt.Sprintf(`{"text": %q}`, strings.Repeat("x", engine.MaxMessageSize)), nil, http.StatusRequestEntityTooLarge},
		{"control characters over 4 KiB as JSON", "alice-token", `{"text": "` + strings.Repeat(`\u0001`, engine.MaxMessageSize/6) + `"}`, nil, http.StatusRequestEntityTooLarge},
		{"a bridge for a reader not in the list", "bridge-token", `{"text": "hi"}`, []string{"eve"}, http.StatusForbidden},
		{"a bridge for a group it may not impersonate", "bridge-token", `{"text": "hi"}`, []string{"alice", "admins"}, http.StatusForbidden},
		{"a caller without the grant", "bridge2-token", `{"text": "hi"}`, []string{"alice"}, http.StatusForbidden},
	} {
		code, body := send(tt.token, tt.body, tt.impersonate...)
		require.Equal(t, tt.want, code, "%s: %s", tt.name, body)
	}
	// A retry that spans an upgrade gets the same message only while these IDs don't change.
	_, sent := send("alice-token", `{"id": "m1", "text": "again"}`)
	require.JSONEq(t, fmt.Sprintf(`{"id": %q, "number": 1}`, ids.Short("alice\x00alice\x00m1")), sent)
	_, sent = send("bridge-token", `{"id": "s1", "text": "again"}`, "alice", "eng")
	require.JSONEq(t, fmt.Sprintf(`{"id": %q, "number": 4}`, ids.Short(bridge+"\x00alice\x00s1")), sent)
	unknown := strings.Replace(path, "/1/", "/unknown/", 1)
	r := call(mux, http.MethodPost, unknown, "alice-token", `{"text": "hi"}`)
	require.Equal(t, http.StatusNotFound, r.Code, r.Body.String())
	// The namespace team-a/<trigger> is not one alice reads, though its run ID is the open run's.
	r = call(mux, http.MethodPost, "/v1/runs/team-a%2F"+trigger+"/1/messages", "alice-token", `{"text": "hi"}`)
	require.Equal(t, http.StatusNotFound, r.Code, r.Body.String())
	require.JSONEq(t, `{"error": "no such run"}`, r.Body.String())

	w2 := call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": true}`, task))
	require.Equal(t, http.StatusOK, w2.Code, w2.Body.String())
	require.NoError(t, run.Get(t.Context(), nil))

	opens := fake.Opens()
	require.Len(t, opens, 1)
	var got [][3]string
	for _, m := range openingData(t, opens[0])["messages"].([]any) {
		m := m.(map[string]any)
		via, _ := m["via"].(string)
		got = append(got, [3]string{m["from"].(string), via, m["text"].(string)})
	}
	require.Equal(t, [][3]string{
		{"alice", "", "use the helper in pkg/foo"},
		{"dave", "", "skip the docs"},
		{"dave", "", "skip the docs"},
		{"alice", bridge, "from slack"},
	}, got)

	code, body := send("alice-token", `{"text": "too late"}`)
	require.Equal(t, http.StatusConflict, code, body)
}

func TestImpersonationIsRefusedWithoutAChecker(t *testing.T) {
	mux := http.NewServeMux()
	(&Inbox{Tokens: Tokens{"bridge-token": {User: "bridge"}}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	r := httptest.NewRequest(http.MethodPost, "/v1/runs/team-a/t/1/messages", strings.NewReader(`{"text": "hi"}`))
	r.Header.Set("Authorization", "Bearer bridge-token")
	r.Header.Set("Impersonate-User", "alice")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
}

// anyone lets every caller impersonate every user and group, as a rule on all resources of
// inbox.kworkflow.dev would.
type anyone struct{}

func (anyone) mayReadAs(context.Context, Identity, string, []string) (bool, error) {
	return true, nil
}

func (anyone) mayImpersonate(context.Context, Identity, string, []string) (bool, error) {
	return true, nil
}

func (anyone) MayActForAccounts(context.Context, Identity, string) (bool, error) { return true, nil }

func TestImpersonationRefusesSystemAndEmptyNames(t *testing.T) {
	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{}, Tokens: Tokens{"bridge-token": {User: "bridge"}}, Impersonation: anyone{}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	tasks := func(user string, groups ...string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer bridge-token")
		r.Header.Set("Impersonate-User", user)
		for _, g := range groups {
			r.Header.Add("Impersonate-Group", g)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	w := tasks("alice", "eng")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	for name, w := range map[string]*httptest.ResponseRecorder{
		"system:admin":             tasks("system:admin"),
		"the group system:masters": tasks("alice", "system:masters"),
		"kworkflow:admin":          tasks("kworkflow:admin"),
		"machine:ci":               tasks("machine:ci"),
		"the group machine:ci":     tasks("alice", "machine:ci"),
		"an empty group":           tasks("alice", ""),
		"an empty user":            tasks(""),
		"a ServiceAccount":         tasks("system:serviceaccount:kw:other"),
	} {
		require.Equal(t, http.StatusForbidden, w.Code, "%s: %s", name, w.Body.String())
	}
}

// countedGrants is an API server whose authorizer lets every caller but stranger
// impersonate anyone, and counts the SubjectAccessReviews it answers.
func countedGrants(n *atomic.Int32) ctrlclient.Client {
	return fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			n.Add(1)
			review := obj.(*authorizationv1.SubjectAccessReview)
			review.Status.Allowed = review.Spec.User != "stranger"
			return nil
		},
	}).Build()
}

// TestImpersonationChecksAreBounded counts the SubjectAccessReviews one request can cost.
func TestImpersonationChecksAreBounded(t *testing.T) {
	var n atomic.Int32
	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{}, Tokens: Tokens{"bridge-token": {User: "bridge"}, "stranger-token": {User: "stranger"}},
		Impersonation: &Impersonators{Kube: countedGrants(&n)}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	tasks := func(token string, groups ...string) (int, int32) {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Impersonate-User", "alice")
		for _, g := range groups {
			r.Header.Add("Impersonate-Group", g)
		}
		w := httptest.NewRecorder()
		before := n.Load()
		mux.ServeHTTP(w, r)
		return w.Code, n.Load() - before
	}
	names := func(count int) []string {
		var groups []string
		for i := range count {
			groups = append(groups, fmt.Sprintf("team-%d", i))
		}
		return groups
	}

	code, reviews := tasks("bridge-token", names(1000)...)
	require.Equal(t, http.StatusBadRequest, code, "1000 distinct groups cost %d reviews", reviews)
	require.Zero(t, reviews, "1000 distinct groups")
	code, reviews = tasks("bridge-token", names(33)...)
	require.Equal(t, http.StatusBadRequest, code, "one group over the cap")
	require.Zero(t, reviews, "one group over the cap")

	code, reviews = tasks("bridge-token", names(32)...)
	require.Equal(t, http.StatusOK, code)
	require.EqualValues(t, 33, reviews, "the user and each group, once")
	code, reviews = tasks("bridge-token", names(32)...)
	require.Equal(t, http.StatusOK, code)
	require.Zero(t, reviews, "the same request again")

	code, reviews = tasks("bridge-token", slices.Repeat([]string{"eng"}, 1000)...)
	require.Equal(t, http.StatusOK, code, "1000 copies of one group")
	require.EqualValues(t, 1, reviews, "1000 copies of one group")

	code, reviews = tasks("stranger-token")
	require.Equal(t, http.StatusForbidden, code)
	require.EqualValues(t, 2, reviews, "a caller with no grant, asked about as a reader and as a person")
	code, reviews = tasks("stranger-token")
	require.Equal(t, http.StatusForbidden, code)
	require.Zero(t, reviews, "a caller with no grant, again")

	var slow atomic.Int32
	i := &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			slow.Add(1)
			time.Sleep(5 * time.Millisecond)
			obj.(*authorizationv1.SubjectAccessReview).Status.Allowed = true
			return nil
		},
	}).Build()}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			ok, err := i.mayImpersonate(t.Context(), Identity{User: "bridge"}, "alice", names(32))
			assert.NoError(t, err)
			assert.True(t, ok)
		})
	}
	wg.Wait()
	require.EqualValues(t, 33, slow.Load(), "20 concurrent identical checks")
}

// A kept answer lasts 10 seconds, as docs/auth.md promises, from when its review began, so a grant removed or
// added takes effect by then. A failed review isn't kept.
func TestAKeptImpersonationAnswerExpires(t *testing.T) {
	var n atomic.Int32
	granted, failing := true, false
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			n.Add(1)
			if failing {
				return errors.New("throttled")
			}
			obj.(*authorizationv1.SubjectAccessReview).Status.Allowed = granted
			return nil
		},
	}).Build()
	clock := clocktesting.NewFakeClock(time.Now())
	i := &Impersonators{Kube: kube, clock: clock}
	may := func() bool {
		ok, err := i.mayImpersonate(t.Context(), Identity{User: "bridge"}, "alice", nil)
		require.NoError(t, err)
		return ok
	}

	require.True(t, may())
	granted = false
	clock.Step(10 * time.Second)
	require.True(t, may(), "a kept allow")
	require.EqualValues(t, 1, n.Load())
	clock.Step(time.Millisecond)
	require.False(t, may(), "the grant was removed and the allow expired")
	require.EqualValues(t, 2, n.Load())

	clock.Step(10*time.Second + time.Millisecond)
	failing = true
	_, err := i.mayImpersonate(t.Context(), Identity{User: "bridge"}, "alice", nil)
	require.Error(t, err)
	failing, granted = false, true
	require.True(t, may(), "a failed review is not kept")
	require.EqualValues(t, 4, n.Load())
}

// A caller whose name ends in what another caller's next group looks like gets its own
// answer, and a deny with an evaluation error isn't kept.
func TestImpersonationAnswersAreKeptPerCaller(t *testing.T) {
	var n atomic.Int32
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			n.Add(1)
			review := obj.(*authorizationv1.SubjectAccessReview)
			review.Status.Allowed = review.Spec.User == "bob" && slices.Contains(review.Spec.Groups, "admins")
			if review.Spec.User == "flaky" {
				review.Status.EvaluationError = "webhook timed out"
			}
			return nil
		},
	}).Build()
	i := &Impersonators{Kube: kube}
	may := func(caller Identity) bool {
		ok, err := i.mayImpersonate(t.Context(), caller, "alice", nil)
		require.NoError(t, err)
		return ok
	}
	require.True(t, may(Identity{User: "bob", Groups: []string{"admins", "eng"}}))
	require.False(t, may(Identity{User: "bob\x00admins", Groups: []string{"eng"}}))
	require.EqualValues(t, 2, n.Load())

	require.False(t, may(Identity{User: "flaky"}))
	require.False(t, may(Identity{User: "flaky"}))
	require.EqualValues(t, 4, n.Load(), "a deny with an evaluation error is not kept")
}

// A name over maxImpersonatedName bytes is refused before any review, and a kept answer's
// key is a fixed-size hash, so long names can't grow the cache.
func TestImpersonatedNamesAreBounded(t *testing.T) {
	var n atomic.Int32
	impersonators := &Impersonators{Kube: countedGrants(&n)}
	mux := http.NewServeMux()
	(&Inbox{Temporal: &fakeTemporal{}, Tokens: Tokens{"stranger-token": {User: "stranger"}},
		Impersonation: impersonators, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	tasks := func(user string, groups ...string) int {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer stranger-token")
		r.Header.Set("Impersonate-User", user)
		for _, g := range groups {
			r.Header.Add("Impersonate-Group", g)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
	long := strings.Repeat("a", maxImpersonatedName+1)
	require.Equal(t, http.StatusBadRequest, tasks(long))
	require.Equal(t, http.StatusBadRequest, tasks("alice", long))
	require.Zero(t, n.Load(), "reviews for names over the limit")

	for i := range 20 {
		require.Equal(t, http.StatusForbidden, tasks(fmt.Sprintf("%0*d", maxImpersonatedName, i)))
	}
	require.EqualValues(t, 40, n.Load(), "each name as a reader and as a person")
	for _, key := range impersonators.answers.Keys() {
		require.Len(t, key, sha256.Size)
	}
}

// TestImpersonationStopsWhenTheCallerHangsUp cancels the request during its first review.
// The review finishes for anyone waiting on it, and no other review starts.
func TestImpersonationStopsWhenTheCallerHangsUp(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var n atomic.Int32
	i := &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(reviewCtx context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			n.Add(1)
			cancel()
			if reviewCtx.Err() != nil {
				return reviewCtx.Err()
			}
			obj.(*authorizationv1.SubjectAccessReview).Status.Allowed = true
			return nil
		},
	}).Build()}
	var groups []string
	for g := range 32 {
		groups = append(groups, fmt.Sprintf("team-%d", g))
	}
	_, err := i.mayImpersonate(ctx, Identity{User: "bridge"}, "alice", groups)
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, n.Load())
	ok, err := i.mayImpersonate(t.Context(), Identity{User: "bridge"}, "alice", nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, 1, n.Load(), "the review the caller left still kept its answer")
}

// reviews counts the tokens it is asked to review, and refuses each.
type reviews struct{ n int }

func (r *reviews) Review(context.Context, string) (authenticationv1.UserInfo, error) {
	r.n++
	return authenticationv1.UserInfo{}, httpx.Error(http.StatusUnauthorized, "unauthenticated")
}

func TestOnlyAJWTCostsATokenReview(t *testing.T) {
	review := &reviews{}
	mux := http.NewServeMux()
	(&Inbox{Tokens: Tokens{}, TokenReview: review, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	for _, token := range []string{"garbage", "a.b", "a.b.c.d"} {
		require.Equal(t, http.StatusUnauthorized, call(mux, http.MethodGet, "/v1/tasks", token, "").Code)
	}
	require.Zero(t, review.n)
	require.Equal(t, http.StatusUnauthorized, call(mux, http.MethodGet, "/v1/tasks", "a.b.c", "").Code)
	require.Equal(t, 1, review.n)
}

// limitedUpdates answers every update as Temporal does past its limit on a run's updates.
type limitedUpdates struct{ temporalAPI }

func (limitedUpdates) UpdateWorkflow(context.Context, client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	return nil, serviceerror.NewFailedPrecondition("The limit on the total number of distinct updates in this workflow has been reached (2000).")
}

// TestAFloodCantEndTheRun sends a run waiting on an approval as many of the largest
// messages as it takes, on the Temporal dev server. The run refuses the first one that doesn't
// fit with 429, and still answers a retry of one it took. It runs to the end, and its agent gets
// every message it took.
func TestAFloodCantEndTheRun(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "done"}}
	})
	t.Cleanup(fake.Close)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	inbox := &Inbox{Temporal: tc, Tokens: Tokens{"alice-token": {User: "alice"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}
	mux := http.NewServeMux()
	inbox.Routes(mux)

	first := approve("first")
	first.Next = []ir.Transition{{To: "work"}}
	work := ir.Stage{Name: "work", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
		Agent: &ir.AgentStep{Agent: "coder", Message: "Work."}, Next: []ir.Transition{{To: ir.End}}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Start: "first", Stages: []ir.Stage{first, work}}
	trigger := strings.ToLower(queue)
	id := engine.RunID("team-a", trigger, "1")
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	require.NoError(t, err)
	path := "/v1/runs/team-a/" + trigger + "/1/messages"
	var task string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := call(mux, http.MethodGet, "/v1/runs/team-a/"+trigger+"/1", "alice-token", "")
		var v RunDetail
		assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &v))
		if assert.Len(c, v.Tasks, 1) {
			task = v.Tasks[0].ID
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)

	// Control characters are six bytes each as JSON, so this text is just under the limit.
	text := strings.Repeat("\x01", (engine.MaxMessageSize-100)/6)
	flood := func(id int) *httptest.ResponseRecorder {
		body, err := json.Marshal(map[string]string{"text": text, "id": fmt.Sprint(id)})
		require.NoError(t, err)
		return call(mux, http.MethodPost, path, "alice-token", string(body))
	}
	taken := 0
	for flood(taken).Code == http.StatusAccepted {
		taken++
	}
	require.Positive(t, taken)
	r := flood(taken)
	require.Equal(t, http.StatusTooManyRequests, r.Code, r.Body.String())
	require.Contains(t, r.Body.String(), "too many messages wait for an agent")
	r = flood(0)
	require.Equal(t, http.StatusAccepted, r.Code, r.Body.String())
	require.Contains(t, r.Body.String(), `"number":1`)

	limited := http.NewServeMux()
	(&Inbox{Temporal: limitedUpdates{tc}, Tokens: inbox.Tokens, SigningKey: inboxkey.Key, Logger: inbox.Logger}).Routes(limited)
	r = call(limited, http.MethodPost, path, "alice-token", `{"text": "hi"}`)
	require.Equal(t, http.StatusConflict, r.Code, r.Body.String())
	require.Contains(t, r.Body.String(), "this can't take any more messages")

	r = call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": true}`, task))
	require.Equal(t, http.StatusOK, r.Code, r.Body.String())
	require.NoError(t, run.Get(t.Context(), nil))
	require.Len(t, openingData(t, fake.Opens()[0])["messages"], taken)
}

// TestRespondForAPerson answers approvals through a bridge, on the Temporal dev server.
// Every check the task makes runs as the person the bridge names, and the decision records
// the bridge as via.
func TestRespondForAPerson(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	const bridge = "system:serviceaccount:kw:slack-bridge"
	mux := http.NewServeMux()
	(&Inbox{
		Temporal: tc,
		Tokens: Tokens{
			"alice-token":  {User: "alice", Accounts: map[string]string{engine.SystemKubernetes: "alice"}},
			"bridge-token": {User: bridge},
			"other-token":  {User: "kworkflow:other-bridge"},
		},
		Impersonation: impersonates{bridge: {"user:alice", "user:dave", "user:eve"}},
		SigningKey:    inboxkey.Key,
		Logger:        slog.New(slog.DiscardHandler),
	}).Routes(mux)

	ship := approve("ship")
	ship.Next = []ir.Transition{{To: "separated"}}
	separated := approve("separated")
	separated.Approval.Policy = ir.Policy{Users: []string{"alice", "dave"}, ExcludeInitiator: true}
	separated.Next = []ir.Transition{{To: ir.End}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Start: "ship", Stages: []ir.Stage{ship, separated}}
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.RunID("team-a", strings.ToLower(queue), "1"), TaskQueue: queue}, engine.RunWorkflowName,
		engine.RunInput{Definition: def, Initiator: "dave", InitiatorSystem: engine.SystemKubernetes})
	require.NoError(t, err)

	respond := func(token, task, as string) (int, string) {
		r := httptest.NewRequest(http.MethodPost, "/v1/tasks/respond", strings.NewReader(fmt.Sprintf(`{"id": %q, "approved": true}`, task)))
		r.Header.Set("Authorization", "Bearer "+token)
		if as != "" {
			r.Header.Set("Impersonate-User", as)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	// open waits for the stage's task, as token lists it for alice.
	open := func(stage, token, as string) string {
		var id string
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
			r.Header.Set("Authorization", "Bearer "+token)
			if as != "" {
				r.Header.Set("Impersonate-User", as)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			var list struct{ Tasks []TaskItem }
			assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &list))
			for _, task := range list.Tasks {
				if task.Step == stage && strings.HasPrefix(task.ID, run.GetID()+"/") {
					id = task.ID
				}
			}
			assert.NotEmpty(c, id)
		}, testutil.Scale(30*time.Second), 100*time.Millisecond)
		return id
	}

	task := open("ship", "bridge-token", "alice")
	for _, tt := range []struct{ name, token, as string }{
		{"a person not assigned", "bridge-token", "eve"},
		{"the bridge as itself", "bridge-token", ""},
		{"a bridge without the grant", "other-token", "alice"},
		{"a ServiceAccount, which isn't a person", "bridge-token", "system:serviceaccount:kw:slack-bridge"},
	} {
		code, body := respond(tt.token, task, tt.as)
		require.Equal(t, http.StatusForbidden, code, "%s: %s", tt.name, body)
	}
	code, body := respond("bridge-token", task, "alice")
	require.Equal(t, http.StatusOK, code, body)
	var d engine.Decision
	require.NoError(t, json.Unmarshal([]byte(body), &d))
	require.Equal(t, [2]string{"alice", bridge}, [2]string{d.Responder, d.Via})

	// The bridge can't list this task for alice, for the same reason it can't answer it below.
	task = open("separated", "alice-token", "")
	code, body = respond("bridge-token", task, "dave")
	require.Equal(t, http.StatusForbidden, code, "the initiator, through a bridge: %s", body)
	// An impersonated person carries no accounts, so excludeInitiator can't tell them from
	// the initiator (#93).
	code, body = respond("bridge-token", task, "alice")
	require.Equal(t, http.StatusForbidden, code, body)
	require.Contains(t, body, "knows no kubernetes account for alice")
	code, body = respond("alice-token", task, "")
	require.Equal(t, http.StatusOK, code, body)
	require.NoError(t, run.Get(t.Context(), nil))
}
