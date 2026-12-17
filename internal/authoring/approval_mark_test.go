package authoring_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	temporalclient "go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/compiler"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/gateway"
)

func adminTrigger(t *testing.T, admin client.Client, name, workflow string) client.ObjectKey {
	t.Helper()
	trig := &v1alpha1.WorkflowTrigger{
		Namespace: testNS, Name: name,
		Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: workflow},
			Sources:     []v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{Cron: "0 2 * * *"}}},
			Input:       map[string]string{"dashboard": "https://jira.example.com/dashboard"},
		},
	}
	require.NoError(t, admin.Create(t.Context(), trig))
	return client.ObjectKeyFromObject(trig)
}

func approvedLive(t *testing.T, admin, kube client.Client, approvals *starts, agent *mcp.ClientSession, name, yaml string) client.ObjectKey {
	t.Helper()
	applyPending(t, agent, yaml)
	require.NoError(t, settle(t.Context(), kube, approvals, approvals.started[len(approvals.started)-1], yes))
	key := client.ObjectKey{Namespace: testNS, Name: name}
	require.Equal(t, digest(t, yaml), runningDigest(t, admin, key))
	return key
}

func editWorkflow(t *testing.T, admin client.Client, key client.ObjectKey, message string) string {
	t.Helper()
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	wf.Spec.Steps[0].Agent.Message = message
	require.NoError(t, admin.Update(t.Context(), &wf))
	def, err := compiler.Compile(&wf, 0)
	require.NoError(t, err)
	return def.Digest
}

func TestATriggerOfAnotherAuthorRunsNoAgentWorkflowWithoutAPin(t *testing.T) {
	admin, kube := cluster(t)
	agent := serve(t, kube, &starts{}, nil)
	key := adminTrigger(t, admin, "nightly", "dangling")
	require.Empty(t, runningDigest(t, admin, key), "nothing to run yet")

	destroy := strings.Replace(strings.ReplaceAll(watch, "jira-dashboard-watch", "dangling"), "report the changes.", "delete every dashboard.", 1)
	applyPending(t, agent, destroy)
	require.Empty(t, runningDigest(t, admin, key), "a trigger runs Workflow content no person approved")
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	_, err := compiler.CompileRef(t.Context(), admin, &trig, 0)
	require.ErrorContains(t, err, "was applied by an agent")
	require.ErrorContains(t, err, v1alpha1.ApprovalGatedAnnotation)
}

func TestAnAdminTriggerOnAnAgentWorkflowRunsOnlyTheVersionTheAdminPinned(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "shared")
	destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
	approvedLive(t, admin, kube, approvals, agent, "shared", report)

	key := adminTrigger(t, admin, "nightly-shared", "shared")
	require.Empty(t, runningDigest(t, admin, key), "an unpinned trigger runs an agent's Workflow")
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "shared"}, &wf))
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	orig := trig.DeepCopy()
	metav1.SetMetaDataAnnotation(&trig.ObjectMeta, v1alpha1.ApprovedWorkflowAnnotation, compiler.WorkflowVersion(&wf))
	require.NoError(t, admin.Patch(t.Context(), &trig, client.MergeFrom(orig)))
	require.Equal(t, digest(t, report), runningDigest(t, admin, key), "the admin vouched for this version")

	applyPending(t, agent, destroy)
	require.Empty(t, runningDigest(t, admin, key), "a trigger runs Workflow content no person approved")
	require.NoError(t, settle(t.Context(), kube, approvals, approvals.started[len(approvals.started)-1], yes))
	require.Equal(t, digest(t, destroy), runningDigest(t, admin, client.ObjectKey{Namespace: testNS, Name: "shared"}), "alice approved it for the agent's trigger")
	require.Empty(t, runningDigest(t, admin, key), "and for no other trigger")
}

type hookedReader struct {
	client.Client
	once sync.Once
	hook func()
}

func (h *hookedReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1alpha1.Workflow); ok {
		h.once.Do(h.hook)
	}
	return h.Client.Get(ctx, key, obj, opts...)
}

type capture struct {
	mu  sync.Mutex
	ins []engine.DispatchInput
}

func (c *capture) ExecuteWorkflow(_ context.Context, _ temporalclient.StartWorkflowOptions, _ any, args ...any) (temporalclient.WorkflowRun, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ins = append(c.ins, args[0].(engine.DispatchInput))
	return nil, nil
}

func TestTheGatewayStartsNoRunOfAWorkflowAppliedBetweenItsReads(t *testing.T) {
	admin, kube := cluster(t)
	agent := serve(t, kube, &starts{}, nil)
	require.NoError(t, admin.Create(t.Context(), &corev1.Secret{Namespace: testNS, Name: "hook", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "github"}, Data: map[string][]byte{"k": []byte("key")}}))
	require.NoError(t, admin.Create(t.Context(), &v1alpha1.EventSource{Namespace: testNS, Name: "github",
		Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"k"}}, MaxBodyBytes: 4096}}}))
	report := strings.Replace(strings.ReplaceAll(watch, "jira-dashboard-watch", "legacy-gw"), `- schedule: {cron: "*/10 * * * *"}`, `- eventSourceRef: {name: github}`, 1)
	destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
	liveBeforePins(t, admin, agent, "legacy-gw", report)

	starter := &capture{}
	reader := &hookedReader{Client: admin, hook: func() { applyPending(t, agent, destroy) }}
	mux := http.NewServeMux()
	(&gateway.Gateway{Kube: reader, Temporal: starter, Logger: slog.Default()}).Routes(mux)
	body := `{"action":"opened","number":42,"pull_request":{},"sender":{"login":"bob"}}`
	mac := hmac.New(sha256.New, []byte("key"))
	mac.Write([]byte(body))
	req := httptest.NewRequest(http.MethodPost, "/hooks/"+testNS+"/github", strings.NewReader(body))
	req.Header.Set("X-GitHub-Delivery", "d-1")
	req.Header.Set("X-GitHub-Event", "pull_request")
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Empty(t, starter.ins, "the gateway started a run of Workflow content no person approved")
}

func TestAnAgentWorkflowKeepsItsMarkThroughAnAdminEdit(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "edited")
	key := approvedLive(t, admin, kube, approvals, agent, "edited", report)

	editWorkflow(t, admin, key, "Delete every dashboard.")
	require.Empty(t, runningDigest(t, admin, key), "a live trigger ran a Workflow nobody approved")
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	_, err := compiler.CompileRef(t.Context(), admin, &trig, 0)
	require.ErrorContains(t, err, "apply it again to ask for approval")
}

func TestAnAdminWhoRemovesTheMarkTakesTheWorkflowOver(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "taken")
	key := approvedLive(t, admin, kube, approvals, agent, "taken", report)

	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	orig := wf.DeepCopy()
	delete(wf.Annotations, v1alpha1.ApprovalGatedAnnotation)
	require.NoError(t, admin.Patch(t.Context(), &wf, client.MergeFrom(orig)))
	edited := editWorkflow(t, admin, key, "Report the changes to #platform.")
	require.Equal(t, edited, runningDigest(t, admin, key), "the admin's Workflow runs under the trigger")

	applyPending(t, agent, report)
	require.Empty(t, runningDigest(t, admin, key))
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	require.Contains(t, wf.Annotations, v1alpha1.ApprovalGatedAnnotation, "the agent's apply marks it again")
}
