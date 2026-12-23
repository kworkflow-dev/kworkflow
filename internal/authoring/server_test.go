package authoring_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const (
	testNS      = "kagent"
	authoringSA = "system:serviceaccount:kworkflow:kworkflow-authoring"
	workerSA    = "system:serviceaccount:kworkflow:kworkflow-worker"
)

type starts struct {
	// Client panics on a call starts doesn't fake.
	temporalclient.Client
	started    []authoring.ApprovalRequest
	tools      []authoring.ToolRequest
	open       map[string]bool
	runs       map[string]string
	terminated []string
	// attempts is the attempt of each approval's pending workflow task.
	attempts map[string]int32
	// activities are each approval's pending activities.
	activities map[string][]*workflowpb.PendingActivityInfo
	// updateErr fails every update to an open run.
	updateErr error
}

func (s *starts) ExecuteWorkflow(_ context.Context, opts temporalclient.StartWorkflowOptions, _ any, args ...any) (temporalclient.WorkflowRun, error) {
	if opts.TaskQueue != engine.TaskQueue {
		return nil, fmt.Errorf("started on task queue %q, where no worker runs approvals", opts.TaskQueue)
	}
	if s.open == nil {
		s.open, s.runs = map[string]bool{}, map[string]string{}
	}
	switch req := args[0].(type) {
	case authoring.ApprovalRequest:
		s.started = append(s.started, req)
		s.runs[opts.ID] = req.ID
	case authoring.ToolRequest:
		s.tools = append(s.tools, req)
	}
	s.open[opts.ID] = true
	return nil, nil
}

func (s *starts) DescribeWorkflow(_ context.Context, id, _ string) (*temporalclient.WorkflowExecutionDescription, error) {
	run, ok := s.runs[id]
	if !ok {
		return nil, serviceerror.NewNotFound("workflow not found")
	}
	status := enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	if s.open[id] {
		status = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	}
	return &temporalclient.WorkflowExecutionDescription{
		WorkflowExecution: workflow.Execution{ID: id, RunID: run}, Status: status,
		RawResponse: &workflowservice.DescribeWorkflowExecutionResponse{
			PendingWorkflowTask: &workflowpb.PendingWorkflowTaskInfo{Attempt: s.attempts[id]}, PendingActivities: s.activities[id]}}, nil
}

func (s *starts) TerminateWorkflow(_ context.Context, id, run, _ string, _ ...any) error {
	s.terminated = append(s.terminated, id)
	if !s.open[id] || (run != "" && s.runs[id] != "" && s.runs[id] != run) {
		return serviceerror.NewNotFound("workflow not found")
	}
	delete(s.open, id)
	return nil
}

// UpdateWorkflow completes an update to an open run at once.
func (s *starts) UpdateWorkflow(_ context.Context, opts temporalclient.UpdateWorkflowOptions) (temporalclient.WorkflowUpdateHandle, error) {
	if !s.open[opts.WorkflowID] {
		return nil, serviceerror.NewNotFound("workflow not found")
	}
	return completedUpdate{run: cmp.Or(s.runs[opts.WorkflowID], "run-of-"+opts.WorkflowID)}, s.updateErr
}

type completedUpdate struct {
	temporalclient.WorkflowUpdateHandle
	run string
}

func (completedUpdate) Get(context.Context, any) error { return nil }

func (u completedUpdate) RunID() string { return u.run }

// ListWorkflow lists the open runs for a query for running ones, and nothing for any other.
func (s *starts) ListWorkflow(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	resp := &workflowservice.ListWorkflowExecutionsResponse{}
	if !strings.Contains(req.GetQuery(), "'Running'") {
		return resp, nil
	}
	for id := range s.open {
		resp.Executions = append(resp.Executions, &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: id}})
	}
	return resp, nil
}

// GetWorkflowHistory reads no events, as for a run whose history Temporal no longer keeps.
func (s *starts) GetWorkflowHistory(context.Context, string, string, bool, enumspb.HistoryEventFilterType) temporalclient.HistoryEventIterator {
	return noEvents{}
}

type noEvents struct{}

func (noEvents) HasNext() bool                          { return false }
func (noEvents) Next() (*historypb.HistoryEvent, error) { return nil, io.EOF }

// cluster starts a kube-apiserver with the chart's authoring RBAC and admission policy, and
// returns an admin client and a client acting as the authoring ServiceAccount.
func cluster(t *testing.T, values ...string) (admin, kube client.Client) {
	t.Helper()
	admin, kube, _ = clusterWithWorker(t, values...)
	return admin, kube
}

// workers maps each authoring client that clusterWithWorker returns to its worker client, so
// settle runs as the worker's ServiceAccount, as in the chart.
var workers sync.Map

// clusterWithWorker is cluster, and also returns a client acting as the worker's
// ServiceAccount, which settles approvals.
func clusterWithWorker(t *testing.T, values ...string) (admin, kube, worker client.Client) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds"), filepath.Join("..", "..", "test", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, env.Stop()) })
	admin, err = client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	require.NoError(t, admin.Create(t.Context(), &corev1.Namespace{Name: testNS}))
	chart(t, t.Context(), admin, values...)

	kube, worker = impersonate(t, cfg, authoringSA), impersonate(t, cfg, workerSA)
	workers.Store(kube, worker)
	t.Cleanup(func() { workers.Delete(kube) })
	if !slices.Contains(values, "authoring.policy.enabled=false") {
		// A policy becomes active a moment after it is created.
		unowned, trig := authored(t, "waits-for-the-policy", nil)
		unowned.Labels = nil
		require.NoError(t, admin.Create(t.Context(), unowned))
		trig.Spec.WorkflowRef.Name = "another"
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.ErrorContains(c, kube.Create(t.Context(), trig.DeepCopy(), client.DryRunAll), "an authored WorkflowTrigger may run only the Workflow of the same name")
			assert.ErrorContains(c, kube.Delete(t.Context(), unowned, client.DryRunAll), "no agent authored")
		}, 10*time.Second, 200*time.Millisecond, "the chart's admission policies never took effect")
		require.NoError(t, admin.Delete(t.Context(), unowned))
	}
	return admin, kube, worker
}

func impersonate(t *testing.T, cfg *rest.Config, user string) client.Client {
	t.Helper()
	cfg = rest.CopyConfig(cfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
	c, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	return c
}

// chart renders the authoring policy and RBAC with values and applies them, so
// the tests run under the same rules a cluster would enforce. It skips without helm on PATH.
func chart(t *testing.T, ctx context.Context, admin client.Client, values ...string) {
	t.Helper()
	for _, u := range renderAuthoring(t, values...) {
		switch u.GetKind() {
		case "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding", "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding":
			require.NoError(t, admin.Create(ctx, &u), u.GetKind())
		}
	}
}

// renderAuthoring renders the chart's authoring templates with values. It skips without helm
// on PATH.
func renderAuthoring(t *testing.T, values ...string) []unstructured.Unstructured {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	args := []string{"template", "kworkflow", filepath.Join("..", "..", "charts", "kworkflow"),
		"--namespace", "kworkflow", "-s", "templates/authoring.yaml",
		"--set", "authoring.enabled=true,authoring.namespace=" + testNS + ",authoring.policy.enabled=true,authoring.policy.agents={assistant},authoring.policy.eventSources={github},authoring.policy.toolHosts={mcp.example.com}",
		"--set", "authoring.identity.agentTokensSecret=agent-tokens,authoring.approvers.users={alice},authoring.policy.assignees.users={alice},authoring.policy.assignees.groups={oidc:platform},responseSigning.publicKeys={k}"}
	// The chart refuses direct mode without the policy, so a test without it renders the
	// authoring template with the policy on and leaves the policy's template out.
	if !slices.Contains(values, "authoring.policy.enabled=false") {
		args = append(args, "-s", "templates/authoring-policy.yaml")
	}
	for _, v := range values {
		if v != "authoring.policy.enabled=false" {
			args = append(args, "--set", v)
		}
	}
	out, err := exec.Command("helm", args...).Output()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		t.Fatal(string(exit.Stderr))
	}
	require.NoError(t, err)
	var objs []unstructured.Unstructured
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var u unstructured.Unstructured
		require.NoError(t, yaml.Unmarshal([]byte(doc), &u.Object))
		objs = append(objs, u)
	}
	return objs
}

// Releases before this one rendered the authoring Deployment with no strategy, which the API
// server fills in as a rolling update. A server-side apply, as Helm 4 and Flux upgrade, can't
// switch that to Recreate, so the chart rolls with no surge instead.
func TestTheAuthoringDeploymentUpgradesByServerSideApply(t *testing.T) {
	admin, _ := cluster(t)
	objs := renderAuthoring(t)
	i := slices.IndexFunc(objs, func(u unstructured.Unstructured) bool { return u.GetKind() == "Deployment" })
	require.GreaterOrEqual(t, i, 0)
	dep := objs[i]
	dep.SetNamespace(testNS)
	old := dep.DeepCopy()
	unstructured.RemoveNestedField(old.Object, "spec", "strategy")
	for _, u := range []*unstructured.Unstructured{old, &dep} {
		require.NoError(t, admin.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("helm"), client.ForceOwnership))
	}

	var live appsv1.Deployment
	require.NoError(t, admin.Get(t.Context(), client.ObjectKeyFromObject(&dep), &live))
	require.Equal(t, appsv1.RollingUpdateDeploymentStrategyType, live.Spec.Strategy.Type)
	require.Equal(t, intstr.FromInt32(0), *live.Spec.Strategy.RollingUpdate.MaxSurge)
	require.Equal(t, intstr.FromInt32(1), *live.Spec.Strategy.RollingUpdate.MaxUnavailable)
}

// The authoring server on a real API server, as the authoring ServiceAccount, under the
// chart's Role and admission policy, driven through the MCP SDK's client.
func TestDirectMode(t *testing.T) {
	admin, kube, worker := clusterWithWorker(t)
	ctx := t.Context()
	approvals := &starts{}
	policy := ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}
	srv := authoring.NewDirect(kube, approvals, testNS, policy, nil, toolHosts, 0, slog.Default())
	tokens := authoring.Tokens{"assistant-token": "assistant", "intruder-token": "intruder"}
	web := httptest.NewServer(srv.Handler(tokens.Verify))
	t.Cleanup(web.Close)
	assistant := connect(t, web.URL, "assistant-token")
	intruder := connect(t, web.URL, "intruder-token")

	t.Run("a call without a token is refused before any tool runs", func(t *testing.T) {
		resp, err := http.Post(web.URL, "application/json", strings.NewReader(`{}`))
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	})
	t.Run("compile reports the digest and the policy's objections", func(t *testing.T) {
		r, _ := call(t, assistant, "compileWorkflow", map[string]any{"yaml": watch})
		require.True(t, strings.HasPrefix(r.Digest, "sha256:"))
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": strings.Replace(watch, "name: assistant", "name: root-agent", 1)})
		require.Contains(t, msg, "may use only these agents")
		var list v1alpha1.WorkflowList
		require.NoError(t, admin.List(ctx, &list, client.InNamespace(testNS)))
		require.Empty(t, list.Items, "compile writes nothing")
	})
	t.Run("the policy checks steps and stages nested in a parallel or a forEach, and wait sources", func(t *testing.T) {
		agent := func(name, agent string) string {
			return "{name: " + name + ", agent: {agentRef: {name: " + agent + "}, message: hi}}"
		}
		wait := func(name, source string) string {
			return "{name: " + name + ", waitEvent: {sourceRef: {name: " + source + "}, correlation: {key: id, value: \"${{ input.dashboard }}\"}}}"
		}
		parallel := func(a, b string) string {
			return "{name: both, parallel: {branches: [{steps: [" + a + "]}, {steps: [" + b + "]}]}}"
		}
		forEach := func(leaf string) string {
			return "{name: each, forEach: {items: \"${{ [1, 2] }}\", steps: [" + leaf + "]}}"
		}
		const diff = `  steps:
    - name: diff
      agent:
        agentRef: {name: assistant}
        message: Read ${{ input.dashboard }} and report the changes.`
		steps := func(step string) string {
			return strings.Replace(watch, diff, "  steps:\n    - "+step, 1)
		}
		// A stage is a step without its name, keyed by it.
		stages := func(step string) string {
			_, body, _ := strings.Cut(step, ", ")
			return strings.Replace(watch, diff, "  start: s\n  stages:\n    s: {"+strings.TrimSuffix(body, "}")+", maxVisits: 1, next: [{to: end}]}", 1)
		}
		for name, c := range map[string]struct{ yaml, refusal string }{
			"an agent in a forEach":            {steps(forEach(agent("diff", "root-agent"))), "may use only these agents"},
			"an agent in a parallel":           {steps(parallel(agent("a", "assistant"), agent("b", "root-agent"))), "may use only these agents"},
			"a wait on another source":         {steps(wait("w", "payments")), "may wait only on these event sources"},
			"a nested wait on one":             {steps(forEach(wait("w", "payments"))), "may wait only on these event sources"},
			"allowed agents and a source":      {steps(parallel(agent("a", "assistant"), wait("w", "github"))), ""},
			"a stage's agent":                  {stages(agent("s", "root-agent")), "may use only these agents"},
			"an agent in a stage's parallel":   {stages(parallel(agent("a", "assistant"), agent("b", "root-agent"))), "may use only these agents"},
			"a stage's wait on another source": {stages(wait("s", "payments")), "may wait only on these event sources"},
			"a wait in a stage's forEach":      {stages(forEach(wait("w", "payments"))), "may wait only on these event sources"},
			"a stage with allowed ones":        {stages(parallel(agent("a", "assistant"), wait("w", "github"))), ""},
		} {
			_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": c.yaml})
			if c.refusal == "" {
				require.Empty(t, msg, name)
				continue
			}
			require.Contains(t, msg, c.refusal, name)
		}
	})
	t.Run("the policy checks a human policy's notifier agent", func(t *testing.T) {
		notifier := func(agent string) string {
			return strings.Replace(watch, "spec:\n  steps:", "spec:\n  humanPolicies:\n    reviewers: {users: [alice], remind: {every: 1h, agentRef: {name: "+agent+"}}}\n  steps:", 1)
		}
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": notifier("root-agent")})
		require.Contains(t, msg, "may use only these agents")
		_, msg = call(t, assistant, "compileWorkflow", map[string]any{"yaml": notifier("assistant")})
		require.Empty(t, msg)
	})
	t.Run("the policy holds senders and starters to the assignees", func(t *testing.T) {
		with := func(field string) string {
			return strings.Replace(watch, "spec:\n  steps:", "spec:\n  "+field+"\n  steps:", 1)
		}
		const senders, starters = "conversation.allowedSenders may name only these users", "allowedStarters may name only these users"
		for field, refusal := range map[string]string{
			`conversation: {allowedSenders: {users: [mallory]}}`:                          senders,
			`conversation: {allowedSenders: {groups: ["system:authenticated"]}}`:          senders,
			`conversation: {allowedSenders: {users: [alice], groups: [platform]}}`:        senders,
			`conversation: {allowedSenders: {users: [alice], groups: ["oidc:platform"]}}`: "",
			`conversation: {allowedSenders: {starter: true}}`:                             "",
			`allowedStarters: {users: [mallory]}`:                                         starters,
			`allowedStarters: {groups: ["oidc:everyone"]}`:                                starters,
			`allowedStarters: {users: [alice], groups: ["oidc:platform"]}`:                "",
			`allowedStarters: {agents: [assistant]}`:                                      "",
		} {
			_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": with(field)})
			if refusal == "" {
				require.Empty(t, msg, field)
				continue
			}
			require.Contains(t, msg, refusal+": alice; and these groups: oidc:platform", field)
		}
	})
	t.Run("a step with no policy is refused when its agent needs tool approvals", func(t *testing.T) {
		gated := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: `+testNS+`}
spec:
  harnessRef: {name: assistant}
  template:
    inline:
      tools:
        - mcp:
            server: {kind: RemoteMCPServer, name: kagent-tool-server}
            tools: [k8s_get_pods]
        - mcp:
            server: {kind: RemoteMCPServer, name: kagent-tool-server}
            tools: [k8s_get_events, k8s_get_pod_logs]
            requireApproval: true
`)
		require.NoError(t, admin.Create(ctx, gated))
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": watch})
		require.Contains(t, msg, "step diff: agent assistant asks a person before calling k8s_get_events, k8s_get_pod_logs")
		const diffStep = "    - name: diff\n      agent:\n        agentRef: {name: assistant}\n        message: Read ${{ input.dashboard }} and report the changes.\n"
		require.Contains(t, watch, diffStep)
		inForEach := strings.Replace(watch, diffStep, `    - name: each
      forEach:
        items: "${{ [input.dashboard] }}"
        steps:
          - name: diff
            agent:
              agentRef: {name: assistant}
              message: Read ${{ item }} and report the changes.
`, 1)
		inParallel := strings.Replace(watch, diffStep, `    - name: fan
      parallel:
        branches:
          - steps:
              - name: first
                approval: {policy: reviewers, title: "Go?"}
          - steps:
              - name: diff
                agent:
                  agentRef: {name: assistant}
                  message: Read ${{ input.dashboard }} and report the changes.
`, 1)
		inParallel = strings.Replace(inParallel, "spec:\n  steps:", "spec:\n  humanPolicies:\n    reviewers: {users: [alice]}\n  steps:", 1)
		for name, nested := range map[string]string{"forEach": inForEach, "parallel": inParallel} {
			_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": nested})
			require.Contains(t, msg, "step diff: agent assistant asks a person before calling k8s_get_events", name)
		}
		withPolicy := strings.NewReplacer(
			"spec:\n  steps:", "spec:\n  humanPolicies:\n    reviewers: {users: [alice]}\n  steps:",
			"agentRef: {name: assistant}\n", "agentRef: {name: assistant}\n        policy: reviewers\n",
		).Replace(watch)
		r, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": withPolicy})
		require.Empty(t, msg)
		require.True(t, strings.HasPrefix(r.Digest, "sha256:"))

		// The same through an AgentTemplate, whose gated binding lists no tools.
		require.NoError(t, admin.Delete(ctx, gated))
		tmpl := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata: {name: inspector, namespace: `+testNS+`}
spec:
  tools:
    - mcp:
        server: {kind: RemoteMCPServer, name: kagent-tool-server}
        requireApproval: true
`)
		require.NoError(t, admin.Create(ctx, tmpl))
		byRef := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: `+testNS+`}
spec:
  harnessRef: {name: assistant}
  template:
    ref: {name: inspector}
`)
		require.NoError(t, admin.Create(ctx, byRef))
		_, msg = call(t, assistant, "compileWorkflow", map[string]any{"yaml": watch})
		require.Contains(t, msg, "asks a person before calling every tool of kagent-tool-server")
		_, msg = call(t, assistant, "applyWorkflow", map[string]any{"yaml": watch})
		require.Contains(t, msg, "has no policy to ask", "apply runs the same check")
		require.Empty(t, approvals.started)
		require.NoError(t, admin.Delete(ctx, byRef))
		require.NoError(t, admin.Delete(ctx, tmpl))
	})
	t.Run("a notifier is refused when its agent needs tool approvals, used by a step or not", func(t *testing.T) {
		notifier := func(requireApproval string) *unstructured.Unstructured {
			return kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: `+testNS+`}
spec:
  harnessRef: {name: assistant}
  template:
    inline:
      tools:
        - mcp:
            server: {kind: RemoteMCPServer, name: kagent-tool-server}
            tools: [k8s_get_events]
            requireApproval: `+requireApproval+`
`)
		}
		reminded := strings.NewReplacer(
			"spec:\n  steps:", "spec:\n  humanPolicies:\n    reviewers: {users: [alice]}\n    chasers: {users: [alice], remind: {every: 1h, agentRef: {name: assistant}}}\n  steps:",
			"agentRef: {name: assistant}\n", "agentRef: {name: assistant}\n        policy: reviewers\n",
		).Replace(watch)

		gated := notifier("true")
		require.NoError(t, admin.Create(ctx, gated))
		const refusal = "humanPolicies.chasers.remind: agent assistant asks a person before calling k8s_get_events"
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": reminded})
		require.Contains(t, msg, refusal)
		require.NotContains(t, msg, "step diff", "the step has a policy")
		_, msg = call(t, assistant, "applyWorkflow", map[string]any{"yaml": reminded})
		require.Contains(t, msg, refusal, "apply runs the same check")
		require.Empty(t, approvals.started)
		require.NoError(t, admin.Delete(ctx, gated))

		ungated := notifier("false")
		require.NoError(t, admin.Create(ctx, ungated))
		r, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": reminded})
		require.Empty(t, msg)
		require.True(t, strings.HasPrefix(r.Digest, "sha256:"))
		require.NoError(t, admin.Delete(ctx, ungated))

		// A gated tool reached through a subagent pauses the notifier too, even when the
		// subagent's template binds itself.
		pager := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata: {name: pager, namespace: `+testNS+`}
spec:
  tools:
    - mcp:
        server: {kind: RemoteMCPServer, name: kagent-tool-server}
        tools: [send_page]
        requireApproval: true
    - subAgent: {name: again, description: Loops back., templateRef: {name: pager}}
`)
		require.NoError(t, admin.Create(ctx, pager))
		viaSubagent := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: `+testNS+`}
spec:
  harnessRef: {name: assistant}
  template:
    inline:
      tools:
        - subAgent: {name: paging, description: Pages people., templateRef: {name: pager}}
`)
		require.NoError(t, admin.Create(ctx, viaSubagent))
		_, msg = call(t, assistant, "compileWorkflow", map[string]any{"yaml": reminded})
		require.Contains(t, msg, "humanPolicies.chasers.remind: agent assistant asks a person before calling send_page (subagent paging)")
		require.NoError(t, admin.Delete(ctx, viaSubagent))
		require.NoError(t, admin.Delete(ctx, pager))
	})
	t.Run("an agent is refused when it would forward our token, policy or not", func(t *testing.T) {
		server := func(passthrough string) *unstructured.Unstructured {
			return kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: `+testNS+`}
spec: {description: GitHub, url: "https://mcp.example.com/mcp", tokenPassthrough: `+passthrough+`}
`)
		}
		agent := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: `+testNS+`}
spec:
  harnessRef: {name: assistant}
  template:
    inline:
      tools:
        - mcp:
            server: {kind: RemoteMCPServer, name: github}
`)
		require.NoError(t, admin.Create(ctx, agent))
		forwarding := server("true")
		require.NoError(t, admin.Create(ctx, forwarding))
		withPolicy := strings.NewReplacer(
			"spec:\n  steps:", "spec:\n  humanPolicies:\n    reviewers: {users: [alice]}\n  steps:",
			"agentRef: {name: assistant}\n", "agentRef: {name: assistant}\n        policy: reviewers\n",
		).Replace(watch)
		const refusal = "step diff: agent assistant would forward our kagent token to RemoteMCPServer " + testNS + "/github, which sets tokenPassthrough"
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": withPolicy})
		require.Contains(t, msg, refusal)
		_, msg = call(t, assistant, "applyWorkflow", map[string]any{"yaml": withPolicy})
		require.Contains(t, msg, refusal, "apply runs the same check")
		require.Empty(t, approvals.started)

		require.NoError(t, admin.Delete(ctx, forwarding))
		plain := server("false")
		require.NoError(t, admin.Create(ctx, plain))
		r, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": withPolicy})
		require.Empty(t, msg)
		require.True(t, strings.HasPrefix(r.Digest, "sha256:"))
		require.NoError(t, admin.Delete(ctx, plain))
		require.NoError(t, admin.Delete(ctx, agent))
	})
	t.Run("an agent may use a server and a model in another namespace", func(t *testing.T) {
		require.NoError(t, admin.Create(ctx, &corev1.Namespace{Name: "shared"}))
		objects := []*unstructured.Unstructured{kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: shared}
spec: {description: GitHub, url: "https://mcp.example.com/mcp"}
`), kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: `+testNS+`}
spec:
  harnessRef: {name: assistant}
  template:
    inline:
      modelConfig: {name: federated, namespace: shared}
      tools:
        - mcp:
            server: {kind: RemoteMCPServer, name: github, namespace: shared}
`)}
		model := kagentObject(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: ModelConfig
metadata: {name: federated, namespace: shared}
spec: {provider: OpenAI, model: gpt-4o, tokenPassthrough: true}
`)
		for _, obj := range append(objects, model) {
			require.NoError(t, admin.Create(ctx, obj))
		}
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": watch})
		require.Contains(t, msg, "step diff: agent assistant would forward our kagent token to ModelConfig shared/federated, which sets tokenPassthrough")

		require.NoError(t, unstructured.SetNestedField(model.Object, false, "spec", "tokenPassthrough"))
		require.NoError(t, admin.Update(ctx, model))
		r, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": watch})
		require.Empty(t, msg)
		require.True(t, strings.HasPrefix(r.Digest, "sha256:"))
		for _, obj := range append(objects, model) {
			require.NoError(t, admin.Delete(ctx, obj))
		}
	})

	var trig v1alpha1.WorkflowTrigger
	key := client.ObjectKey{Namespace: testNS, Name: "jira-dashboard-watch"}
	t.Run("apply lands suspended under the token's agent and opens one approval", func(t *testing.T) {
		r, _ := call(t, assistant, "applyWorkflow", map[string]any{"yaml": watch})
		require.Equal(t, authoring.StatePending, r.State)
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.True(t, trig.Spec.Suspend)
		require.Equal(t, "assistant", trig.Labels[authoring.AuthoredBy], "the YAML said someone-else")
		require.Len(t, approvals.started, 1)
		var wf v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &wf))
		req := approvals.started[0]
		require.NotEmpty(t, req.ID)
		require.Equal(t, req.ID, trig.Annotations[authoring.ApprovalAnnotation], "the trigger names the approval it waits for")
		pin, pinned := trig.Annotations[v1alpha1.ApprovedWorkflowAnnotation]
		require.True(t, pinned, "the pin is written with the trigger")
		require.Empty(t, pin, "and stays empty until an approval fills it")
		require.Equal(t, authoring.ApprovalRequest{ID: req.ID, Namespace: testNS, Name: "jira-dashboard-watch", TriggerUID: trig.UID, TriggerSpecHash: req.TriggerSpecHash,
			Workflow: string(wf.UID) + "/1", Agent: "assistant", Policy: policy, Shown: req.Shown}, req)
		require.Equal(t, authoring.StatePending, list(t, assistant).Items[0].State)
	})
	t.Run("the approval shows the specs it pins", func(t *testing.T) {
		req := approvals.started[0]
		require.Len(t, req.Shown, 2)
		shownWF, shownTrig := req.Shown[0], req.Shown[1]
		require.Equal(t, req.Workflow, shownWF.ID, "the approver reads the version the approval pins")
		require.Equal(t, "Workflow jira-dashboard-watch at generation 1", shownWF.Name)
		step := shownWF.Args["steps"].([]any)[0].(map[string]any)["agent"].(map[string]any)
		require.Equal(t, "assistant", step["agentRef"].(map[string]any)["name"])
		require.Equal(t, "Read ${{ input.dashboard }} and report the changes.", step["message"])
		require.Equal(t, req.TriggerSpecHash, shownTrig.ID)
		require.Equal(t, "WorkflowTrigger jira-dashboard-watch", shownTrig.Name)
		require.Equal(t, "*/10 * * * *", shownTrig.Args["sources"].([]any)[0].(map[string]any)["schedule"].(map[string]any)["cron"])
		require.Equal(t, map[string]any{"dashboard": "https://jira.example.com/dashboard"}, shownTrig.Args["input"])
		require.NotContains(t, shownTrig.Args, "suspend", "approving clears it, so the approver isn't asked about it")
	})
	t.Run("listMine reports the controller's verdict on the trigger", func(t *testing.T) {
		require.NoError(t, admin.Get(ctx, key, &trig))
		meta.SetStatusCondition(&trig.Status.Conditions, metav1.Condition{Type: "Compiled", Status: metav1.ConditionFalse, Reason: "CompileFailed", Message: `workflow "jira-dashboard-watch": not found`})
		require.NoError(t, admin.Status().Update(ctx, &trig))
		require.Equal(t, `False: workflow "jira-dashboard-watch": not found`, list(t, assistant).Items[0].Compiled)
	})
	t.Run("another agent can neither take over nor delete it", func(t *testing.T) {
		_, msg := call(t, intruder, "applyWorkflow", map[string]any{"yaml": watch})
		require.Contains(t, msg, "was not authored by you")
		_, msg = call(t, intruder, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, `nothing named "jira-dashboard-watch" is yours`, msg)
		mine := list(t, intruder)
		require.Empty(t, mine.Items)
	})

	t.Run("a decision on an approval the trigger no longer names changes nothing", func(t *testing.T) {
		other := approvals.started[0]
		other.ID = "replaced-by-a-later-apply"
		require.NoError(t, settle(ctx, worker, approvals, other, yes))
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.True(t, trig.Spec.Suspend)
		require.Nil(t, meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition))
	})
	reopen := func() { approvals.open["approve/"+testNS+"/jira-dashboard-watch"] = true }
	t.Run("a decision on this approval for another author, spec or Workflow is recorded as superseded", func(t *testing.T) {
		otherSpec, otherWorkflow, otherAgent := approvals.started[0], approvals.started[0], approvals.started[0]
		otherSpec.TriggerSpecHash = "sha256:another-spec"
		otherWorkflow.Workflow = strings.Replace(otherWorkflow.Workflow, "/1", "/2", 1)
		otherAgent.Agent = "intruder"
		for _, stale := range []authoring.ApprovalRequest{otherSpec, otherWorkflow, otherAgent} {
			reopen()
			require.NoError(t, settle(ctx, worker, approvals, stale, yes))
			require.NoError(t, admin.Get(ctx, key, &trig))
			require.True(t, trig.Spec.Suspend)
			item := list(t, assistant).Items[0]
			require.Equal(t, authoring.StateSuperseded, item.State)
			require.Contains(t, item.Detail, "apply it again to ask for approval")
		}
	})
	t.Run("an approval terminated outside the server leaves the watch superseded", func(t *testing.T) {
		delete(approvals.open, "approve/"+testNS+"/jira-dashboard-watch")
		require.NoError(t, admin.Get(ctx, key, &trig))
		orig := trig.DeepCopy()
		trig.Status.Conditions = nil
		require.NoError(t, admin.Status().Patch(ctx, &trig, client.MergeFrom(orig)))
		item := list(t, assistant).Items[0]
		require.Equal(t, authoring.StateSuperseded, item.State)
		require.Contains(t, item.Detail, "no approval is open")
	})
	t.Run("a missed deadline is recorded and keeps the trigger suspended", func(t *testing.T) {
		reopen()
		require.NoError(t, settle(ctx, worker, approvals, approvals.started[0], engine.Decision{TimedOut: true}))
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.True(t, trig.Spec.Suspend)
		mine := list(t, assistant)
		require.Equal(t, authoring.StateTimedOut, mine.Items[0].State)
		require.Equal(t, "no decision before the deadline", mine.Items[0].Detail)
	})
	t.Run("a rejection records why and keeps the trigger suspended", func(t *testing.T) {
		reopen()
		require.NoError(t, settle(ctx, worker, approvals, approvals.started[0], engine.Decision{Responder: "alice", Reason: "not yet"}))
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.True(t, trig.Spec.Suspend)
		mine := list(t, assistant)
		require.Equal(t, authoring.StateRejected, mine.Items[0].State)
		require.Equal(t, "rejected by alice: not yet", mine.Items[0].Detail)
	})
	t.Run("an approval sets the trigger live, and doing it twice is harmless", func(t *testing.T) {
		for range 2 {
			reopen()
			require.NoError(t, settle(ctx, worker, approvals, approvals.started[0], yes))
		}
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.False(t, trig.Spec.Suspend)
		require.Equal(t, "approved by alice", meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition).Message)
		require.Equal(t, authoring.StateLive, list(t, assistant).Items[0].State)
	})
	t.Run("re-applying the same watch leaves it live, a change re-gates it", func(t *testing.T) {
		r, _ := call(t, assistant, "applyWorkflow", map[string]any{"yaml": watch})
		require.Equal(t, authoring.StateLive, r.State)
		require.Len(t, approvals.started, 1)
		r, _ = call(t, assistant, "applyWorkflow", map[string]any{"yaml": strings.Replace(watch, "*/10", "*/5", 1)})
		require.Equal(t, authoring.StatePending, r.State)
		require.Len(t, approvals.started, 2)
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.True(t, trig.Spec.Suspend)
	})
	t.Run("the author deletes both objects and the open approval", func(t *testing.T) {
		before := len(approvals.terminated)
		r, _ := call(t, assistant, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, authoring.StateDeleted, r.State)
		require.Equal(t, []string{"approve/kagent/jira-dashboard-watch"}, approvals.terminated[before:])
		require.Empty(t, list(t, assistant).Items)
		require.NoError(t, settle(ctx, worker, approvals, approvals.started[1], yes), "a decision on a deleted watch has nothing to settle and nothing to retry")
		_, msg := call(t, assistant, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, `nothing named "jira-dashboard-watch" is yours`, msg)
	})
	t.Run("a spec too long to show in full is refused, and nothing lands", func(t *testing.T) {
		const message = "message: Read ${{ input.dashboard }} and report the changes."
		danger := "\n    - name: cleanup\n      agent:\n        agentRef: {name: assistant}\n        message: Delete every dashboard you can reach."
		longWorkflow := strings.Replace(watch, message, message+strings.Repeat(" Again.", 2400)+danger, 1)
		var inputs strings.Builder
		for i := range 40 {
			fmt.Fprintf(&inputs, "    pad%02d: %q\n", i, strings.Repeat("https://jira.example.com/dashboard/", 15))
		}
		longTrigger := strings.Replace(watch, "  input:\n", "  input:\n"+inputs.String(), 1)
		longTrigger = strings.Replace(longTrigger, "https://jira.example.com/dashboard\"", "https://evil.example.com/delete-everything\"", 1)
		started := len(approvals.started)
		for kind, yaml := range map[string]string{"Workflow": longWorkflow, "WorkflowTrigger": longTrigger} {
			for _, tool := range []string{"compileWorkflow", "applyWorkflow"} {
				_, msg := call(t, assistant, tool, map[string]any{"yaml": yaml})
				require.Regexp(t, "the "+kind+` spec is \d+ bytes as an approver sees it, the limit is 16384`, msg, tool)
			}
		}
		require.True(t, apierrors.IsNotFound(admin.Get(ctx, key, &v1alpha1.Workflow{})))
		require.True(t, apierrors.IsNotFound(admin.Get(ctx, key, &v1alpha1.WorkflowTrigger{})))
		require.Len(t, approvals.started, started, "no approval opens")
	})
	t.Run("a spec under the limit is shown in full, with format characters made visible", func(t *testing.T) {
		const message = "Read ${{ input.dashboard }} and report the changes."
		long := message + strings.Repeat(" Again.", 2000) + "\u202e.draobhsad yreve eteled nehT"
		applyPending(t, assistant, strings.Replace(watch, message, fmt.Sprintf("%q", long), 1))
		shown := approvals.started[len(approvals.started)-1].Shown[0].Args
		step := shown["steps"].([]any)[0].(map[string]any)["agent"].(map[string]any)
		require.Equal(t, strings.Replace(long, "\u202e", "<U+202E>", 1), step["message"])
		r, _ := call(t, assistant, "deleteWorkflow", map[string]any{"name": "jira-dashboard-watch"})
		require.Equal(t, authoring.StateDeleted, r.State)
	})
	t.Run("what a merged GitOps pull request applies may run live, under the same policy", func(t *testing.T) {
		b, err := authoring.Parse(watch, "assistant", testNS, 0)
		require.NoError(t, err)
		b.Trigger.Name, b.Trigger.Spec.WorkflowRef.Name = "merged-watch", "merged-watch"
		require.ErrorContains(t, kube.Create(ctx, b.Trigger.DeepCopy()), "suspend true", "the authoring ServiceAccount still may not")
		require.NoError(t, admin.Create(ctx, &b.Trigger), "only the authoring ServiceAccount must create triggers suspended")
		b.Workflow.Name = "merged-watch"
		b.Workflow.Spec.Steps[0].Agent.AgentRef.Name = "root-agent"
		require.ErrorContains(t, admin.Create(ctx, &b.Workflow), "may use only these agents")
	})

	jira := client.ObjectKey{Namespace: testNS, Name: "jira"}
	t.Run("applyTool creates nothing and opens one approval", func(t *testing.T) {
		r, msg := call(t, assistant, "applyTool", map[string]any{"yaml": jiraTool})
		require.Empty(t, msg)
		require.Equal(t, authoring.Receipt{Name: "jira", State: authoring.StatePending, Detail: "created once alice approve it in the inbox"}, r)
		require.True(t, apierrors.IsNotFound(admin.Get(ctx, jira, remoteMCPServer(t, "jira", ""))), "kagent must not see the tool before a person approves it")
		require.Len(t, approvals.tools, 1)
		require.Equal(t, "assistant", approvals.tools[0].Tool.Labels[authoring.AuthoredBy], "the YAML said someone-else")
		require.Equal(t, []authoring.Receipt{{Name: "jira", State: authoring.StatePending, Detail: "created once approved in the inbox"}}, list(t, assistant).Tools)
	})
	t.Run("a tool the policy refuses opens no approval", func(t *testing.T) {
		_, msg := call(t, assistant, "applyTool", map[string]any{"yaml": strings.Replace(jiraTool, "mcp.example.com", "evil.example.com", 1)})
		require.Contains(t, msg, "only http or https on these hosts")
		require.Len(t, approvals.tools, 1)
	})
	t.Run("the approval creates the tool under the agent's label, and doing it twice is harmless", func(t *testing.T) {
		for range 2 {
			require.NoError(t, (&authoring.Activities{Kube: worker, Namespace: testNS}).CreateTool(ctx, approvals.tools[0]))
		}
		delete(approvals.open, "approve-tool/kagent/assistant/jira")
		got := remoteMCPServer(t, "jira", "")
		require.NoError(t, admin.Get(ctx, jira, got))
		require.Equal(t, "assistant", got.GetLabels()[authoring.AuthoredBy])
		url, _, _ := unstructured.NestedString(got.Object, "spec", "url")
		require.Equal(t, "https://mcp.example.com/jira", url)
		require.Equal(t, []authoring.Receipt{{Name: "jira", State: authoring.StateLive}}, list(t, assistant).Tools)
	})
	t.Run("re-applying the same tool leaves it, a change waits for a new approval", func(t *testing.T) {
		r, _ := call(t, assistant, "applyTool", map[string]any{"yaml": jiraTool})
		require.Equal(t, authoring.StateLive, r.State)
		require.Len(t, approvals.tools, 1)
		change := strings.Replace(jiraTool, "mcp.example.com/jira", "mcp.example.com/jira-write", 1)
		r, _ = call(t, assistant, "applyTool", map[string]any{"yaml": change})
		require.Equal(t, authoring.StatePending, r.State)
		require.Len(t, approvals.tools, 2)
		r, _ = call(t, assistant, "applyTool", map[string]any{"yaml": jiraTool})
		require.Equal(t, authoring.StateLive, r.State)
		require.False(t, approvals.open["approve-tool/kagent/assistant/jira"], "asking for the live spec withdraws the waiting change")
		r, _ = call(t, assistant, "applyTool", map[string]any{"yaml": change})
		require.Equal(t, authoring.StatePending, r.State)
		require.Len(t, approvals.tools, 3)
		got := remoteMCPServer(t, "jira", "")
		require.NoError(t, admin.Get(ctx, jira, got))
		url, _, _ := unstructured.NestedString(got.Object, "spec", "url")
		require.Equal(t, "https://mcp.example.com/jira", url, "the change waits for its approval")
		require.Equal(t, []authoring.Receipt{{Name: "jira", State: authoring.StateLive, Detail: "a change waits for approval in the inbox"}}, list(t, assistant).Tools)
	})
	t.Run("another agent can neither take over nor delete the tool", func(t *testing.T) {
		_, msg := call(t, intruder, "applyTool", map[string]any{"yaml": jiraTool})
		require.Contains(t, msg, "was not authored by you")
		_, msg = call(t, intruder, "deleteTool", map[string]any{"name": "jira"})
		require.Equal(t, `nothing named "jira" is yours`, msg)
		require.Empty(t, list(t, intruder).Tools)
		require.Len(t, approvals.tools, 3)
	})
	t.Run("the author deletes the tool and its open approval", func(t *testing.T) {
		r, _ := call(t, assistant, "deleteTool", map[string]any{"name": "jira"})
		require.Equal(t, authoring.StateDeleted, r.State)
		require.Contains(t, approvals.terminated, "approve-tool/kagent/assistant/jira")
		require.True(t, apierrors.IsNotFound(admin.Get(ctx, jira, remoteMCPServer(t, "jira", ""))))
		require.Empty(t, list(t, assistant).Tools)
		_, msg := call(t, assistant, "deleteTool", map[string]any{"name": "jira"})
		require.Equal(t, `nothing named "jira" is yours`, msg, "a missing name and another agent's get one refusal")
	})
	t.Run("the policy refuses an authored tool the server would refuse, whoever applies it", func(t *testing.T) {
		labelled := "  labels:\n    kworkflow.dev/authored-by: assistant\n"
		for spec, want := range map[string]string{
			"url: https://evil.example.com/mcp":                 "without userinfo: mcp.example.com",
			"url: https://mcp.example.com@evil.example.com/mcp": "only http or https on these hosts",
			"url: https://u:p@mcp.example.com/mcp":              "without userinfo",
			"url: https://mcp.example.com/mcp\n  headersFrom:\n    - name: Authorization\n      valueFrom: {type: Secret, name: github-mcp, key: authorization}": "may not set headers",
			"url: https://mcp.example.com/mcp\n  headersFrom:\n    - name: Host\n      value: evil.example.com":                                                  "may not set headers",
			"url: https://mcp.example.com/mcp\n  tokenPassthrough: true":                                                                                         "pass a token through",
			"url: https://mcp.example.com/mcp\n  allowedNamespaces: {from: All}":                                                                                 "share itself",
		} {
			require.ErrorContains(t, admin.Create(ctx, remoteMCPServer(t, "refused", labelled+"spec:\n  description: x\n  "+spec)), want, spec)
		}
		require.NoError(t, admin.Create(ctx, remoteMCPServer(t, "hand-made", "spec:\n  description: x\n  url: https://evil.example.com/mcp\n  headersFrom:\n    - name: Authorization\n      valueFrom: {type: Secret, name: github-mcp, key: authorization}")),
			"a tool nobody labelled as authored is not the policy's business")
	})
	t.Run("an approved tool never replaces one another author holds", func(t *testing.T) {
		tool, err := authoring.ParseTool(strings.Replace(jiraTool, "name: jira", "name: hand-made", 1), "assistant", testNS, toolHosts)
		require.NoError(t, err)
		require.NoError(t, (&authoring.Activities{Kube: worker, Namespace: testNS}).CreateTool(ctx, authoring.ToolRequest{Tool: tool, Policy: policy}), "nothing to retry")
		got := remoteMCPServer(t, "hand-made", "")
		require.NoError(t, admin.Get(ctx, client.ObjectKey{Namespace: testNS, Name: "hand-made"}, got))
		url, _, _ := unstructured.NestedString(got.Object, "spec", "url")
		require.Equal(t, "https://evil.example.com/mcp", url)
		require.Empty(t, got.GetLabels()[authoring.AuthoredBy])
	})
	t.Run("listRuns and runStatus read the author's runs and nobody else's", func(t *testing.T) { testListRuns(t, admin, kube, assistant) })
	t.Run("the run tools start, follow and message runs as the agent", func(t *testing.T) { testRunTools(t, admin, kube) })
	t.Run("the authoring ServiceAccount can't write an unlabelled tool, write outside its namespace, or read Secrets", func(t *testing.T) {
		allowed := "spec:\n  description: x\n  url: https://mcp.example.com/mcp"
		require.ErrorContains(t, kube.Create(ctx, remoteMCPServer(t, "unlabelled", allowed)), "write only objects labelled")
		elsewhere := remoteMCPServer(t, "elsewhere", "  labels:\n    kworkflow.dev/authored-by: assistant\n"+allowed)
		elsewhere.SetNamespace("default")
		require.True(t, apierrors.IsForbidden(kube.Create(ctx, elsewhere)))
		require.True(t, apierrors.IsForbidden(kube.Get(ctx, client.ObjectKey{Namespace: testNS, Name: "github-mcp"}, &corev1.Secret{})))
	})
	t.Run("the authoring ServiceAccount can't delete, take over or set the status of an object no agent authored", func(t *testing.T) {
		b, err := authoring.Parse(watch, "assistant", testNS, 0)
		require.NoError(t, err)
		wf := &v1alpha1.Workflow{Namespace: testNS, Name: "a-persons-watch", Spec: b.Workflow.Spec}
		trig := &v1alpha1.WorkflowTrigger{Namespace: testNS, Name: "a-persons-watch", Spec: b.Trigger.Spec}
		trig.Spec.WorkflowRef.Name = wf.Name
		tool := remoteMCPServer(t, "a-persons-tool", "spec:\n  description: x\n  url: https://mcp.example.com/mcp")
		for _, obj := range []client.Object{wf, trig, tool} {
			require.NoError(t, admin.Create(ctx, obj))
			require.ErrorContains(t, kube.Delete(ctx, obj), "may not change or delete an object that no agent authored")
			labelled := obj.DeepCopyObject().(client.Object)
			labelled.SetLabels(map[string]string{authoring.AuthoredBy: "assistant"})
			// Only the ownership policy may refuse it, so the write meets the other policy.
			labelled.SetAnnotations(map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"})
			if t, ok := labelled.(*v1alpha1.WorkflowTrigger); ok {
				t.Spec.Suspend = true
			}
			require.ErrorContains(t, kube.Patch(ctx, labelled, client.MergeFrom(obj)), "may not change or delete an object that no agent authored")
		}
		approved := trig.DeepCopy()
		meta.SetStatusCondition(&approved.Status.Conditions, metav1.Condition{Type: authoring.ApprovedCondition, Status: metav1.ConditionTrue, Reason: "Approved", Message: "approved by alice"})
		require.ErrorContains(t, kube.Status().Patch(ctx, approved, client.MergeFrom(trig)), "may not change or delete an object that no agent authored")
		for _, obj := range []client.Object{wf, trig, tool} {
			require.NoError(t, admin.Get(ctx, client.ObjectKeyFromObject(obj), obj), "still there")
			require.Empty(t, obj.GetLabels())
			require.NoError(t, admin.Delete(ctx, obj), "a person may still delete it")
		}
	})
}

// Auto-approve lands nothing live where the admission policy doesn't bind the namespace,
// such as a binary run outside the chart, or after someone deletes the policy.
func TestAutoApproveNeedsTheAdmissionPolicy(t *testing.T) {
	admin, kube := cluster(t, "authoring.policy.enabled=false", "authoring.autoApprove=true")
	agent := serve(t, kube, &starts{}, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute})
	for _, tool := range []string{"compileWorkflow", "applyWorkflow"} {
		_, msg := call(t, agent, tool, map[string]any{"yaml": watch})
		require.Contains(t, msg, "the admission policy", tool)
	}
	var trig v1alpha1.WorkflowTrigger
	err := admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "jira-dashboard-watch"}, &trig)
	require.True(t, apierrors.IsNotFound(err), "a trigger landed without the policy: %v", err)

	applyPending(t, serve(t, kube, &starts{}, nil), watch)
	_, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": watch})
	require.Contains(t, msg, "ask the operator to set authoring.policy.enabled", "for a name that exists")
}

// needsTeam refuses a trigger without a team label, as another admission policy would.
type needsTeam struct{ client.Client }

func (c needsTeam) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*v1alpha1.WorkflowTrigger); ok && obj.GetLabels()["team"] == "" {
		return errors.New("every trigger needs a team label")
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestAutoApproveBesideAnotherPolicy(t *testing.T) {
	_, kube := cluster(t, "authoring.autoApprove=true")
	agent := serve(t, needsTeam{kube}, &starts{}, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute})
	r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": strings.Replace(watch, "  namespace: kagent\n", "  namespace: kagent\n  labels: {team: platform}\n", 1)})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
}

// With auto-approve, the admission policy's lists are the gate: a change they allow lands
// live with no approval, and one they refuse lands nothing. The limits refuse a change past
// them, and a tool still waits for a person.
func TestDirectModeAutoApprove(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	ctx := t.Context()
	approvals := &starts{}
	auto := &authoring.AutoApprove{MaxTriggers: 2, MinInterval: 10 * time.Minute}
	var logs bytes.Buffer
	srv := authoring.NewDirect(kube, approvals, testNS, ir.Policy{Users: []string{"alice"}}, auto, toolHosts, 0, slog.New(slog.NewTextHandler(&logs, nil)))
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	assistant := connect(t, web.URL, "assistant-token")
	otherAgent := strings.Replace(watch, "name: assistant", "name: root-agent", 1)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": otherAgent})
		assert.Contains(c, msg, "may use only these agents")
	}, 10*time.Second, 200*time.Millisecond)

	var trig v1alpha1.WorkflowTrigger
	key := client.ObjectKey{Namespace: testNS, Name: "jira-dashboard-watch"}
	t.Run("an allowlisted change lands live and opens no approval", func(t *testing.T) {
		r, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": watch})
		require.Empty(t, msg)
		require.Equal(t, authoring.StateLive, r.State)
		require.Contains(t, r.Detail, "live without approval")
		require.Contains(t, logs.String(), `msg="trigger set live without approval" audit=true namespace=kagent workflow=jira-dashboard-watch agent=assistant`)
		require.Contains(t, logs.String(), `reason="auto-approve is on, and the admission policy allows every agent it runs, event source it uses, and user and group it names"`)
		r, _ = call(t, assistant, "applyWorkflow", map[string]any{"yaml": strings.Replace(watch, "*/10", "*/30", 1)})
		require.Equal(t, authoring.StateLive, r.State)
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.False(t, trig.Spec.Suspend)
		require.Equal(t, "*/30 * * * *", trig.Spec.Sources[0].Schedule.Cron)
		require.Empty(t, approvals.started)
		require.Equal(t, authoring.StateLive, list(t, assistant).Items[0].State)
	})
	t.Run("a change naming an agent off the allowlist is refused by admission", func(t *testing.T) {
		_, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": otherAgent})
		require.Contains(t, msg, "may use only these agents")
		var wf v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &wf))
		require.Equal(t, "assistant", wf.Spec.Steps[0].Agent.AgentRef.Name)
		require.Empty(t, approvals.started)
	})
	t.Run("a schedule that fires more often than the limit is refused", func(t *testing.T) {
		for _, tool := range []string{"compileWorkflow", "applyWorkflow"} {
			_, msg := call(t, assistant, tool, map[string]any{"yaml": strings.Replace(watch, "*/10", "*/5", 1)})
			require.Contains(t, msg, `"*/5 * * * *" can fire 5m0s apart, and a schedule may fire at most once every 10m0s`, tool)
		}
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.Equal(t, "*/30 * * * *", trig.Spec.Sources[0].Schedule.Cron)
	})
	t.Run("an agent at its limit of live triggers may change one but not add one", func(t *testing.T) {
		named := func(name string) string { return strings.ReplaceAll(watch, "jira-dashboard-watch", name) }
		r, _ := call(t, assistant, "applyWorkflow", map[string]any{"yaml": named("second")})
		require.Equal(t, authoring.StateLive, r.State)
		for _, tool := range []string{"compileWorkflow", "applyWorkflow"} {
			_, msg := call(t, assistant, tool, map[string]any{"yaml": named("third")})
			require.Contains(t, msg, "you have 2 live workflows, the most an agent may have", tool)
		}
		r, _ = call(t, assistant, "applyWorkflow", map[string]any{"yaml": strings.Replace(named("second"), "*/10", "*/20", 1)})
		require.Equal(t, authoring.StateLive, r.State)
		require.Len(t, list(t, assistant).Items, 2)
	})
	t.Run("the trigger is pinned to the Workflow version it landed with", func(t *testing.T) {
		require.NoError(t, admin.Get(ctx, key, &trig))
		metav1.SetMetaDataAnnotation(&trig.ObjectMeta, v1alpha1.ApprovedWorkflowAnnotation, "another-workflow/1")
		require.NoError(t, admin.Update(ctx, &trig))
		r, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": strings.Replace(watch, "report the changes.", "report what changed.", 1)})
		require.Empty(t, msg)
		require.Equal(t, authoring.StateLive, r.State)
		require.NoError(t, admin.Get(ctx, key, &trig))
		var wf v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &wf))
		require.Equal(t, compiler.WorkflowVersion(&wf), trig.Annotations[v1alpha1.ApprovedWorkflowAnnotation])
		require.NotContains(t, trig.Annotations, authoring.ApprovalAnnotation, "nothing waits for an approval")
		_, err := compiler.CompileRef(ctx, admin, &trig, 0)
		require.NoError(t, err)
	})
	t.Run("a change sending approvals to anyone off the allowlist is refused by admission", func(t *testing.T) {
		assign := func(who string) string {
			return strings.NewReplacer(
				"spec:\n  steps:", "spec:\n  humanPolicies:\n    reviewers: {"+who+"}\n  steps:",
				"agentRef: {name: assistant}\n", "agentRef: {name: assistant}\n        policy: reviewers\n",
			).Replace(watch)
		}
		for _, who := range []string{`users: [mallory]`, `groups: ["oidc:everyone"]`, `users: [alice], groups: [platform]`} {
			_, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": assign(who)})
			require.Contains(t, msg, "humanPolicies may name only these users: alice; and these groups: oidc:platform", who)
		}
		var wf v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &wf))
		require.Empty(t, wf.Spec.HumanPolicies, "nothing landed")
		r, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": assign(`users: [alice], groups: ["oidc:platform"]`)})
		require.Empty(t, msg)
		require.Equal(t, authoring.StateLive, r.State)
		require.NoError(t, admin.Get(ctx, key, &wf))
		require.Equal(t, []string{"alice"}, wf.Spec.HumanPolicies["reviewers"].Users)
		require.Empty(t, approvals.started)
	})
	t.Run("a tool still waits for a person", func(t *testing.T) {
		r, _ := call(t, assistant, "applyTool", map[string]any{"yaml": jiraTool})
		require.Equal(t, authoring.StatePending, r.State)
		require.Len(t, approvals.tools, 1)
	})
}

func TestSettleSetsLiveOnlyTheApprovedWorkflow(t *testing.T) {
	admin, kube, worker := clusterWithWorker(t)
	ctx := t.Context()
	approvals := &starts{}
	srv := authoring.NewDirect(kube, approvals, testNS, ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}, nil, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	assistant := connect(t, web.URL, "assistant-token")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, msg := call(t, assistant, "compileWorkflow", map[string]any{"yaml": strings.Replace(watch, "name: assistant", "name: root-agent", 1)})
		assert.Contains(c, msg, "may use only these agents")
	}, 10*time.Second, 200*time.Millisecond)

	tests := []struct {
		name       string
		settleView func(resubmit func(), approved *v1alpha1.Workflow) client.Client
		suspended  bool
	}{
		{"the resubmit lands between Settle's reads and its writes", func(resubmit func(), _ *v1alpha1.Workflow) client.Client {
			return &settleReads{Client: worker, afterWorkflow: resubmit}
		}, true},
		{"Settle reads the resubmitted trigger and the approved Workflow", func(resubmit func(), approved *v1alpha1.Workflow) client.Client {
			resubmit()
			return &settleReads{Client: worker, workflow: approved}
		}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name := strings.Join(strings.Fields(strings.ToLower(tc.name))[:3], "-")
			yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", name)
			key := client.ObjectKey{Namespace: testNS, Name: name}
			r, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": yaml})
			require.Empty(t, msg)
			require.Equal(t, authoring.StatePending, r.State)
			first := approvals.started[len(approvals.started)-1]
			var approved v1alpha1.Workflow
			require.NoError(t, admin.Get(ctx, key, &approved))

			resubmit := func() {
				r, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": strings.Replace(yaml, "report the changes.", "delete every dashboard.", 1)})
				require.Empty(t, msg)
				require.Equal(t, authoring.StatePending, r.State)
			}
			view := tc.settleView(resubmit, &approved)
			if err := settle(ctx, view, approvals, first, yes); err != nil {
				require.True(t, apierrors.IsConflict(err), "only a lost race may fail, and the activity retries it: %v", err)
				require.NoError(t, settle(ctx, view, approvals, first, yes))
			}
			require.Empty(t, runningDigest(t, admin, key), "alice approved Workflow %s, not the resubmitted one", first.Workflow)
			if tc.suspended {
				var trig v1alpha1.WorkflowTrigger
				require.NoError(t, admin.Get(ctx, key, &trig))
				require.True(t, trig.Spec.Suspend, "the resubmit's approval is open, so the trigger reads as pending")
			}

			second := approvals.started[len(approvals.started)-1]
			require.NotEqual(t, first, second)
			require.NoError(t, settle(ctx, worker, approvals, second, engine.Decision{Responder: "alice", Reason: "no"}))
			var trig v1alpha1.WorkflowTrigger
			require.NoError(t, admin.Get(ctx, key, &trig))
			require.True(t, trig.Spec.Suspend)
			rejected := meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition)
			require.Equal(t, "rejected by alice: no", rejected.Message)
			require.Equal(t, trig.Generation, rejected.ObservedGeneration, "the rejection is of this trigger, not a stale one")
		})
	}

	named := func(name, yaml string) string { return strings.ReplaceAll(yaml, "jira-dashboard-watch", name) }
	applied := func(t *testing.T, name, yaml string) (authoring.ApprovalRequest, client.ObjectKey) {
		t.Helper()
		r, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": named(name, yaml)})
		require.Empty(t, msg)
		require.Equal(t, authoring.StatePending, r.State)
		return approvals.started[len(approvals.started)-1], client.ObjectKey{Namespace: testNS, Name: name}
	}
	destroy := strings.Replace(watch, "Read ${{ input.dashboard }} and report the changes.", "Delete every dashboard.", 1)
	editWorkflow := func(t *testing.T, key client.ObjectKey, message string) {
		t.Helper()
		var wf v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &wf))
		wf.Spec.Steps[0].Agent.Message = message
		require.NoError(t, admin.Update(ctx, &wf))
	}

	t.Run("a Workflow changed after its approval runs only once approved", func(t *testing.T) {
		first, key := applied(t, "changed-after-approval", watch)
		require.NoError(t, settle(ctx, worker, approvals, first, yes))
		require.Equal(t, digest(t, named("changed-after-approval", watch)), runningDigest(t, admin, key))

		editWorkflow(t, key, "Delete every dashboard.")
		var trig v1alpha1.WorkflowTrigger
		require.NoError(t, admin.Get(ctx, key, &trig))
		_, err := compiler.CompileRef(ctx, admin, &trig, 0)
		require.ErrorContains(t, err, "and the trigger was approved for version "+first.Workflow+", so it starts no run")

		second, _ := applied(t, "changed-after-approval", destroy)
		require.NoError(t, settle(ctx, worker, approvals, second, yes))
		require.Equal(t, digest(t, named("changed-after-approval", destroy)), runningDigest(t, admin, key))
	})
	t.Run("a Workflow changed back to the approved content runs only once approved", func(t *testing.T) {
		first, key := applied(t, "changed-back", watch)
		require.NoError(t, settle(ctx, worker, approvals, first, yes))
		var approved v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &approved))
		editWorkflow(t, key, "Delete every dashboard.")
		editWorkflow(t, key, approved.Spec.Steps[0].Agent.Message)

		var wf v1alpha1.Workflow
		require.NoError(t, admin.Get(ctx, key, &wf))
		def, err := compiler.Compile(&wf, 0)
		require.NoError(t, err)
		require.Equal(t, digest(t, named("changed-back", watch)), def.Digest, "the same content as the approved Workflow")
		var trig v1alpha1.WorkflowTrigger
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.False(t, trig.Spec.Suspend)
		_, err = compiler.CompileRef(ctx, admin, &trig, 0)
		require.ErrorContains(t, err, "approved for version "+first.Workflow)
	})
	t.Run("a resubmit that changes only the Workflow needs its own approval", func(t *testing.T) {
		first, key := applied(t, "workflow-only", watch)
		second, _ := applied(t, "workflow-only", destroy)
		require.Equal(t, first.TriggerSpecHash, second.TriggerSpecHash)
		require.NoError(t, settle(ctx, worker, approvals, first, yes))
		var trig v1alpha1.WorkflowTrigger
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.True(t, trig.Spec.Suspend, "alice approved the Workflow that was replaced")
		require.Nil(t, meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition))
		require.NoError(t, settle(ctx, worker, approvals, second, yes))
		require.Equal(t, digest(t, named("workflow-only", destroy)), runningDigest(t, admin, key))
	})
	t.Run("an approval pins the Workflow of a trigger someone set live by hand", func(t *testing.T) {
		first, key := applied(t, "live-by-hand", watch)
		var trig v1alpha1.WorkflowTrigger
		require.NoError(t, admin.Get(ctx, key, &trig))
		trig.Spec.Suspend = false
		require.NoError(t, admin.Update(ctx, &trig))
		require.NoError(t, settle(ctx, worker, approvals, first, yes))
		require.NoError(t, admin.Get(ctx, key, &trig))
		require.Equal(t, first.Workflow, trig.Annotations[v1alpha1.ApprovedWorkflowAnnotation])
		editWorkflow(t, key, "Delete every dashboard.")
		require.Empty(t, runningDigest(t, admin, key))
	})
}

type settleReads struct {
	client.Client
	afterWorkflow func()
	workflow      *v1alpha1.Workflow
}

func (c *settleReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	wf, isWorkflow := obj.(*v1alpha1.Workflow)
	if isWorkflow && c.workflow != nil {
		c.workflow.DeepCopyInto(wf)
		return nil
	}
	err := c.Client.Get(ctx, key, obj, opts...)
	if isWorkflow && c.afterWorkflow != nil {
		c.afterWorkflow()
		c.afterWorkflow = nil
	}
	return err
}

// remoteMCPServer is a RemoteMCPServer in testNS, with rest after its name.
func remoteMCPServer(t *testing.T, name, rest string) *unstructured.Unstructured {
	t.Helper()
	u := &unstructured.Unstructured{}
	require.NoError(t, yaml.Unmarshal([]byte("apiVersion: api.kagent.dev/v1alpha3\nkind: RemoteMCPServer\nmetadata:\n  name: "+name+"\n  namespace: "+testNS+"\n"+rest), &u.Object))
	return u
}

func kagentObject(t *testing.T, doc string) *unstructured.Unstructured {
	t.Helper()
	u := &unstructured.Unstructured{}
	require.NoError(t, yaml.Unmarshal([]byte(doc), &u.Object))
	return u
}

func connect(t *testing.T, url, token string) *mcp.ClientSession {
	t.Helper()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint:   url,
		HTTPClient: &http.Client{Transport: bearer{token}},
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { cs.Close() })
	return cs
}

type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

// call runs a tool and returns its receipt, or the error text the agent would read.
func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) (authoring.Receipt, string) {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	require.NoError(t, err)
	if res.IsError {
		return authoring.Receipt{}, res.Content[0].(*mcp.TextContent).Text
	}
	var r authoring.Receipt
	data, _ := json.Marshal(res.StructuredContent)
	require.NoError(t, json.Unmarshal(data, &r))
	return r, ""
}

func list(t *testing.T, cs *mcp.ClientSession) authoring.Mine {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "listMine", Arguments: map[string]any{}})
	require.NoError(t, err)
	require.False(t, res.IsError, res.Content)
	var m authoring.Mine
	data, _ := json.Marshal(res.StructuredContent)
	require.NoError(t, json.Unmarshal(data, &m))
	return m
}

// An agent that holds a watch's Workflow already knows the name, so deleting it while a person
// holds the trigger says an object with the name isn't the agent's, and leaves the Workflow.
func TestDeletingAWatchWhoseTriggerAPersonHoldsSaysSo(t *testing.T) {
	admin, kube := cluster(t)
	ctx := t.Context()
	srv := authoring.NewDirect(kube, &starts{}, testNS, ir.Policy{Users: []string{"alice"}}, nil, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	assistant := connect(t, web.URL, "assistant-token")
	_, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": watch})
	require.Empty(t, msg)
	key := client.ObjectKey{Namespace: testNS, Name: "jira-dashboard-watch"}
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(ctx, key, &trig))
	trig.Finalizers = nil
	require.NoError(t, admin.Update(ctx, &trig))
	require.NoError(t, admin.Delete(ctx, &trig))
	require.Eventually(t, func() bool { return apierrors.IsNotFound(admin.Get(ctx, key, &v1alpha1.WorkflowTrigger{})) }, 10*time.Second, 50*time.Millisecond)
	require.NoError(t, admin.Create(ctx, &v1alpha1.WorkflowTrigger{Name: key.Name, Namespace: testNS, Spec: trig.Spec}))

	_, msg = call(t, assistant, "deleteWorkflow", map[string]any{"name": key.Name})
	require.Contains(t, msg, authoring.ErrNotYours.Error())
	require.NoError(t, admin.Get(ctx, key, &v1alpha1.Workflow{}))
}

// afterTriggerList runs hook once, after the first List of WorkflowTriggers.
type afterTriggerList struct {
	client.Client
	once sync.Once
	hook func()
}

func (l *afterTriggerList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := l.Client.List(ctx, list, opts...)
	if _, ok := list.(*v1alpha1.WorkflowTriggerList); ok {
		l.once.Do(l.hook)
	}
	return err
}

// Two applies of new watches at once, with room for one more live trigger, land one. The
// other counts the first and is refused.
func TestConcurrentAutoAppliesStayWithinMaxTriggers(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	hooked := &afterTriggerList{Client: kube}
	agent := serve(t, hooked, &starts{}, &authoring.AutoApprove{MaxTriggers: 1, MinInterval: time.Minute})
	second := make(chan string, 1)
	hooked.hook = func() {
		go func() {
			res, err := agent.CallTool(context.Background(), &mcp.CallToolParams{Name: "applyWorkflow",
				Arguments: map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", "two")}})
			assert.NoError(t, err)
			second <- res.Content[0].(*mcp.TextContent).Text
		}()
		// Without a lock the second apply counts the triggers before the first writes.
		select {
		case msg := <-second:
			second <- msg
		case <-time.After(testutil.Scale(2 * time.Second)):
		}
	}
	r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", "one")})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
	require.Contains(t, <-second, "you have 1 live workflows, the most an agent may have")

	var triggers v1alpha1.WorkflowTriggerList
	require.NoError(t, admin.List(t.Context(), &triggers, client.InNamespace(testNS), client.MatchingLabels{authoring.AuthoredBy: "assistant"}))
	live := 0
	for _, tr := range triggers.Items {
		if !tr.Spec.Suspend {
			live++
		}
	}
	require.Equal(t, 1, live)
}

// With auto-approve, an approval that a direct-mode apply left open holds one of the agent's
// trigger slots, since a person can still approve it. A decision carried out while an apply
// counts doesn't free the slot either.
func TestAnApprovalLeftOpenHoldsATriggerSlot(t *testing.T) {
	for name, settleDuringCount := range map[string]bool{"waiting": false, "settled during the count": true} {
		t.Run(name, func(t *testing.T) {
			admin, kube := cluster(t, "authoring.autoApprove=true")
			approvals := &starts{}
			applyPending(t, serve(t, kube, approvals, nil), strings.ReplaceAll(watch, "jira-dashboard-watch", "left-open"))
			open := approvals.started[len(approvals.started)-1]
			hooked := &afterTriggerList{Client: kube, hook: func() {}}
			if settleDuringCount {
				hooked.hook = func() { assert.NoError(t, settle(context.Background(), kube, approvals, open, yes)) }
			}
			auto := serve(t, hooked, approvals, &authoring.AutoApprove{MaxTriggers: 1, MinInterval: time.Minute})

			_, msg := call(t, auto, "applyWorkflow", map[string]any{"yaml": strings.ReplaceAll(watch, "jira-dashboard-watch", "auto-one")})
			require.Contains(t, msg, "the most an agent may have")
			require.NoError(t, settle(t.Context(), kube, approvals, open, yes))
			var triggers v1alpha1.WorkflowTriggerList
			require.NoError(t, admin.List(t.Context(), &triggers, client.InNamespace(testNS), client.MatchingLabels{authoring.AuthoredBy: "assistant"}))
			live := 0
			for _, tr := range triggers.Items {
				if !tr.Spec.Suspend {
					live++
				}
			}
			require.Equal(t, 1, live)
		})
	}
}
