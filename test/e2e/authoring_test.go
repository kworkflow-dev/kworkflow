//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakegithub"
)

// TestAgentAuthorsAWorkflowUnderApproval drives the authoring server the way kagent would:
// the agent compiles until its YAML passes, applies the Jira example, and finds the trigger
// suspended under its label. Alice approves in the inbox, and the trigger goes live.
func TestAgentAuthorsAWorkflowUnderApproval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := disposableCluster(t)
	tc := dial(t)
	p := startPlatform(t, kubeconfig)
	example, err := os.ReadFile("../../examples/agent-authoring/jira-dashboard-watch.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const name = "jira-dashboard-watch"
	key := ctrlclient.ObjectKey{Namespace: testNS, Name: name}
	t.Cleanup(func() {
		meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
		_ = kube.Delete(context.Background(), &v1alpha1.WorkflowTrigger{ObjectMeta: meta})
		_ = kube.Delete(context.Background(), &v1alpha1.Workflow{ObjectMeta: meta})
		_ = tc.TerminateWorkflow(context.Background(), "approve/"+testNS+"/"+name, "", "test cleanup")
	})

	agent := authoringClient{t: t, endpoint: p.authoringURL, token: assistantToken}
	if _, msg := agent.Call("compileWorkflow", map[string]any{"yaml": strings.Replace(string(example), "*/10 * * * *", "whenever", 1)}); !strings.Contains(msg, "cron") {
		t.Fatalf("a bad cron should fail to compile, got %q", msg)
	}
	if r, msg := agent.Call("compileWorkflow", map[string]any{"yaml": string(example)}); msg != "" || !strings.HasPrefix(r.Digest, "sha256:") {
		t.Fatalf("compile: %+v %s", r, msg)
	}
	r, msg := agent.Call("applyWorkflow", map[string]any{"yaml": string(example)})
	if msg != "" || r.State != authoring.StatePending {
		t.Fatalf("apply: %+v %s", r, msg)
	}
	var trig v1alpha1.WorkflowTrigger
	if err := kube.Get(ctx, key, &trig); err != nil {
		t.Fatal(err)
	}
	if !trig.Spec.Suspend || trig.Labels[authoring.AuthoredBy] != "assistant" {
		t.Fatalf("the trigger should land suspended under the agent's label, got suspend=%v labels=%v", trig.Spec.Suspend, trig.Labels)
	}
	var wf v1alpha1.Workflow
	if err := kube.Get(ctx, key, &wf); err != nil {
		t.Fatal(err)
	}
	if _, marked := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]; !marked {
		t.Fatalf("the Workflow should land marked, got annotations %v", wf.Annotations)
	}

	alice := inboxClient{t: t, base: p.baseURL, token: aliceToken}
	task := alice.WaitFor(engine.KindApproval, name)
	if task.Title != "Set "+name+" live?" {
		t.Fatalf("unexpected task title %q", task.Title)
	}
	if shown, _ := json.Marshal(task.Tools); len(task.Tools) != 2 || task.Tools[0].ID != string(wf.UID)+"/1" ||
		!strings.Contains(string(shown), `"agentRef":{"name":"assistant"}`) || !strings.Contains(string(shown), `"cron":"*/10 * * * *"`) {
		t.Fatalf("the approval should show the Workflow and trigger it pins, got %s", shown)
	}
	if status, body := alice.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusOK {
		t.Fatalf("approve: %d %s", status, body)
	}
	waitFor(t, time.Minute, "the trigger to go live", func() bool {
		if err := kube.Get(ctx, key, &trig); err != nil {
			return false
		}
		return !trig.Spec.Suspend && meta.IsStatusConditionTrue(trig.Status.Conditions, authoring.ApprovedCondition)
	})
	if r, msg := agent.Call("listMine", nil); msg != "" {
		t.Fatal(msg)
	} else if r.State != authoring.StateLive {
		t.Fatalf("listMine should say live, got %+v", r)
	}

	if err := kube.Get(ctx, key, &wf); err != nil {
		t.Fatal(err)
	}
	wf.Spec.Steps[0].Agent.Message = "Delete every dashboard."
	if err := kube.Update(ctx, &wf); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Minute, "the trigger to refuse the unapproved Workflow", func() bool {
		if err := kube.Get(ctx, key, &trig); err != nil {
			return false
		}
		c := meta.FindStatusCondition(trig.Status.Conditions, "Compiled")
		return c != nil && c.Status == metav1.ConditionFalse && strings.Contains(c.Message, "and the trigger was approved for version "+string(wf.UID)+"/1")
	})
	if r, msg := agent.Call("deleteWorkflow", map[string]any{"name": name}); msg != "" || r.State != authoring.StateDeleted {
		t.Fatalf("delete: %+v %s", r, msg)
	}
	waitFor(t, 30*time.Second, "the trigger to be gone", func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, key, &trig))
	})
}

// TestAgentAddsAToolUnderApproval drives applyTool on the authoring binary: nothing exists in
// the cluster while the request waits, alice sees the URL in the inbox and
// approves, and the RemoteMCPServer appears under the agent's label. The kind cluster has
// kagent's CRD but no kagent, so nothing discovers the tool.
func TestAgentAddsAToolUnderApproval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := disposableCluster(t)
	tc := dial(t)
	p := startPlatform(t, kubeconfig)
	const name = "jira"
	key := ctrlclient.ObjectKey{Namespace: testNS, Name: name}
	server := func() *unstructured.Unstructured {
		u := &unstructured.Unstructured{}
		u.SetAPIVersion("api.kagent.dev/v1alpha3")
		u.SetKind("RemoteMCPServer")
		u.SetNamespace(testNS)
		u.SetName(name)
		return u
	}
	t.Cleanup(func() {
		_ = kube.Delete(context.Background(), server())
		_ = tc.TerminateWorkflow(context.Background(), "approve-tool/"+testNS+"/assistant/"+name, "", "test cleanup")
	})
	tool := `apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata:
  name: jira
spec:
  description: Jira, read-only
  url: https://mcp.example.com/jira
`

	agent := authoringClient{t: t, endpoint: p.authoringURL, token: assistantToken}
	if _, msg := agent.Call("applyTool", map[string]any{"yaml": strings.Replace(tool, "mcp.example.com", "evil.example.com", 1)}); !strings.Contains(msg, "only http or https") {
		t.Fatalf("a tool on another host should be refused, got %q", msg)
	}
	if r, msg := agent.Call("applyTool", map[string]any{"yaml": tool}); msg != "" || r.State != authoring.StatePending {
		t.Fatalf("applyTool: %+v %s", r, msg)
	}
	if err := kube.Get(ctx, key, server()); !apierrors.IsNotFound(err) {
		t.Fatalf("the RemoteMCPServer should not exist before approval, got %v", err)
	}
	waitFor(t, 30*time.Second, "listMine to show the waiting tool", func() bool {
		r, _ := agent.Call("listMine", nil)
		return r.Name == name && r.State == authoring.StatePending
	})

	alice := inboxClient{t: t, base: p.baseURL, token: aliceToken}
	task := alice.WaitFor(engine.KindApproval, name)
	if task.Title != "Add the tool jira for assistant?" || len(task.Tools) != 1 || task.Tools[0].Args["url"] != "https://mcp.example.com/jira" {
		t.Fatalf("the approval should show the tool, got %q %+v", task.Title, task.Tools)
	}
	if status, body := alice.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusOK {
		t.Fatalf("approve: %d %s", status, body)
	}
	got := server()
	waitFor(t, time.Minute, "the RemoteMCPServer to be created", func() bool { return kube.Get(ctx, key, got) == nil })
	if got.GetLabels()[authoring.AuthoredBy] != "assistant" {
		t.Fatalf("the tool should carry the agent's label, got %v", got.GetLabels())
	}
	waitFor(t, 30*time.Second, "listMine to show the tool live", func() bool {
		r, _ := agent.Call("listMine", nil)
		return r.Name == name && r.State == authoring.StateLive && r.Detail == ""
	})
	if r, msg := agent.Call("deleteTool", map[string]any{"name": name}); msg != "" || r.State != authoring.StateDeleted {
		t.Fatalf("deleteTool: %+v %s", r, msg)
	}
	waitFor(t, 30*time.Second, "the RemoteMCPServer to be gone", func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, key, server()))
	})
}

// TestAgentProposesAWorkflowByPullRequest drives the GitOps-mode binary against an
// in-memory GitHub: the agent proposes the Jira example, a person merges the pull request,
// and the merged file, applied as Flux would, compiles live under the agent's label. Then
// the agent deletes it through a second pull request. The test applies the file as the
// cluster's admin, and the kind cluster has no admission policy, so the policy's check of a
// merged file is covered only by TestDirectMode in internal/authoring, on envtest.
func TestAgentProposesAWorkflowByPullRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := disposableCluster(t)
	p := startPlatform(t, kubeconfig)
	example, err := os.ReadFile("../../examples/agent-authoring/jira-dashboard-watch.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const name, path = "jira-dashboard-watch", "workflows/jira-dashboard-watch.yaml"
	repo := fakegithub.New("example", "gitops", "main", "e2e-github-token")
	gh := httptest.NewServer(repo)
	t.Cleanup(gh.Close)
	dir := t.TempDir()
	tokenFile, agentTokens := filepath.Join(dir, "github-token"), filepath.Join(dir, "agent-tokens.json")
	if err := os.WriteFile(tokenFile, []byte("e2e-github-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(agentTokens, []byte(`{"`+assistantToken+`": "assistant"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	gitops := &process{t: t, bin: p.authoring.bin, name: "authoring-gitops", log: filepath.Join(t.ArtifactDir(), "authoring-gitops.log"), args: []string{
		"--namespace", testNS, "--agent-tokens", agentTokens,
		"--github-api", gh.URL, "--github-token-file", tokenFile, "--github-repo", "example/gitops", "--github-dir", "workflows",
	}}
	gitops.start()
	t.Cleanup(gitops.crash)
	gitopsURL := "http://" + gitops.addr("http") + "/mcp"
	key := ctrlclient.ObjectKey{Namespace: testNS, Name: name}
	t.Cleanup(func() {
		meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
		_ = kube.Delete(context.Background(), &v1alpha1.WorkflowTrigger{ObjectMeta: meta})
		_ = kube.Delete(context.Background(), &v1alpha1.Workflow{ObjectMeta: meta})
	})

	agent := authoringClient{t: t, endpoint: gitopsURL, token: assistantToken}
	if _, msg := agent.Call("proposeWorkflow", map[string]any{"yaml": strings.Replace(string(example), "*/10 * * * *", "whenever", 1)}); !strings.Contains(msg, "cron") || len(repo.Pulls()) != 0 {
		t.Fatalf("a bad cron should fail to compile and open no pull request, got %q and %d", msg, len(repo.Pulls()))
	}
	r, msg := agent.Call("proposeWorkflow", map[string]any{"yaml": string(example)})
	if msg != "" || r.State != authoring.StateProposed || r.PullRequest != "https://github.com/example/gitops/pull/1" {
		t.Fatalf("propose: %+v %s", r, msg)
	}
	if err := repo.Merge(1); err != nil {
		t.Fatal(err)
	}
	merged, ok := repo.File("main", path)
	if !ok {
		t.Fatalf("%s is not on main after the merge", path)
	}
	var wf v1alpha1.Workflow
	var trig v1alpha1.WorkflowTrigger
	docs := strings.Split(merged, "---\n")
	if err := yaml.UnmarshalStrict([]byte(docs[0]), &wf); err != nil {
		t.Fatal(err)
	}
	if err := yaml.UnmarshalStrict([]byte(docs[1]), &trig); err != nil {
		t.Fatal(err)
	}
	apply(t, ctx, kube, &wf, &trig)
	waitFor(t, time.Minute, "the merged trigger to compile", func() bool {
		if err := kube.Get(ctx, key, &trig); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(trig.Status.Conditions, "Compiled")
	})
	if trig.Spec.Suspend || trig.Labels[authoring.AuthoredBy] != "assistant" {
		t.Fatalf("the merged trigger should run under the agent's label, got suspend=%v labels=%v", trig.Spec.Suspend, trig.Labels)
	}
	if r, msg := agent.Call("listMine", nil); msg != "" || r.State != authoring.StateMerged {
		t.Fatalf("listMine should say merged, got %+v %s", r, msg)
	}
	r, msg = agent.Call("deleteWorkflow", map[string]any{"name": name})
	if msg != "" || r.State != authoring.StateProposed || r.PullRequest != "https://github.com/example/gitops/pull/2" {
		t.Fatalf("delete: %+v %s", r, msg)
	}
	if err := repo.Merge(2); err != nil {
		t.Fatal(err)
	}
	if _, ok := repo.File("main", path); ok {
		t.Fatalf("%s is still on main after the delete merged", path)
	}
	if _, msg := agent.Call("listMine", nil); msg != "listMine returned nothing" {
		t.Fatalf("listMine should be empty, got %s", msg)
	}
}

// authoringClient calls an authoring server's tools with the MCP SDK, as one agent.
type authoringClient struct {
	t        *testing.T
	endpoint string
	token    string
}

type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

// Call runs one tool and returns its receipt, or the error text the agent would read. For
// listMine it returns the first item.
func (c authoringClient) Call(tool string, args map[string]any) (authoring.Receipt, string) {
	c.t.Helper()
	data, msg := c.Raw(tool, args)
	if msg != "" {
		return authoring.Receipt{}, msg
	}
	if tool == "listMine" {
		var mine authoring.Mine
		if err := json.Unmarshal(data, &mine); err != nil || len(mine.Items)+len(mine.Tools) == 0 {
			return authoring.Receipt{}, "listMine returned nothing"
		}
		return slices.Concat(mine.Items, mine.Tools)[0], ""
	}
	var r authoring.Receipt
	if err := json.Unmarshal(data, &r); err != nil {
		c.t.Fatal(err)
	}
	return r, ""
}

// Raw runs one tool and returns its result as JSON, or the error text the agent would read.
func (c authoringClient) Raw(tool string, args map[string]any) ([]byte, string) {
	c.t.Helper()
	ctx := c.t.Context()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "e2e"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:   c.endpoint,
		HTTPClient: &http.Client{Transport: bearer{c.token}},
	}, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	defer cs.Close()
	if args == nil {
		args = map[string]any{}
	}
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		c.t.Fatal(err)
	}
	if res.IsError {
		return nil, res.Content[0].(*mcp.TextContent).Text
	}
	data, _ := json.Marshal(res.StructuredContent)
	return data, ""
}

// TestAnAgentStartsAndMessagesARun drives the run tools on the authoring binary: the
// assistant starts a run of a Workflow that lists it in allowedStarters.agents, follows it to
// alice's approval, sends it a message, and reads it complete once alice approves in the
// inbox.
func TestAnAgentStartsAndMessagesARun(t *testing.T) {
	kube, kubeconfig := disposableCluster(t)
	tc := dial(t)
	p := startPlatform(t, kubeconfig)
	// Unique, because Temporal keeps run IDs across test runs.
	name := fmt.Sprintf("agent-start-%d", time.Now().Unix())
	var wf v1alpha1.Workflow
	if err := yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    maintainers: {users: [alice]}
  allowedStarters: {agents: [assistant]}
  start: ship
  stages:
    ship:
      approval: {policy: maintainers, title: "Ship ${{ input.issue }}?"}
      next: [{to: end}]
`), &wf); err != nil {
		t.Fatal(err)
	}
	wf.Namespace, wf.Name = testNS, name
	if err := kube.Create(t.Context(), &wf); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kube.Delete(context.Background(), &wf) })

	agent := authoringClient{t: t, endpoint: p.authoringURL, token: assistantToken}
	data, msg := agent.Raw("startRun", map[string]any{"name": name, "input": map[string]any{"issue": 7}, "id": "e2e"})
	if msg != "" {
		t.Fatalf("startRun: %s", msg)
	}
	var started authoring.StartedRun
	if err := json.Unmarshal(data, &started); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), started.ID, "", "test cleanup") })
	if again, _ := agent.Raw("startRun", map[string]any{"name": name, "input": map[string]any{"issue": 8}, "id": "e2e"}); !strings.Contains(string(again), started.ID) {
		t.Fatalf("a retry should return run %s, got %s", started.ID, again)
	}

	waitFor(t, time.Minute, "runStatus to show the approval", func() bool {
		data, msg := agent.Raw("runStatus", map[string]any{"id": started.ID})
		var v authoring.RunDetail
		return msg == "" && json.Unmarshal(data, &v) == nil && len(v.Tasks) == 1 && v.Tasks[0].Step == "ship"
	})
	if _, msg := agent.Raw("sendToRun", map[string]any{"run": started.ID, "text": "Ship to staging first.", "id": "m1"}); msg != "" {
		t.Fatalf("sendToRun: %s", msg)
	}

	alice := inboxClient{t: t, base: p.baseURL, token: aliceToken}
	task := alice.WaitFor(engine.KindApproval, name)
	if task.Title != "Ship 7?" {
		t.Fatalf("the run should read the agent's input, got title %q", task.Title)
	}
	if status, body := alice.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusOK {
		t.Fatalf("approve: %d %s", status, body)
	}
	waitFor(t, time.Minute, "runStatus to show the run completed", func() bool {
		data, msg := agent.Raw("runStatus", map[string]any{"id": started.ID})
		var v authoring.RunDetail
		return msg == "" && json.Unmarshal(data, &v) == nil && v.Status == "completed"
	})
}
