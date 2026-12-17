//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/inbox"
	"github.com/jayaras/kagent-workflows/internal/kagent"
)

// e2eRepo is the repository the test's pull request and check suite name.
const e2eRepo = "kw-e2e/repo"

type fixture struct {
	ctx           context.Context
	kube          ctrlclient.Client
	tc            client.Client
	plat          *platform
	name, suffix  string
	wf            *v1alpha1.Workflow
	original      string
	alice, bob, m inboxClient
}

func newFixture(t *testing.T, ctx context.Context) *fixture {
	t.Helper()
	suffix := fmt.Sprint(time.Now().Unix())
	name := "e2e-" + suffix
	kube, kubeconfig := disposableCluster(t)
	plat := startPlatform(t, kubeconfig)
	f := &fixture{
		ctx: ctx, kube: kube, tc: dial(t), plat: plat, name: name, suffix: suffix,
		alice: inboxClient{t, plat.baseURL, aliceToken}, bob: inboxClient{t, plat.baseURL, bobToken}, m: inboxClient{t, plat.baseURL, malToken},
	}
	f.wf = &v1alpha1.Workflow{
		Namespace: testNS, Name: name,
		Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{
				"reviewers": {Users: []string{"alice", "bob"}, SeparationOfDuties: "excludeInitiator", Deadline: metav1.Duration{Duration: time.Hour}},
			},
			Steps: []v1alpha1.Step{
				{
					Name: "analyze",
					Agent: &v1alpha1.AgentStep{
						AgentRef: v1alpha1.LocalRef{Name: agentName},
						Message:  "Pick a database for pull request ${{ input.pr }}.",
						Data:     map[string]string{"title": "${{ input.title }}"},
						Policy:   "reviewers",
					},
				},
				{
					Name:     "approve",
					If:       "steps.analyze.output.text.contains('PostgreSQL')",
					Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "Ship PR ${{ input.pr }} with ${{ steps.analyze.output.text }}?"},
				},
				{
					Name:    "ci",
					Timeout: metav1.Duration{Duration: 5 * time.Minute},
					WaitEvent: &v1alpha1.WaitEventStep{
						SourceRef:   v1alpha1.LocalRef{Name: name},
						Correlation: v1alpha1.WaitCorrelation{Key: "commit", Value: "${{ input.repo + '@' + input.headSha }}"},
						Filter:      "event.type == 'check_suite.completed' && event.data.check_suite.conclusion == 'success'",
					},
				},
			},
			Output: map[string]string{
				"choice":     "${{ steps.analyze.output.text }}",
				"approvedBy": "${{ steps.approve.output.responder }}",
				"ciRun":      "${{ steps.ci.output.event.data.check_suite.id }}",
			},
		},
	}
	apply(t, ctx, f.kube,
		&corev1.Secret{
			Namespace: testNS, Name: name, Annotations: map[string]string{v1alpha1.SharedWithAnnotation: name},
			StringData: map[string]string{"current": webhookKey},
		},
		&v1alpha1.EventSource{
			Namespace: testNS, Name: name,
			Spec: v1alpha1.EventSourceSpec{
				Webhook: &v1alpha1.WebhookSource{
					Profile:   "github",
					SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}},
				},
				Correlation: &v1alpha1.Correlation{
					Keys: map[string]string{"commit": "${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}"},
				},
			},
		},
		f.wf,
		&v1alpha1.WorkflowTrigger{
			Namespace: testNS, Name: name,
			Spec: v1alpha1.WorkflowTriggerSpec{
				WorkflowRef: v1alpha1.LocalRef{Name: name},
				Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
				Filter:      "event.type == 'pull_request.opened'",
				Input: map[string]string{
					"pr":      "${{ event.data.number }}",
					"title":   "${{ event.data.title }}",
					"repo":    "${{ event.data.repository.full_name }}",
					"headSha": "${{ event.data.pull_request.head.sha }}",
				},
			},
		},
	)
	waitFor(t, time.Minute, "controller to publish a revision", func() bool {
		f.original = f.latestRevision()
		return f.original != ""
	})
	t.Logf("compiled revision %s", f.original)
	return f
}

func (f *fixture) latestRevision() string {
	var got v1alpha1.Workflow
	if err := f.kube.Get(f.ctx, ctrlclient.ObjectKeyFromObject(f.wf), &got); err != nil {
		return ""
	}
	return got.Status.LatestRevision
}

func assertNonMatchReported(t *testing.T, f *fixture) {
	t.Helper()
	status, body := webhook(t, f.plat.baseURL, f.name, "ignored-"+f.suffix, `{"action":"closed","number":1,"pull_request":{},"sender":{"login":"octobob"}}`)
	if status != http.StatusOK || !strings.Contains(body, "noMatch") {
		t.Fatalf("non-match: %d %s", status, body)
	}
}

func startRun(t *testing.T, f *fixture, body string) string {
	t.Helper()
	status, resp := webhook(t, f.plat.baseURL, f.name, "delivery-"+f.suffix, body)
	if status != http.StatusAccepted {
		t.Fatalf("webhook: %d %s", status, resp)
	}
	var accepted struct {
		Targets []string `json:"targets"`
	}
	if err := json.Unmarshal([]byte(resp), &accepted); err != nil || len(accepted.Targets) != 1 {
		t.Fatalf("response %s: %v", resp, err)
	}
	return accepted.Targets[0]
}

func assertDedupe(t *testing.T, f *fixture, body string) {
	t.Helper()
	status, resp := webhook(t, f.plat.baseURL, f.name, "delivery-"+f.suffix, body)
	if status != http.StatusOK || !strings.Contains(resp, "duplicate") {
		t.Fatalf("redelivery: %d %s", status, resp)
	}
}

func assertVisibleOnlyToAssignee(t *testing.T, f *fixture, question inbox.TaskItem) {
	t.Helper()
	if len(question.Questions) == 0 {
		t.Fatal("the task has no questions")
	}
	if slices.ContainsFunc(f.bob.Tasks(), func(x inbox.TaskItem) bool { return x.ID == question.ID }) {
		t.Error("the initiator must not see a task it may not answer")
	}
	if slices.ContainsFunc(f.m.Tasks(), func(x inbox.TaskItem) bool { return x.ID == question.ID }) {
		t.Error("a non-assignee must not see the task")
	}
}

// Each refusal must leave the task open, and go through real Temporal validators.
func assertRefusals(t *testing.T, f *fixture, question inbox.TaskItem) {
	t.Helper()
	refusals := []struct {
		name   string
		by     inboxClient
		answer string
		want   int
	}{
		{"non-assignee", f.m, "PostgreSQL", http.StatusForbidden},
		{"initiator under separation of duties", f.bob, "PostgreSQL", http.StatusForbidden},
		{"answer outside the choices", f.alice, "Oracle", http.StatusUnprocessableEntity},
	}
	for _, r := range refusals {
		status, body := r.by.Respond(question.ID, map[string]any{"answers": [][]string{{r.answer}}})
		if status != r.want {
			t.Errorf("%s: %d %s, want %d", r.name, status, body, r.want)
		}
	}
}

func editMidRun(t *testing.T, f *fixture) {
	t.Helper()
	var current v1alpha1.Workflow
	if err := f.kube.Get(f.ctx, ctrlclient.ObjectKeyFromObject(f.wf), &current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Steps[1].Approval.Title = "EDITED AFTER THE RUN STARTED"
	if err := f.kube.Update(f.ctx, &current); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Minute, "controller to publish the edited revision", func() bool {
		rev := f.latestRevision()
		return rev != f.original && rev != ""
	})
}

func answerQuestion(t *testing.T, f *fixture, question inbox.TaskItem) string {
	t.Helper()
	choice := "PostgreSQL"
	if offered := question.Questions[0].Choices; len(offered) > 0 && !slices.Contains(offered, choice) {
		t.Fatalf("the agent offered unexpected choices: %v", offered)
	}
	status, body := f.alice.Respond(question.ID, map[string]any{"answers": [][]string{{choice}}})
	if status != http.StatusOK {
		t.Fatalf("answer: %d %s", status, body)
	}
	return choice
}

// The run carries its own definition, so the approval shows the original title.
func assertEditInvisible(t *testing.T, approval inbox.TaskItem) {
	t.Helper()
	if strings.Contains(approval.Title, "EDITED") || !strings.Contains(approval.Title, "Ship PR 42") {
		t.Errorf("the edit reached a running workflow: %q", approval.Title)
	}
	t.Logf("approval title: %q", approval.Title)
}

func assertClosedQuestionStable(t *testing.T, f *fixture, question inbox.TaskItem, choice string) {
	t.Helper()
	// A different response to the closed question is refused and changes nothing.
	if status, body := f.alice.Respond(question.ID, map[string]any{"answers": [][]string{{"MySQL"}}}); status != http.StatusConflict {
		t.Errorf("changing an answer on a closed task: %d %s", status, body)
	}
	// An identical retry, like a client that lost the response, gets the same decision.
	status, body := f.alice.Respond(question.ID, map[string]any{"answers": [][]string{{choice}}})
	if status != http.StatusOK || !strings.Contains(body, `"responder":"alice"`) {
		t.Errorf("identical retry: %d %s", status, body)
	}
}

func assertResult(t *testing.T, f *fixture, result engine.RunResult, choice string) {
	t.Helper()
	t.Logf("run output: %v", result.Output)
	if result.Digest != f.original {
		t.Errorf("digest = %s, want the revision from when the run started: %s", result.Digest, f.original)
	}
	if !strings.Contains(fmt.Sprint(result.Output["choice"]), choice) {
		t.Errorf("output = %v", result.Output)
	}
	if result.Output["approvedBy"] != "alice" {
		t.Errorf("approvedBy = %v", result.Output["approvedBy"])
	}
	if result.Steps["ci"].Status != engine.StatusSucceeded || result.Output["ciRun"] != float64(1) {
		t.Errorf("ci = %+v, ciRun = %v", result.Steps["ci"], result.Output["ciRun"])
	}
}

// passCI posts a passing check suite on the pull request's head commit with
// send-github-check-suite.sh, after the run is already waiting for it.
func passCI(t *testing.T, f *fixture) {
	t.Helper()
	cmd := exec.Command("bash", "send-github-check-suite.sh", e2eRepo, f.suffix, f.plat.baseURL)
	cmd.Env = append(os.Environ(), "GITHUB_WEBHOOK_SECRET="+webhookKey, "CONCLUSION=success", "NAMESPACE="+testNS, "SOURCE="+f.name)
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), `"accepted"`) {
		t.Fatalf("check suite: %v\n%s", err, out)
	}
}

// Crashes must not have produced duplicate work on the real kagent task.
func assertNoDuplicateAgentWork(t *testing.T, f *fixture, result engine.RunResult) {
	t.Helper()
	taskID := fmt.Sprint(result.Steps["analyze"].Output["taskId"])
	k := &kagent.Client{BaseURL: kagentURL, UserID: kagentUser}
	task, err := k.GetTask(f.ctx, testNS, agentName, taskID)
	if err != nil {
		t.Fatalf("read kagent task: %v", err)
	}
	var fromUser int
	for _, m := range task.History {
		if m.Role == "ROLE_USER" {
			fromUser++
		}
	}
	if task.Status.State != kagent.StateCompleted || fromUser != 2 {
		t.Errorf("kagent task: state %s with %d user messages, want completed with an opening and one answer", task.Status.State, fromUser)
	}
	if task.ID != taskID {
		t.Errorf("task = %s", task.ID)
	}
}

// TestEventToAgentToHuman is the POC's central claim: a CRD-configured workflow, started
// by a signed webhook, runs a real agent, pauses for a human, survives worker crashes,
// and is unaffected by edits made while it runs.
func TestEventToAgentToHuman(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	f := newFixture(t, ctx)
	worker := f.plat.worker

	body := fmt.Sprintf(`{"action":"opened","number":42,"title":"Add storage","sender":{"login":"octobob"},`+
		`"repository":{"full_name":%q},"pull_request":{"head":{"sha":%q}}}`, e2eRepo, f.suffix)
	assertNonMatchReported(t, f)
	runID := startRun(t, f, body)
	assertDedupe(t, f, body)

	worker.crash()
	worker.start()

	question := f.alice.WaitFor(engine.KindQuestion, f.name)
	t.Logf("agent asked: %+v", question.Questions)
	assertVisibleOnlyToAssignee(t, f, question)
	assertRefusals(t, f, question)
	editMidRun(t, f)

	worker.crash()
	// The worker is down, so nothing reports the paused actor suspending; no condition to poll.
	time.Sleep(15 * time.Second)
	worker.start()
	f.alice.WaitFor(engine.KindQuestion, f.name)

	choice := answerQuestion(t, f, question)
	approval := f.alice.WaitFor(engine.KindApproval, f.name)
	assertEditInvisible(t, approval)
	assertClosedQuestionStable(t, f, question, choice)

	status, resp := f.alice.Respond(approval.ID, map[string]any{"approved": true, "reason": "looks fine"})
	if status != http.StatusOK {
		t.Fatalf("approve: %d %s", status, resp)
	}

	// The run subscribed to its commit's mailbox when it started, so CI can report now.
	workerMetrics := worker.addr("metrics")
	forwarded := map[string]string{"source": f.name, "outcome": "forwarded"}
	waitSucceeded := map[string]string{"workflow": f.name, "kind": "wait_event", "status": "succeeded"}
	correlated := metric(t, workerMetrics, "kw_correlated_events_total", forwarded)
	waits := metric(t, workerMetrics, "kw_steps_total", waitSucceeded)
	passCI(t, f)

	var result engine.RunResult
	if err := f.tc.GetWorkflow(ctx, runID, "").Get(ctx, &result); err != nil {
		t.Fatalf("run failed: %v", err)
	}
	assertResult(t, f, result, choice)
	assertNoDuplicateAgentWork(t, f, result)
	if metric(t, workerMetrics, "kw_correlated_events_total", forwarded) <= correlated ||
		metric(t, workerMetrics, "kw_steps_total", waitSucceeded) <= waits {
		t.Error("kw_correlated_events_total and kw_steps_total{kind=\"wait_event\"} did not move")
	}

	recordHistory(t, ctx, f.tc, runID, "workflow_run_v1")
	recordHistory(t, ctx, f.tc, runID+"/s/analyze/a1", "agent_step_v1")
	recordHistory(t, ctx, f.tc, question.ID, "human_task_question_v1")
	recordHistory(t, ctx, f.tc, approval.ID, "human_task_approval_v1")
}
