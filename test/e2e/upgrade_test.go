//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// TestUpgradeWithInFlightRuns is the phase 5 criterion "an upgrade with in-flight runs
// passes". It builds the worker of the last release and of this tree, and runs both as one
// Worker Deployment, as the Temporal Worker Controller would. Runs park on the old worker on
// an approval, a waitEvent, an agent step between polls, an agent step waiting on a person's
// answer to its question, and a waitEvent's timer. Then the new build becomes the current
// version, the old worker stops, and every run must finish on the new build without a
// workflow task failure, which is what a nondeterministic change gives.
// KW_E2E_PREVIOUS_REF builds another git ref as the old worker.
func TestUpgradeWithInFlightRuns(t *testing.T) {
	const deployment = "kworkflow/kworkflow-worker"

	dir := t.TempDir()
	prevRef := previousRelease(t)
	prevBin := buildRef(t, prevRef, filepath.Join(dir, "prev"))
	headBin := buildBinary(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	ns, tc := temporalNamespace(t, ctx, "kw-e2e-upgrade-")
	// Before the namespace goes, and also when a nondeterministic run never finishes.
	t.Cleanup(func() { noFailedWorkflowTasks(t, tc, ns) })

	var polled, released atomic.Bool
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		done := fakea2a.Stage{State: string(kagent.StateCompleted), Text: "done"}
		if text == "ask" {
			return []fakea2a.Stage{{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("r1", "Ship it?", "yes")}, done}
		}
		working := fakea2a.Stage{State: "TASK_STATE_WORKING", Until: func() bool {
			polled.Store(true)
			return released.Load()
		}}
		return []fakea2a.Stage{working, done}
	}

	worker := func(bin, build string) *process {
		p := &process{t: t, bin: bin, name: "worker", log: filepath.Join(t.ArtifactDir(), build+"-worker.log"),
			env:  []string{"TEMPORAL_NAMESPACE=" + ns, "TEMPORAL_DEPLOYMENT_NAME=" + deployment, "TEMPORAL_WORKER_BUILD_ID=" + build},
			args: []string{"--kagent-url", fake.URL}}
		p.start()
		t.Cleanup(p.crash)
		return p
	}
	versions := tc.WorkerDeploymentClient().GetHandle(deployment)
	setCurrent := func(build string) {
		waitFor(t, time.Minute, build+" to become the current version", func() bool {
			_, err := versions.SetCurrentVersion(ctx, client.WorkerDeploymentSetCurrentVersionOptions{BuildID: build})
			return err == nil
		})
	}

	// An older release may not log the address it listens on, so its poll shows it is up.
	prev := worker(prevBin, "prev")
	// A release from before Worker Versioning ignores the variables and polls unversioned, so
	// this upgrade is also the move from unversioned to versioned.
	prevVersioned := waitPoller(ctx, tc, prev) != ""
	if prevVersioned {
		setCurrent("prev")
	}
	t.Logf("old worker: %s, versioned %v", prevRef, prevVersioned)

	start := func(name string, step ir.Step) client.WorkflowRun {
		t.Helper()
		def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: name, Digest: "sha256:" + name, Steps: []ir.Step{step}}
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/ns/" + name, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	waitEvent := func(key string, timeout time.Duration, continueOnTimeout bool) ir.Step {
		return ir.Step{Name: "wait", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: timeout, WaitEvent: &ir.WaitEventStep{
			Source: "ci", Key: "commit", Value: key, ContinueOnTimeout: continueOnTimeout, Early: true,
		}}
	}
	eventKey := engine.MailboxKey{Namespace: "ns", Source: "ci", Key: "commit", Value: "event"}
	timerKey := engine.MailboxKey{Namespace: "ns", Source: "ci", Key: "commit", Value: "timer"}
	runs := map[string]client.WorkflowRun{
		"approval": start("approval", ir.Step{Name: "approve", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: 5 * time.Minute,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: "Ship it?"}}),
		"event": start("event", waitEvent(eventKey.Value, 5*time.Minute, false)),
		"agent": start("agent", ir.Step{Name: "review", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: 5 * time.Minute,
			Agent: &ir.AgentStep{Agent: "agent", Message: "review"}}),
		"question": start("question", ir.Step{Name: "ask", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: 5 * time.Minute,
			Agent: &ir.AgentStep{Agent: "agent", Message: "ask", Policy: &ir.Policy{Users: []string{"alice"}}}}),
		// Long enough to still be waiting when the old worker stops, which is checked below.
		"timer": start("timer", waitEvent(timerKey.Value, 45*time.Second, true)),
	}
	exists := func(id string) bool {
		_, err := tc.DescribeWorkflow(ctx, id, "")
		return err == nil
	}
	approvalTask := runs["approval"].GetID() + "/s/approve/h"
	// The question's ID ends in a hash of kagent's request, so find it among the human tasks.
	var questionTask string
	waitFor(t, time.Minute, "every run to park on the old worker", func() bool {
		list, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns,
			Query: fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = 'Running'", engine.HumanTaskWorkflowName)})
		if err != nil {
			return false
		}
		for _, exec := range list.Executions {
			if id := exec.Execution.WorkflowId; strings.HasPrefix(id, runs["question"].GetID()+"/") {
				questionTask = id
			}
		}
		return questionTask != "" && exists(approvalTask) && exists(eventKey.ID()) && exists(timerKey.ID()) && polled.Load()
	})

	worker(headBin, "head").addr("metrics")
	setCurrent("head")
	prev.stop()
	for name, run := range runs {
		desc, err := tc.DescribeWorkflow(ctx, run.GetID(), "")
		if err != nil {
			t.Fatal(err)
		}
		if status := desc.Status; status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatalf("the %s run was %s before the old worker stopped, want it still waiting", name, status)
		}
	}

	respondTask(t, ctx, tc, approvalTask, approved)
	respondTask(t, ctx, tc, questionTask, engine.Response{Responder: "alice", Answers: [][]string{{"yes"}}})
	_, err := tc.SignalWithStartWorkflow(ctx, eventKey.ID(), engine.EventSignal, engine.MailboxEvent{Event: ciEvent("e1", "success"), Retention: time.Minute},
		client.StartWorkflowOptions{ID: eventKey.ID(), TaskQueue: engine.TaskQueue}, engine.MailboxWorkflowName,
		engine.MailboxState{Namespace: eventKey.Namespace, Source: eventKey.Source, Key: eventKey.Key, Retention: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	released.Store(true)

	want := map[string]engine.StepStatus{"approval": engine.StatusSucceeded, "event": engine.StatusSucceeded, "agent": engine.StatusSucceeded, "question": engine.StatusSucceeded, "timer": engine.StatusTimedOut}
	for name, run := range runs {
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatalf("the %s run: %v", name, err)
		}
		for step, got := range res.Steps {
			if got.Status != want[name] {
				t.Errorf("the %s run's step %s is %s, want %s", name, step, got.Status, want[name])
			}
		}
		builds := workflowTaskBuilds(t, ctx, tc, run.GetID())
		t.Logf("the %s run's workflow tasks ran on builds %q", name, builds)
		if first, last := builds[0], builds[len(builds)-1]; first == "head" || last != "head" {
			t.Errorf("the %s run's workflow tasks ran on %q, want the first on the old worker and the last on head", name, builds)
		}
	}
	answers := fake.Answers()
	if len(answers) != 1 || answers[0].Payload["id"] != "r1" || !reflect.DeepEqual(answers[0].Payload["answers"], []any{map[string]any{"answer": []any{"yes"}}}) {
		t.Errorf("kagent got answers %+v, want one answering r1 with yes", answers)
	}
}

// noFailedWorkflowTasks fails the test if any execution in the namespace, children and
// mailboxes included, has a failed workflow task.
func noFailedWorkflowTasks(t *testing.T, tc client.Client, ns string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	list, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns})
	if err != nil {
		t.Fatal(err)
	}
	for _, exec := range list.Executions {
		workflowTaskBuilds(t, ctx, tc, exec.Execution.WorkflowId)
	}
	t.Logf("checked %d executions for failed workflow tasks", len(list.Executions))
}

// previousRelease is KW_E2E_PREVIOUS_REF, or the last release tag before this commit, so a
// release PR, whose tag doesn't exist yet, and the tagged release commit both get the one
// before. It needs the history and tags, which a shallow clone lacks.
func previousRelease(t *testing.T) string {
	t.Helper()
	if ref := os.Getenv("KW_E2E_PREVIOUS_REF"); ref != "" {
		return ref
	}
	out, err := exec.Command("git", "describe", "--tags", "--abbrev=0", "--match", "v*", "HEAD~1").CombinedOutput()
	if err != nil {
		t.Fatalf("find the last release: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

// buildRef builds the binary as it was at a git ref, from an exported copy of the tree.
func buildRef(t *testing.T, ref, dir string) string {
	t.Helper()
	src := filepath.Join(dir, "src")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	export := exec.Command("sh", "-c", `git archive "$1" | tar -x -C "$2"`, "sh", ref, src)
	export.Dir = "../.."
	if out, err := export.CombinedOutput(); err != nil {
		t.Fatalf("export %s: %v\n%s", ref, err, out)
	}
	bin, cmd := filepath.Join(dir, "kworkflow"), "./cmd/kworkflow"
	// shortcut: releases up to 0.21.0 keep the command in cmd/kagent-workflows; drop this once
	// the previous release is 0.22.0 or later.
	if _, err := os.Stat(filepath.Join(src, cmd)); err != nil {
		cmd = "./cmd/kagent-workflows"
	}
	if out, err := exec.Command("go", "build", "-C", src, "-o", bin, cmd).CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", ref, err, out)
	}
	return bin
}

// waitPoller waits for the worker p to poll the workflow task queue and returns the build
// ID it polls as, empty for an unversioned worker.
func waitPoller(ctx context.Context, tc client.Client, p *process) string {
	p.t.Helper()
	var build string
	p.waitFor(30*time.Second, "a worker to poll", func() bool {
		resp, err := tc.DescribeTaskQueue(ctx, engine.TaskQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW)
		if err != nil || len(resp.Pollers) == 0 {
			return false
		}
		build = resp.Pollers[0].GetDeploymentOptions().GetBuildId()
		return true
	})
	return build
}

// workflowTaskBuilds is the build ID each completed workflow task of an execution ran on,
// empty for an unversioned worker. It fails the test on any failed workflow task.
func workflowTaskBuilds(t *testing.T, ctx context.Context, tc client.Client, id string) []string {
	t.Helper()
	var builds []string
	iter := tc.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
			t.Errorf("%s: workflow task failed, %s: %s", id, failed.Cause, failed.Failure.GetMessage())
		}
		if done := event.GetWorkflowTaskCompletedEventAttributes(); done != nil {
			builds = append(builds, done.GetDeploymentVersion().GetBuildId())
		}
	}
	return builds
}
