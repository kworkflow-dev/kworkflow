package engine_test

import (
	"testing"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

func growth(t *testing.T, name string, labels map[string]string) func() float64 {
	t.Helper()
	before := metricstest.Value(t, name, labels)
	return func() float64 { return metricstest.Value(t, name, labels) - before }
}

// wantCount waits for a count, because a worker counts just after Temporal has the workflow task's result, and the
// caller can see that result first. It doesn't see a second count that comes later. A test that looks for one stops
// its worker first, with a WorkerStopTimeout, and then reads the count.
func wantCount(t *testing.T, what string, got func() float64, want float64) {
	t.Helper()
	for deadline := time.Now().Add(testutil.Scale(5 * time.Second)); got() < want && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if n := got(); n != want {
		t.Errorf("counted %v %s, want %v", n, what, want)
	}
}

func TestCompletedRunCountsItselfAndEachStep(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: `{"risk":"low"}`}))
	env := newEnv(t, fake)
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	skipped := agentStep("skipped", "never")
	skipped.If = "steps.first.output.data.risk == 'high'"
	runs := growth(t, "kw_runs_total", map[string]string{"namespace": "ns", "workflow": "wf", "status": "completed"})
	allSteps := growth(t, "kw_steps_total", nil)
	steps := map[string]func() float64{}
	for _, step := range []struct{ name, kind, status string }{
		{"first", "agent", "succeeded"},
		{"skipped", "agent", "skipped"},
		{"ok", "approval", "succeeded"},
	} {
		steps[step.name] = growth(t, "kw_steps_total", map[string]string{"namespace": "ns", "workflow": "wf", "step": step.name, "kind": step.kind, "status": step.status})
	}
	if _, err := run(t, env, definition(agentStep("first", "go"), skipped, approvalStep(false)), map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	if n := runs(); n != 1 {
		t.Errorf("kw_runs_total completed = %v", n)
	}
	for name, count := range steps {
		if n := count(); n != 1 {
			t.Errorf("kw_steps_total for %s = %v", name, n)
		}
	}
	if n := allSteps(); n != 3 {
		t.Errorf("kw_steps_total grew by %v, want 3", n)
	}
}

func TestFailedAndTimedOutStepsAreCounted(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: failed})))
		runs := growth(t, "kw_runs_total", map[string]string{"status": "failed"})
		steps := growth(t, "kw_steps_total", map[string]string{"step": "a", "status": "failed"})
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err == nil {
			t.Fatal("expected failure")
		}
		if runs() != 1 || steps() != 1 {
			t.Errorf("failed runs = %v, failed steps = %v", runs(), steps())
		}
	})
	t.Run("timed out", func(t *testing.T) {
		env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: working})))
		steps := growth(t, "kw_steps_total", map[string]string{"step": "a", "status": "timed_out"})
		step := agentStep("a", "go")
		step.Timeout = 10 * time.Minute
		if _, err := run(t, env, definition(step), nil); engine.ErrorType(err) != engine.ErrTimedOut {
			t.Fatalf("error = %v", err)
		}
		if n := steps(); n != 1 {
			t.Errorf("timed out steps = %v", n)
		}
	})
}

// KworkflowRunsFailing fires on the status failed, and a rejection isn't a failure.
func TestARejectedRunIsNotCountedAsFailed(t *testing.T) {
	env := newEnv(t, nil)
	failed := growth(t, "kw_runs_total", map[string]string{"status": "failed"})
	rejected := growth(t, "kw_runs_total", map[string]string{"status": "rejected"})
	decide(env, engine.Decision{Responder: "alice"})
	if _, err := run(t, env, definition(approvalStep(false)), map[string]any{"v": "1"}); engine.ErrorType(err) != engine.ErrRejected {
		t.Fatalf("error = %v", err)
	}
	if failed() != 0 || rejected() != 1 {
		t.Errorf("failed = %v, rejected = %v", failed(), rejected())
	}
}

func TestHumanTaskDecisionsAreCounted(t *testing.T) {
	t.Run("approved", func(t *testing.T) {
		in := question()
		in.Kind, in.Questions, in.Policy.ExcludeInitiator = engine.KindApproval, nil, false
		env := newEnv(t, nil)
		approved := growth(t, "kw_human_tasks_total", map[string]string{"namespace": "ns", "workflow": "wf", "step": "s", "kind": "approval", "decision": "approved"})
		respond(env, time.Minute, engine.Response{Responder: "alice", Approved: true})
		env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
		if n := approved(); n != 1 {
			t.Errorf("approved = %v", n)
		}
	})
	t.Run("timed out", func(t *testing.T) {
		env := newEnv(t, nil)
		timedOut := growth(t, "kw_human_tasks_total", map[string]string{"kind": "question", "decision": "timed_out"})
		env.ExecuteWorkflow(engine.HumanTaskWorkflowName, question())
		if n := timedOut(); n != 1 {
			t.Errorf("timed out = %v", n)
		}
	})
}

func TestKagentCallsAreCountedByReason(t *testing.T) {
	fake, a, ref := setup(t, fakea2a.Stage{State: completed, Text: "done"})
	ok := growth(t, "kw_kagent_calls_total", map[string]string{"method": "GetTask", "reason": "ok"})
	lost := growth(t, "kw_kagent_calls_total", map[string]string{"method": "GetTask", "reason": "TASK_NOT_FOUND"})
	env := activityEnv(a)
	in := engine.AwaitTaskInput{Namespace: "n", Agent: "a", TaskID: ref.TaskID}
	if _, err := env.ExecuteActivity(a.AwaitTask, in); err != nil {
		t.Fatal(err)
	}
	fake.LoseTasks = true
	if _, err := env.ExecuteActivity(a.AwaitTask, in); engine.ErrorType(err) != engine.ErrSessionLost {
		t.Fatalf("error = %v", err)
	}
	if ok() != 1 || lost() != 1 {
		t.Errorf("GetTask ok = %v, not found = %v", ok(), lost())
	}
}
