package engine_test

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

func (c liveTemporal) startWorkflowsOnly(queue string) worker.Worker {
	c.t.Helper()
	w := worker.New(c.Client, queue, worker.Options{LocalActivityWorkerOnly: true})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	return w
}

func (c liveTemporal) startActivitiesOnly(queue string, fake *fakea2a.Server) {
	c.t.Helper()
	w := worker.New(c.Client, queue, worker.Options{DisableWorkflowWorker: true})
	w.RegisterActivity(&engine.Activities{Temporal: c.Client, Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}})
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(w.Stop)
}

func (c liveTemporal) awaitEvent(id string, types ...enumspb.EventType) {
	c.t.Helper()
	eventually(c.t, types[0].String(), func() bool {
		for _, e := range c.history(id).Events {
			if slices.Contains(types, e.EventType) {
				return true
			}
		}
		return false
	})
}

func (c liveTemporal) wantCanceled(run client.WorkflowRun) {
	c.t.Helper()
	err := run.Get(c.t.Context(), nil)
	d, derr := c.DescribeWorkflow(c.t.Context(), run.GetID(), run.GetRunID())
	if derr != nil {
		c.t.Fatal(derr)
	}
	if !temporal.IsCanceledError(err) || d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
		c.t.Errorf("%s ended %s with %v, want canceled", run.GetID(), d.Status, err)
	}
}

// kagent creates a task, loses the reply, and answers 502 until the step's timeout ends the
// opening. The run is cancelled in between.
func TestCancellingARunDuringAnOpeningIsNotATimeout(t *testing.T) {
	t.Parallel()
	c := dialTemporal(t)
	fake := fakea2a.New(always(fakea2a.Stage{State: working}))
	t.Cleanup(fake.Close)
	gateway := fake.Config.Handler
	var up atomic.Bool
	onSend(fake, func(n int32, w http.ResponseWriter, r *http.Request) bool {
		if up.Load() {
			return false
		}
		if n == 1 {
			gateway.ServeHTTP(httptest.NewRecorder(), r)
		}
		w.WriteHeader(http.StatusBadGateway)
		return true
	})
	queue := testutil.Queue(t)
	c.startAgentWorker(queue, fake)
	step := agentStep("review", "go")
	step.Timeout = testutil.Scale(6 * time.Second)
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "run/" + queue, TaskQueue: queue}, engine.RunWorkflowName,
		engine.RunInput{Definition: definition(step)})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first send", func() bool { return len(fake.Opens()) == 1 })
	if err := c.CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
		t.Fatal(err)
	}
	c.awaitEvent(run.GetID()+"/s/review/a1", enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT)
	up.Store(true)
	c.wantCanceled(run)
	if opens, cancels := len(fake.Opens()), fake.Cancels(); opens != 1 || !slices.Equal(cancels, []string{"task-0"}) {
		t.Errorf("kagent created %d tasks and cancelled %v, want 1 and task-0", opens, cancels)
	}
}

// The step's timeout and the cancel both land while no worker runs the workflow, so it sees
// them in one workflow task. opened counts the agent tasks the step created and must cancel.
func TestACancelInTheSameTaskAsAStepsTimeoutWins(t *testing.T) {
	t.Parallel()
	timeout := testutil.Scale(8 * time.Second)
	wait := waitStep("${{ input.sha }}", "")
	wait.Timeout = timeout
	waitContinue := waitStep("${{ input.sha }}", "")
	waitContinue.Timeout = timeout
	waitContinue.WaitEvent.ContinueOnTimeout = true
	step := engine.AgentStepInput{Namespace: "ns", Workflow: "wf", Step: "a", Agent: "agent", Message: "go", Timeout: timeout}
	for _, tt := range []struct {
		name, workflow string
		input          any
		// during is what the step waits for when its worker stops.
		during string
		opened int
	}{
		{"wait", engine.RunWorkflowName, engine.RunInput{Definition: definition(wait)}, "timer", 0},
		{"wait with onTimeout continue", engine.RunWorkflowName, engine.RunInput{Definition: definition(waitContinue)}, "timer", 0},
		{"agent step before its opening", engine.AgentStepWorkflowName, step, "PinOpening", 0},
		{"agent step after its opening", engine.AgentStepWorkflowName, step, "SendOpening", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := dialTemporal(t)
			if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
				t.Fatal(err)
			}
			fake := fakea2a.New(always(fakea2a.Stage{State: working}))
			t.Cleanup(fake.Close)
			sent, down := make(chan struct{}), make(chan struct{})
			onSend(fake, func(n int32, _ http.ResponseWriter, _ *http.Request) bool {
				if n == 1 {
					close(sent)
				}
				<-down
				return false
			})
			queue := testutil.Queue(t)
			if in, ok := tt.input.(engine.RunInput); ok {
				in.Input = map[string]any{"sha": queue}
				tt.input = in
			}
			workflows := c.startWorkflowsOnly(queue)
			if tt.during != "PinOpening" {
				c.startActivitiesOnly(queue, fake)
			}
			start := time.Now()
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "cancel/" + queue, TaskQueue: queue}, tt.workflow, tt.input)
			if err != nil {
				t.Fatal(err)
			}
			switch tt.during {
			case "timer":
				c.awaitTimer(run.GetID(), timeout)
			case "PinOpening":
				c.awaitEvent(run.GetID(), enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
			case "SendOpening":
				<-sent
			}
			workflows.Stop()
			close(down)
			if tt.during == "PinOpening" {
				c.startActivitiesOnly(queue, fake)
			}
			if tt.during == "timer" {
				c.awaitEvent(run.GetID(), enumspb.EVENT_TYPE_TIMER_FIRED)
			} else {
				eventually(t, tt.during+" to end", func() bool {
					d, err := c.DescribeWorkflow(t.Context(), run.GetID(), run.GetRunID())
					return err == nil && len(d.RawResponse.GetPendingActivities()) == 0
				})
			}
			if err := c.CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Until(start.Add(timeout + time.Second)))
			t.Cleanup(c.startWorkflowsOnly(queue).Stop)
			c.wantCanceled(run)
			if opens, cancels := len(fake.Opens()), len(fake.Cancels()); opens != tt.opened || cancels != tt.opened {
				t.Errorf("kagent created %d tasks and cancelled %d, want %d of each", opens, cancels, tt.opened)
			}
		})
	}
}
