package engine_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// withoutRuns leaves out the run workflow, so a run's steps can end while the run waits for
// a worker.
type withoutRuns struct{ worker.Worker }

func (w withoutRuns) RegisterWorkflowWithOptions(f any, o workflow.RegisterOptions) {
	if o.Name != engine.RunWorkflowName {
		w.Worker.RegisterWorkflowWithOptions(f, o)
	}
}

func (c liveTemporal) startWorkflowsOnly(queue string, runs bool) (stop func()) {
	c.t.Helper()
	w := testutil.Worker(c.Client, queue, worker.Options{LocalActivityWorkerOnly: true, WorkerStopTimeout: testutil.Scale(10 * time.Second)})
	var reg engine.Registry = w
	if !runs {
		reg = withoutRuns{w}
	}
	engine.Register(reg, &engine.Activities{}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	stop = sync.OnceFunc(w.Stop)
	c.t.Cleanup(stop)
	return stop
}

func (c liveTemporal) startActivitiesOnly(queue string, fake *fakea2a.Server) {
	c.t.Helper()
	w := testutil.Worker(c.Client, queue, worker.Options{DisableWorkflowWorker: true})
	w.RegisterActivity(&engine.Activities{Temporal: c.Client, Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}})
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(w.Stop)
}

func (c liveTemporal) awaitEvent(id string, types ...enumspb.EventType) {
	c.t.Helper()
	eventually(c.t, id+" to record "+types[0].String(), func() bool {
		for _, e := range c.history(id).Events {
			if slices.Contains(types, e.EventType) {
				return true
			}
		}
		return false
	})
}

// When a case cancels its run. In the first three, the step ends while no worker runs the
// run's workflow, so the run sees the cancel and the step's end in one workflow task.
const (
	never     = "never"
	beforeEnd = "before the step ends"
	afterEnd  = "after the step ends"
	inOpening = "while the opening retries"
	inCleanup = "while the step cancels its task"
	stepOnly  = "never, but its agent step is while the opening retries"
)

// Alice approves, and the notification is still being sent when the fan-out times out or the
// run is cancelled. Her decision stands, and nothing starts because of it.
func TestADecisionStandsWhenItsTaskIsCancelled(t *testing.T) {
	t.Parallel()
	timeout := testutil.Scale(8 * time.Second)
	after := agentStep("after", "go")
	each := func(body ...ir.Step) ir.Definition {
		step := forEachStep(1, true, body...)
		step.Timeout = timeout
		return definition(step)
	}
	checks := parallelStep(true, []ir.Step{approvalStep(false)})
	checks.Timeout = timeout
	for _, tt := range []struct {
		name   string
		def    ir.Definition
		task   string
		cancel bool
		opens  int
		check  func(t *testing.T, res *runResult)
	}{
		{"an approval in a forEach", each(approvalStep(false)), "/s/each/0/s/ok/h", false, 0, func(t *testing.T, res *runResult) {
			wantItems(t, res, []string{"ok"}, "succeeded: succeeded")
		}},
		{"an approval before another step in a forEach", each(approvalStep(false), after), "/s/each/0/s/ok/h", false, 0, func(t *testing.T, res *runResult) {
			wantItems(t, res, []string{"ok", "after"}, "timed_out: succeeded timed_out")
		}},
		{"an approval in a parallel", definition(checks), "/s/ok/h", false, 0, func(t *testing.T, res *runResult) {
			if ok := res.Steps["ok"]; ok.Status != engine.StatusSucceeded || ok.Output["approved"] != true {
				t.Errorf("ok = %+v, want alice's approval", ok)
			}
		}},
		{"a tool approval", each(agentStep("ask", "go")), "/s/each/0/s/ask/a1/h/", false, 1, func(t *testing.T, res *runResult) {
			wantItems(t, res, []string{"ask"}, "timed_out: timed_out")
		}},
		{"an approval in a cancelled run", definition(approvalStep(false), after), "/s/ok/h", true, 0, nil},
		{"an approval stage in a cancelled run", graph("ok", stage(approvalStep(false), 1, to("after")), stage(after, 1, to(ir.End))), "/s/ok/v1/h", true, 0, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := dialTemporal(t)
			if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
				t.Fatal(err)
			}
			fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.ToolApproval("t1", "rm")}))
			t.Cleanup(fake.Close)
			held := make(chan struct{})
			release := sync.OnceFunc(func() { close(held) })
			chat := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-held }))
			t.Cleanup(chat.Close)
			t.Cleanup(release)
			queue := testutil.Queue(t)
			w := testutil.Worker(c.Client, queue, worker.Options{})
			engine.Register(w, &engine.Activities{NotifyURL: chat.URL, Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Stop)
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "run/" + queue, TaskQueue: queue}, engine.RunWorkflowName,
				engine.RunInput{Definition: showSteps(tt.def), Input: map[string]any{"v": "1", "prs": prs(1)["prs"]}})
			if err != nil {
				t.Fatal(err)
			}
			var task string
			eventually(t, "the human task to open", func() bool {
				open, err := engine.OpenTasks(t.Context(), c.Client, run.GetID())
				if err != nil || len(open) != 1 {
					return false
				}
				task = open[0].ID
				return true
			})
			if !strings.HasPrefix(task, run.GetID()+tt.task) {
				t.Fatalf("the open task is %s", task)
			}
			if err := <-c.respond(task, time.Now()); err != nil {
				t.Fatal(err)
			}
			if tt.cancel {
				if err := c.CancelWorkflow(t.Context(), run.GetID(), ""); err != nil {
					t.Fatal(err)
				}
			}
			var res runResult
			err = run.Get(t.Context(), &res)
			release()
			if tt.cancel != temporal.IsCanceledError(err) || !tt.cancel && err != nil {
				t.Fatalf("the run ended with %v", err)
			}
			if tt.check != nil {
				tt.check(t, &res)
			}
			if len(fake.Opens()) != tt.opens || len(fake.Answers()) != 0 {
				t.Errorf("%d agent tasks opened and %d answered, want %d and 0", len(fake.Opens()), len(fake.Answers()), tt.opens)
			}
			var d engine.Decision
			if err := c.GetWorkflow(t.Context(), task, "").Get(t.Context(), &d); err != nil || !d.Approved {
				t.Errorf("the task returned %+v, %v, want alice's approval", d, err)
			}
			if !slices.ContainsFunc(c.history(task).Events, func(e *historypb.HistoryEvent) bool {
				return e.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == "Audit"
			}) {
				t.Error("no audit line was written")
			}
		})
	}
}

func TestACancelledRunEndsCanceled(t *testing.T) {
	t.Parallel()
	timeout := testutil.Scale(8 * time.Second)
	agent := agentStep("a", "go")
	agent.Timeout = timeout
	// Temporal can give the stopped worker one more task, and sends it again after 10 seconds. The agent must end
	// the step, so its timeout is longer than that.
	ends := agentStep("a", "go")
	twice := agent
	twice.MaxAttempts = 2
	approval := approvalStep(false)
	approval.Timeout = timeout
	approval.Approval.Policy.FailOnDeadline = true
	wait := waitStep("${{ input.sha }}", "")
	wait.Timeout = timeout
	waitOn := waitStep("${{ input.sha }}", "")
	waitOn.Timeout = timeout
	waitOn.WaitEvent.ContinueOnTimeout = true
	checks := parallelStep(false, []ir.Step{agentStep("a", "go")})
	checks.Timeout = timeout
	checksOn := parallelStep(true, []ir.Step{agentStep("a", "go")})
	checksOn.Timeout = timeout
	eachOn := forEachStep(1, true, agentStep("a", "PR ${{ item.number }}"))
	eachOn.Timeout = timeout
	works := fakea2a.Stage{State: working}
	fails := fakea2a.Stage{State: failed}
	succeeds := fakea2a.Stage{State: completed, Text: "ok"}
	for _, tt := range []struct {
		name   string
		steps  []ir.Step
		reply  fakea2a.Stage
		cancel string
		// status is the first step's in kw_steps_total, run the run's in kw_runs_total, and
		// kind the run's failure type.
		status, run, kind string
		// record names the history that TestReplayRecordedHistories replays.
		record string
	}{
		{"agent timeout", []ir.Step{agent}, works, beforeEnd, "timed_out", "canceled", "", ""},
		{"agent timeout", []ir.Step{agent}, works, afterEnd, "timed_out", "canceled", "", ""},
		{"agent timeout with an attempt left", []ir.Step{twice}, works, afterEnd, "canceled", "canceled", "", ""},
		{"agent timeout", []ir.Step{agent}, works, inOpening, "timed_out", "canceled", "", ""},
		{"agent timeout with an attempt left", []ir.Step{twice}, works, inOpening, "canceled", "canceled", "", ""},
		{"agent timeout", []ir.Step{agent}, works, inCleanup, "timed_out", "canceled", "", ""},
		{"parallel timeout", []ir.Step{checks}, works, inCleanup, "timed_out", "canceled", "", ""},
		{"parallel timeout with onFailure continue", []ir.Step{checksOn}, works, inCleanup, "timed_out", "canceled", "", ""},
		{"forEach timeout with onFailure continue", []ir.Step{eachOn}, works, inCleanup, "timed_out", "canceled", "", ""},
		{"forEach timeout with onFailure continue", []ir.Step{eachOn}, works, beforeEnd, "canceled", "canceled", "", ""},
		{"forEach timeout with onFailure continue", []ir.Step{eachOn}, works, afterEnd, "canceled", "canceled", "", ""},
		{"forEach timeout with onFailure continue, then a wait", []ir.Step{eachOn, waitOn}, works, never, "timed_out", "completed", "", "workflow_run_for_each_timed_out_v1"},
		{"agent timeout", []ir.Step{agent}, works, stepOnly, "timed_out", "failed", engine.ErrTimedOut, ""},
		{"agent timeout", []ir.Step{agent}, works, never, "timed_out", "failed", engine.ErrTimedOut, ""},
		{"agent failure", []ir.Step{ends}, fails, afterEnd, "failed", "canceled", "", ""},
		{"agent failure", []ir.Step{ends}, fails, never, "failed", "failed", engine.ErrAgentFailed, ""},
		{"agent success", []ir.Step{ends}, succeeds, afterEnd, "succeeded", "canceled", "", ""},
		{"approval deadline", []ir.Step{approval}, works, afterEnd, "timed_out", "canceled", "", ""},
		{"approval deadline", []ir.Step{approval}, works, never, "timed_out", "failed", engine.ErrHumanDeadline, ""},
		{"wait timeout", []ir.Step{wait}, works, afterEnd, "timed_out", "canceled", "", ""},
		{"wait timeout", []ir.Step{wait}, works, never, "timed_out", "failed", engine.ErrTimedOut, ""},
		{"wait with onTimeout continue", []ir.Step{waitOn}, works, afterEnd, "timed_out", "canceled", "", ""},
		{"wait with onTimeout continue", []ir.Step{waitOn}, works, never, "timed_out", "completed", "", ""},
		{"wait with onTimeout continue, then an agent step", []ir.Step{waitOn, agent}, works, afterEnd, "timed_out", "canceled", "", "workflow_run_cancelled_as_wait_timed_out_v1"},
	} {
		t.Run(tt.name+", cancelled "+tt.cancel, func(t *testing.T) {
			t.Parallel()
			c := liveTemporal{t, testutil.Temporal(t, client.Options{
				DataConverter: engine.DataConverter(),
				MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
					Meter:                metrics.Provider().Meter("go.temporal.io/sdk"),
					UseMonotonicCounters: true,
				}),
			})}
			if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
				t.Fatal(err)
			}
			fake := fakea2a.New(always(tt.reply))
			t.Cleanup(fake.Close)
			opening := tt.cancel == inOpening || tt.cancel == stepOnly
			hold := "SendMessage"
			if tt.cancel == inCleanup {
				hold = "CancelTask"
			}
			reached, held := make(chan struct{}), make(chan struct{})
			reach := sync.OnceFunc(func() { close(reached) })
			release := sync.OnceFunc(func() { close(held) })
			t.Cleanup(release)
			gateway := fake.Config.Handler
			fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				if bytes.Contains(body, []byte(`"`+hold+`"`)) {
					select {
					case <-held:
					default:
						if opening {
							// kagent creates the task, and the reply is lost.
							gateway.ServeHTTP(httptest.NewRecorder(), r)
							reach()
							w.WriteHeader(http.StatusBadGateway)
							return
						}
						reach()
						<-held
					}
				}
				gateway.ServeHTTP(w, r)
			})

			queue := testutil.Queue(t)
			def := definition(tt.steps...)
			def.Name = queue
			runs := map[string]func() float64{}
			for _, status := range []string{"completed", "failed", "canceled"} {
				runs[status] = growth(t, "kw_runs_total", map[string]string{"workflow": queue, "status": status})
			}
			steps := growth(t, "kw_steps_total", map[string]string{"workflow": queue, "step": tt.steps[0].Name, "status": tt.status})
			c.startActivitiesOnly(queue, fake)
			stop := c.startWorkflowsOnly(queue, true)
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "run/" + queue, TaskQueue: queue}, engine.RunWorkflowName,
				engine.RunInput{Definition: def, Input: map[string]any{"sha": queue, "v": "1", "prs": prs(2)["prs"]}})
			if err != nil {
				t.Fatal(err)
			}
			cancel := func(id string) {
				if err := c.CancelWorkflow(t.Context(), id, ""); err != nil {
					t.Fatal(err)
				}
			}
			switch tt.steps[0].Kind {
			case ir.KindAgent, ir.KindParallel, ir.KindForEach:
				<-reached
			case ir.KindApproval:
				c.awaitEvent(run.GetID(), enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED)
			case ir.KindWaitEvent:
				c.awaitTimer(run.GetID(), timeout)
			}
			switch step := run.GetID() + "/s/a/a1"; tt.cancel {
			case inOpening, stepOnly:
				if tt.cancel == stepOnly {
					cancel(step)
				} else {
					cancel(run.GetID())
				}
				c.awaitEvent(step, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT)
				release()
			case inCleanup:
				cancel(run.GetID())
				release()
			default:
				stop()
				if tt.cancel == beforeEnd {
					cancel(run.GetID())
				}
				release()
				stopSteps := c.startWorkflowsOnly(queue, false)
				c.awaitEvent(run.GetID(), enumspb.EVENT_TYPE_TIMER_FIRED, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED)
				if tt.cancel == afterEnd {
					cancel(run.GetID())
				}
				stopSteps()
				stop = c.startWorkflowsOnly(queue, true)
			}

			err = run.Get(t.Context(), nil)
			if canceled := temporal.IsCanceledError(err); canceled != (tt.run == "canceled") || !canceled && engine.ErrorType(err) != tt.kind {
				t.Errorf("the run ended with %v, want %s %s", err, tt.run, tt.kind)
			}
			// The worker has counted everything once its last tries are over.
			stop()
			for status, n := range runs {
				want := 0.0
				if status == tt.run {
					want = 1
				}
				if n() != want {
					t.Errorf("kw_runs_total for %s = %v, want %v", status, n(), want)
				}
			}
			if n := steps(); n != 1 {
				t.Errorf("kw_steps_total for %s = %v, want 1", tt.status, n)
			}
			opens := 1
			if kind := tt.steps[0].Kind; kind == ir.KindApproval || kind == ir.KindWaitEvent {
				opens = 0
			}
			if got := len(fake.Opens()); got != opens || opens == 1 && fake.TaskState("task-0") == working {
				t.Errorf("kagent has %d tasks, want %d and none working", got, opens)
			}
			if tt.record != "" {
				c.record(run.GetID(), tt.record)
			}
		})
	}
}
