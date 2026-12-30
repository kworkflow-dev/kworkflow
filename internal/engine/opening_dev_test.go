package engine_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// onSend calls answer with the number of each SendMessage. A false return lets the fake
// answer it.
func onSend(fake *fakea2a.Server, answer func(n int32, w http.ResponseWriter, r *http.Request) bool) {
	onCall(fake, "SendMessage", answer)
}

// onCall is onSend for any method of kagent.
func onCall(fake *fakea2a.Server, method string, answer func(n int32, w http.ResponseWriter, r *http.Request) bool) {
	gateway := fake.Config.Handler
	var calls atomic.Int32
	fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"`+method+`"`)) && answer(calls.Add(1), w, r) {
			return
		}
		gateway.ServeHTTP(w, r)
	})
}

func (c liveTemporal) startAgentWorker(queue string, fake *fakea2a.Server) {
	c.t.Helper()
	w := testutil.Worker(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(w.Stop)
}

// The session refuses the step's first send as busy and takes the second, which Temporal cuts off
// before its reply. The test environment never cuts an attempt off, so this needs a server.
func TestAnOpeningCutOffAfterABusyRefusalCancelsItsTask(t *testing.T) {
	t.Parallel()
	c := dialTemporal(t)
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: completed, Text: "ok"}}
		}
		return []fakea2a.Stage{{State: working, Until: func() bool { return false }}}
	})
	t.Cleanup(fake.Close)
	k := &kagent.Client{BaseURL: fake.URL}
	send := func(messageID, contextID string) *kagent.Task {
		task, err := k.SendOpening(t.Context(), "ns", "agent", kagent.Turn{MessageID: messageID, ContextID: contextID}, "someone else's turn", nil)
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	session := send("first", "").ContextID
	other := send("other", session)
	gateway := fake.Config.Handler
	queue := "cut-off-" + time.Now().Format("150405.000000")
	onSend(fake, func(n int32, _ http.ResponseWriter, r *http.Request) bool {
		if n != 2 {
			return false
		}
		if err := k.CancelTask(r.Context(), "ns", "agent", other.ID); err != nil {
			t.Error(err)
		}
		gateway.ServeHTTP(httptest.NewRecorder(), r)
		// This cuts the send off. A step timeout of seconds can pass before a loaded server fires the
		// timer for this send.
		if _, err := c.WorkflowService().UpdateActivityOptions(r.Context(), &workflowservice.UpdateActivityOptionsRequest{
			Namespace:       liveNamespace(),
			Execution:       &commonpb.WorkflowExecution{WorkflowId: "step/" + queue},
			Activity:        &workflowservice.UpdateActivityOptionsRequest_Type{Type: "SendOpening"},
			ActivityOptions: &activitypb.ActivityOptions{ScheduleToCloseTimeout: durationpb.New(time.Millisecond)},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"schedule_to_close_timeout"}},
		}); err != nil {
			t.Error(err)
		}
		<-r.Context().Done()
		return true
	})
	c.startAgentWorker(queue, fake)
	// With a timeout under 15 minutes, a send that is cut off ends the step as timed out.
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "step/" + queue, TaskQueue: queue}, engine.AgentStepWorkflowName,
		engine.AgentStepInput{Namespace: "ns", Workflow: "wf", Step: "a", Agent: "agent", Message: "go", ContextID: session, Timeout: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(t.Context(), nil); engine.ErrorType(err) != engine.ErrTimedOut {
		t.Errorf("err = %v, want %s", err, engine.ErrTimedOut)
	}
	if got, want := continued(fake), []any{"", session, session}; !slices.Equal(got, want) {
		t.Fatalf("sessions = %v, want %v", got, want)
	}
	if got := fake.TaskState("task-2"); got == working {
		t.Errorf("the step's task still works after the step ended, cancels = %v", fake.Cancels())
	}
}

// A step whose session has another turn waits for it in the workflow. A stop or the step's timeout ends
// the wait, and nothing lands in the session once it is free. The wait goes on after a worker restart.
func TestAStepThatWaitsForABusySession(t *testing.T) {
	// Not parallel, because PurgeStickyWorkflowCache takes the runs of every test out of the cache.
	for name, tt := range map[string]struct {
		timeout time.Duration
		// during happens while the step waits.
		during func(c liveTemporal, id string, stop func(), start func())
		check  func(error) bool
		turns  int
	}{
		"a stop": {time.Hour, func(c liveTemporal, id string, _, _ func()) {
			if err := c.CancelWorkflow(c.t.Context(), id, ""); err != nil {
				c.t.Fatal(err)
			}
		}, temporal.IsCanceledError, 2},
		"the timeout": {testutil.Scale(5 * time.Second), func(liveTemporal, string, func(), func()) {},
			func(err error) bool {
				return engine.ErrorType(err) == engine.ErrTimedOut && strings.Contains(err.Error(), "resource conflict")
			}, 2},
		"a restart": {time.Hour, func(_ liveTemporal, _ string, stop, start func()) {
			stop()
			worker.PurgeStickyWorkflowCache()
			start()
		}, func(err error) bool { return err == nil }, 3},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newCallLab(t, nil)
			l.fake.Plan, l.fake.PlanText = nil, func(text string) []fakea2a.Stage {
				if text == "someone else's turn" {
					return hangs(0)
				}
				return []fakea2a.Stage{reply("ok")}
			}
			k := &kagent.Client{BaseURL: l.fake.URL}
			send := func(id, session, text string) *kagent.Task {
				task, err := k.SendOpening(t.Context(), "ns", "agent", kagent.Turn{MessageID: id, ContextID: session}, text, nil)
				if err != nil {
					t.Fatal(err)
				}
				return task
			}
			session := send("first", "", "hello").ContextID
			busy := send("other", session, "someone else's turn")
			var sends atomic.Int32
			onSend(l.fake, func(n int32, _ http.ResponseWriter, _ *http.Request) bool { sends.Store(n); return false })
			stop := l.worker()
			run, err := l.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "step/" + l.queue, TaskQueue: l.queue}, engine.AgentStepWorkflowName,
				engine.AgentStepInput{Namespace: "ns", Workflow: "wf", Step: "a", Agent: "agent", Message: "go", ContextID: session, FailOnMissing: true, Timeout: tt.timeout})
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, "the session to refuse the step", func() bool { return sends.Load() > 0 })
			tt.during(l.liveTemporal, run.GetID(), stop, func() { l.worker() })
			ended := make(chan error, 1)
			go func() { ended <- run.Get(t.Context(), nil) }()
			free := func() {
				if err := k.CancelTask(t.Context(), "ns", "agent", busy.ID); err != nil {
					t.Error(err)
				}
			}
			if tt.turns == 3 {
				free()
			}
			select {
			case err = <-ended:
			// Temporal gives a workflow task that the stopped worker lost to the next one after 10 seconds. The step can then
			// wait another 6 for the session.
			case <-time.After(testutil.Scale(30 * time.Second)):
				t.Error("the step still waits")
				free()
				err = <-ended
			}
			if !tt.check(err) {
				t.Errorf("the step ended with %v", err)
			}
			if got := len(l.fake.Opens()); got != tt.turns {
				t.Errorf("the session had %d turns, want %d", got, tt.turns)
			}
			l.replay(run.GetID())
		})
	}
}

func TestAnOpeningTheStepTimeoutEndsFailsAsTimedOut(t *testing.T) {
	t.Parallel()
	c := testutil.Temporal(t, client.Options{
		DataConverter: engine.DataConverter(),
		MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
			Meter:                metrics.Provider().Meter("go.temporal.io/sdk"),
			UseMonotonicCounters: true,
		}),
	})
	for _, tt := range []struct {
		name, step      string
		answer          func(n int32, w http.ResponseWriter, r *http.Request) bool
		wantErr, status string
		detail          string
		timeout         time.Duration
	}{
		{"no time for another retry", "refusedSend", func(n int32, w http.ResponseWriter, _ *http.Request) bool {
			if n <= 3 {
				w.WriteHeader(http.StatusBadGateway)
			}
			return n <= 3
		}, engine.ErrTimedOut, "timed_out", "step exceeded its 8s timeout: gateway returned HTTP 502", 8 * time.Second},
		{"cut off waiting for the reply", "cutOffSend", func(n int32, _ http.ResponseWriter, r *http.Request) bool {
			if n == 1 {
				<-r.Context().Done()
			}
			return n == 1
		}, engine.ErrTimedOut, "timed_out", "step exceeded its 8s timeout", 8 * time.Second},
		{"failed for good before the deadline", "failedSend", func(_ int32, w http.ResponseWriter, _ *http.Request) bool {
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","error":{"code":-32603,"message":"crashed","data":[{"metadata":{"reason":"KAGENT_RUNTIME_CRASHED"}}]}}`)
			return true
		}, engine.ErrAgentFailed, "failed", "crashed", time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fake := fakea2a.New(always(fakea2a.Stage{State: working}))
			t.Cleanup(fake.Close)
			onSend(fake, tt.answer)
			queue := tt.step + "-" + time.Now().Format("150405.000000")
			liveTemporal{t, c}.startAgentWorker(queue, fake)
			steps := growth(t, "kw_steps_total", map[string]string{"step": tt.step, "status": tt.status})
			step := agentStep(tt.step, "go")
			step.Timeout = tt.timeout
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "run/" + queue, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: definition(step)})
			if err != nil {
				t.Fatal(err)
			}
			err = run.Get(t.Context(), nil)
			if engine.ErrorType(err) != tt.wantErr || !strings.Contains(err.Error(), tt.detail) {
				t.Errorf("err = %v, want %s with %q", err, tt.wantErr, tt.detail)
			}
			wantCount(t, tt.status+" steps", steps, 1)
		})
	}
}
