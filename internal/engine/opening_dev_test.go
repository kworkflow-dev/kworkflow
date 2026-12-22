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

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// onSend calls answer with the number of each SendMessage. A false return lets the fake
// answer it.
func onSend(fake *fakea2a.Server, answer func(n int32, w http.ResponseWriter, r *http.Request) bool) {
	gateway := fake.Config.Handler
	var sends atomic.Int32
	fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"SendMessage"`)) && answer(sends.Add(1), w, r) {
			return
		}
		gateway.ServeHTTP(w, r)
	})
}

func (c liveTemporal) startAgentWorker(queue string, fake *fakea2a.Server) {
	c.t.Helper()
	w := worker.New(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(w.Stop)
}

// The session refuses the step's first send as busy and takes the second, whose reply the
// step's timeout cuts off. Temporal then reports the first send's refusal as the cause. The
// test environment never cuts an attempt off, so this needs a server.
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
	onSend(fake, func(n int32, _ http.ResponseWriter, r *http.Request) bool {
		if n != 2 {
			return false
		}
		if err := k.CancelTask(r.Context(), "ns", "agent", other.ID); err != nil {
			t.Error(err)
		}
		gateway.ServeHTTP(httptest.NewRecorder(), r)
		<-r.Context().Done()
		return true
	})
	queue := "cut-off-" + time.Now().Format("150405.000000")
	c.startAgentWorker(queue, fake)
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "step/" + queue, TaskQueue: queue}, engine.AgentStepWorkflowName,
		engine.AgentStepInput{Namespace: "ns", Workflow: "wf", Step: "a", Agent: "agent", Message: "go", ContextID: session, Timeout: testutil.Scale(8 * time.Second)})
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
			if n := steps(); n != 1 {
				t.Errorf("%s steps = %v, want 1", tt.status, n)
			}
		})
	}
}
