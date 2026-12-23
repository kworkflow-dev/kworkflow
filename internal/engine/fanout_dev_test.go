package engine_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// On a server, cancelling the run makes the fan-out's timer ready before the fan-out sees the
// cancellation. TestCancellingARunCancelsItsFanOut can't show that in the test environment.
func TestCancellingARunDuringAFanOutIsNotATimeout(t *testing.T) {
	t.Parallel()
	each := forEachStep(2, false, approvalStep(false))
	checks := parallelStep(false, []ir.Step{approvalStep(false)})
	short := each
	short.Timeout = testutil.Scale(10 * time.Second)
	for _, tt := range []struct {
		name          string
		step          ir.Step
		cancel, fires bool
	}{
		{"forEach", each, true, false},
		{"parallel", checks, true, false},
		// The worker is down when the timer fires and the cancel lands, so it sees both in one
		// workflow task.
		{"forEach cancelled as it times out", short, true, true},
		{"forEach timed out", short, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			spans := tracetest.NewSpanRecorder()
			tracer, err := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{
				Tracer: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"),
			})
			if err != nil {
				t.Fatal(err)
			}
			c := liveTemporal{t, testutil.Temporal(t, client.Options{
				DataConverter: engine.DataConverter(),
				Interceptors:  []interceptor.ClientInterceptor{tracer},
				MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
					Meter:                metrics.Provider().Meter("go.temporal.io/sdk"),
					UseMonotonicCounters: true,
				}),
			})}
			if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
				t.Fatal(err)
			}
			queue := testutil.Queue(t)
			def := definition(tt.step)
			def.Name = queue
			failed := growth(t, "kw_runs_total", map[string]string{"workflow": queue, "status": "failed"})
			canceled := growth(t, "kw_runs_total", map[string]string{"workflow": queue, "status": "canceled"})
			stepTimedOut := growth(t, "kw_steps_total", map[string]string{"workflow": queue, "step": tt.step.Name, "status": "timed_out"})
			stepCanceled := growth(t, "kw_steps_total", map[string]string{"workflow": queue, "step": tt.step.Name, "status": "canceled"})

			stop := sync.OnceFunc(c.startWorker(queue).Stop)
			t.Cleanup(stop)
			input := prs(2)
			input["v"] = "1"
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "run/" + queue, TaskQueue: queue}, engine.RunWorkflowName,
				engine.RunInput{Definition: def, Input: input})
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, "the fan-out to start its approvals", func() bool {
				d, err := c.DescribeWorkflow(t.Context(), run.GetID(), run.GetRunID())
				return err == nil && len(d.RawResponse.GetPendingChildren()) > 0
			})
			if tt.cancel && tt.fires {
				stop()
				eventually(t, "the timer to fire", func() bool {
					it := c.GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					for it.HasNext() {
						e, err := it.Next()
						if err != nil {
							return false
						}
						if e.GetEventType() == enumspb.EVENT_TYPE_TIMER_FIRED {
							return true
						}
					}
					return false
				})
			}
			if tt.cancel {
				if err := c.CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
					t.Fatal(err)
				}
			}
			if tt.cancel && tt.fires {
				t.Cleanup(c.startWorker(queue).Stop)
			}

			err = run.Get(t.Context(), nil)
			d, derr := c.DescribeWorkflow(t.Context(), run.GetID(), run.GetRunID())
			if derr != nil {
				t.Fatal(derr)
			}
			status := d.Status
			var span sdktrace.Status
			for _, s := range slices.Backward(spans.Ended()) {
				if s.Name() == "RunWorkflow:"+engine.RunWorkflowName {
					span = s.Status()
					break
				}
			}
			if tt.cancel {
				if !temporal.IsCanceledError(err) || status != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
					t.Errorf("the run ended %s with %v, want canceled", status, err)
				}
				if failed() != 0 || canceled() != 1 {
					t.Errorf("kw_runs_total: failed %v, canceled %v, want 0 and 1", failed(), canceled())
				}
				if stepTimedOut() != 0 || stepCanceled() != 1 {
					t.Errorf("kw_steps_total: timed_out %v, canceled %v, want 0 and 1", stepTimedOut(), stepCanceled())
				}
				if want := (sdktrace.Status{Code: codes.Error, Description: "canceled"}); span != want {
					t.Errorf("the run's span = %+v, want %+v", span, want)
				}
				return
			}
			if engine.ErrorType(err) != engine.ErrTimedOut || status != enumspb.WORKFLOW_EXECUTION_STATUS_FAILED {
				t.Errorf("the run ended %s with %v, want %s", status, err, engine.ErrTimedOut)
			}
			if failed() != 1 || stepTimedOut() != 1 {
				t.Errorf("failed runs %v, timed out steps %v, want 1 and 1", failed(), stepTimedOut())
			}
		})
	}
}

// The fake holds each CancelTask for a working task until the run is cancelled, so a forEach
// that has started to stop its items can't end first.
func TestCancellingARunAsItsForEachEnds(t *testing.T) {
	t.Parallel()
	c := dialTemporal(t)
	review := agentStep("review", "PR ${{ item.number }}")
	short := forEachStep(2, false, review)
	short.Timeout = testutil.Scale(10 * time.Second)
	for _, tt := range []struct {
		name     string
		step     ir.Step
		first    fakea2a.Stage
		stopping bool
		canceled bool
	}{
		// The second item opens only once the first has ended.
		{"an item finished", forEachStep(1, false, review), fakea2a.Stage{State: completed, Text: "ok"}, false, true},
		{"an item failed", forEachStep(2, false, review), fakea2a.Stage{State: failed}, true, true},
		{"the forEach timed out", short, fakea2a.Stage{State: working}, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := liveTemporal{t, c.Client}
			fake := fakea2a.New(nil)
			t.Cleanup(fake.Close)
			byNumber(fake, func(n int) []fakea2a.Stage {
				if n == 0 {
					return []fakea2a.Stage{tt.first}
				}
				return []fakea2a.Stage{{State: working}}
			})
			held := make(chan struct{})
			release := sync.OnceFunc(func() { close(held) })
			t.Cleanup(release)
			gateway := fake.Config.Handler
			fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				var call struct {
					Method string
					Params struct{ ID string }
				}
				if err := json.Unmarshal(body, &call); err != nil {
					t.Error(err)
				}
				if call.Method == "CancelTask" && fake.TaskState(call.Params.ID) == working {
					<-held
				}
				gateway.ServeHTTP(w, r)
			})
			queue := testutil.Queue(t)
			c.startAgentWorker(queue, fake)
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "run/" + queue, TaskQueue: queue}, engine.RunWorkflowName,
				engine.RunInput{Definition: definition(tt.step), Input: prs(2)})
			if err != nil {
				t.Fatal(err)
			}
			if tt.stopping {
				eventually(t, "the forEach to stop its items", func() bool {
					return slices.ContainsFunc(c.history(run.GetID()).Events, func(e *historypb.HistoryEvent) bool {
						return e.GetEventType() == enumspb.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED
					})
				})
			} else {
				eventually(t, "the second item to open", func() bool { return len(fake.Opens()) == 2 })
			}
			if err := c.CancelWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
				t.Fatal(err)
			}
			release()

			err = run.Get(t.Context(), nil)
			d, derr := c.DescribeWorkflow(t.Context(), run.GetID(), run.GetRunID())
			if derr != nil {
				t.Fatal(derr)
			}
			if !tt.canceled {
				if engine.ErrorType(err) != engine.ErrTimedOut || d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_FAILED {
					t.Errorf("the run ended %s with %v, want %s", d.Status, err, engine.ErrTimedOut)
				}
				return
			}
			if !temporal.IsCanceledError(err) || d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
				t.Errorf("the run ended %s with %v, want canceled", d.Status, err)
			}
			if err != nil && strings.Contains(err.Error(), failed) {
				t.Errorf("the run's error names the item's failure: %v", err)
			}
		})
	}
}
