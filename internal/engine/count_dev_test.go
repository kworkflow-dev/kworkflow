package engine_test

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// The run's agent fails, and something goes wrong with the workflow task that ends the run.
func TestARunWhoseLastTaskRunsAgainCountsOnce(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		// last answers a try of the last workflow task's result, counted from 1.
		last func(try int32, cancel, send func() error) error
		run  string
	}{
		{"a cancel arrives, and Temporal refuses the task", func(try int32, cancel, send func() error) error {
			if try > 1 {
				return send()
			}
			if err := cancel(); err != nil {
				return err
			}
			return send()
		}, "canceled"},
		{"the task times out", func(try int32, _, send func() error) error {
			if try > 1 {
				return send()
			}
			return status.Error(codes.NotFound, "workflow task not found")
		}, "failed"},
		{"Temporal throttles the worker, and the task times out", func(try int32, _, send func() error) error {
			switch try {
			case 1:
				return status.Error(codes.ResourceExhausted, "namespace rate limit exceeded")
			case 2:
				return status.Error(codes.NotFound, "workflow task not found")
			}
			return send()
		}, "failed"},
		{"the reply is lost", func(try int32, _, send func() error) error {
			if err := send(); err != nil || try > 1 {
				return err
			}
			return status.Error(codes.Unavailable, "connection reset")
		}, "failed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			queue := testutil.Queue(t)
			id := "run/" + queue
			var c client.Client
			var lasts atomic.Int32
			c = testutil.Temporal(t, client.Options{
				DataConverter: engine.DataConverter(),
				MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
					Meter: metrics.Provider().Meter("go.temporal.io/sdk"), UseMonotonicCounters: true,
				}),
				ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(
					func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
						send := func() error { return invoke(ctx, method, req, reply, cc, opts...) }
						done, ok := req.(*workflowservice.RespondWorkflowTaskCompletedRequest)
						if !ok || done.GetResourceId() != "workflow:"+id || !slices.ContainsFunc(done.GetCommands(), func(c *commandpb.Command) bool {
							return c.GetCommandType() == enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION || c.GetCommandType() == enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION
						}) {
							return send()
						}
						return tt.last(lasts.Add(1), func() error { return c.CancelWorkflow(ctx, id, "") }, send)
					})}},
			})
			if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
				t.Fatal(err)
			}
			fake := fakea2a.New(always(fakea2a.Stage{State: failed}))
			t.Cleanup(fake.Close)
			w := testutil.Worker(c, queue, worker.Options{WorkerStopTimeout: testutil.Scale(10 * time.Second)})
			engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Stop)

			def := definition(agentStep("a", "go"))
			def.Name = queue
			runs := growth(t, "kw_runs_total", map[string]string{"workflow": queue})
			ended := growth(t, "kw_runs_total", map[string]string{"workflow": queue, "status": tt.run})
			steps := growth(t, "kw_steps_total", map[string]string{"workflow": queue, "status": "failed"})
			took := growth(t, "kw_step_seconds", map[string]string{"workflow": queue})
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
			if err != nil {
				t.Fatal(err)
			}
			if err := run.Get(t.Context(), nil); err == nil {
				t.Error("the run succeeded")
			}
			eventually(t, "the last task to end twice", func() bool { return lasts.Load() > 1 })
			w.Stop()
			for what, got := range map[string]func() float64{"runs " + tt.run: ended, "runs": runs, "failed steps": steps, "step times": took} {
				if n := got(); n != 1 {
					t.Errorf("counted %v %s, want 1", n, what)
				}
			}
		})
	}
}
