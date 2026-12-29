package inbox

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// workerless is a Temporal with no worker. It answers reads and holds updates and queries.
type workerless struct{ fakeTemporal }

func (*workerless) DescribeWorkflow(_ context.Context, id, _ string) (*client.WorkflowExecutionDescription, error) {
	kind := engine.HumanTaskWorkflowName
	if strings.HasPrefix(id, "run/") {
		kind = engine.RunWorkflowName
	}
	return &client.WorkflowExecutionDescription{WorkflowExecutionMetadata: client.WorkflowExecutionMetadata{
		WorkflowExecution: workflow.Execution{ID: id, RunID: "r"}, WorkflowType: workflow.Type{Name: kind}, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}}, nil
}

func (*workerless) UpdateWorkflow(ctx context.Context, _ client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*workerless) QueryWorkflow(ctx context.Context, _, _, _ string, _ ...any) (converter.EncodedValue, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The Slack bridge gives up on a call after 30 seconds, and the inbox's page waits for as long as the server does.
func TestARequestWithoutAWorkerEndsBeforeTheBridgeGivesUp(t *testing.T) {
	for path, body := range map[string]string{
		"/v1/tasks/respond":               `{"id": "task-1", "approved": true}`,
		"/v1/runs/team-a/fix/1/messages":  `{"text": "hi", "id": "m1"}`,
		"/v1/runs/team-a/fix/1/interrupt": `{"message": 1}`,
		"/v1/runs/team-a/fix/1/cancel":    "",
	} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mux := http.NewServeMux()
				(&Inbox{Temporal: &workerless{}, Tokens: Tokens{"alice-token": {User: "alice"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
				route := path[strings.LastIndex(path, "/")+1:]
				if route == "messages" {
					route = "message"
				}
				unavailable := counted(t, route, "unavailable")
				start := time.Now()
				w := call(mux, http.MethodPost, path, "alice-token", body)
				require.Equal(t, http.StatusServiceUnavailable, w.Code)
				require.Contains(t, w.Body.String(), "What you sent may still go through")
				require.Equal(t, 20*time.Second, time.Since(start))
				require.EqualValues(t, 1, unavailable())
			})
		})
	}
}

// TestAnAnswerWithoutAWorker answers an approval after its worker stopped, on the Temporal dev server. The inbox
// gives up on the answer, and Temporal keeps it for the worker that comes back. Whatever comes next, the task
// takes that one answer.
func TestAnAnswerWithoutAWorker(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	mux := http.NewServeMux()
	(&Inbox{Temporal: tc, Tokens: Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)

	type answer struct {
		token    string
		approved bool
	}
	for name, tt := range map[string]struct {
		// meanwhile also comes while no worker runs, and then comes once one does.
		meanwhile []answer
		then      answer
		want      int
		says      string
	}{
		"the same answer again":    {then: answer{"alice-token", true}, want: http.StatusOK, says: `"approved":true`},
		"another answer":           {then: answer{"alice-token", false}, want: http.StatusConflict},
		"another answer meanwhile": {meanwhile: []answer{{"alice-token", false}}, then: answer{"alice-token", false}, want: http.StatusConflict},
		"someone else":             {then: answer{"bob-token", false}, want: http.StatusConflict},
		"someone else in between":  {meanwhile: []answer{{"bob-token", false}}, then: answer{"alice-token", true}, want: http.StatusOK, says: `"approved":true`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := testutil.Queue(t)
			run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: queue + "/h", TaskQueue: queue}, engine.HumanTaskWorkflowName, engine.TaskInput{
				Namespace: "team-a", Workflow: "wf", Step: "s", Kind: engine.KindApproval, Title: "T", Policy: ir.Policy{Users: []string{"alice", "bob"}},
			})
			require.NoError(t, err)
			startWorker := func() worker.Worker {
				w := testutil.Worker(tc, queue, worker.Options{})
				engine.Register(w, &engine.Activities{}, inboxkey.Keys)
				require.NoError(t, w.Start())
				return w
			}
			w := startWorker()
			require.Eventually(t, func() bool {
				d, err := tc.DescribeWorkflow(t.Context(), run.GetID(), "")
				return err == nil && d.RawResponse.GetPendingWorkflowTask() == nil
			}, testutil.Scale(30*time.Second), 50*time.Millisecond, "the task opens")
			w.Stop()
			respond := func(ctx context.Context, a answer) *httptest.ResponseRecorder {
				r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/tasks/respond", strings.NewReader(fmt.Sprintf(`{"id": %q, "approved": %t}`, run.GetID(), a.approved)))
				r.Header.Set("Authorization", "Bearer "+a.token)
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				return w
			}
			// The caller's deadline stands in for the inbox's own, which is 20 seconds.
			for _, a := range append([]answer{{"alice-token", true}}, tt.meanwhile...) {
				ctx, cancel := context.WithTimeout(t.Context(), testutil.Scale(2*time.Second))
				w := respond(ctx, a)
				cancel()
				require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body)
			}

			t.Cleanup(startWorker().Stop)
			got := respond(t.Context(), tt.then)
			require.Equal(t, tt.want, got.Code, got.Body)
			require.Contains(t, got.Body.String(), tt.says)

			var d engine.Decision
			require.NoError(t, run.Get(t.Context(), &d))
			require.Equal(t, engine.Decision{Responder: "alice", Approved: true, DecidedAt: d.DecidedAt}, d)
		})
	}
}
