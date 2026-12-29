package inbox

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const (
	mayStillGoThrough = "What you sent may still go through"
	nothingSent       = `{"error":"temporarily unavailable"}`
)

// dying is a Temporal whose worker answers queries and dies before the next update. The run named gone lost its worker
// before the query, which then fails as the SDK's do.
type dying struct{ fakeTemporal }

func (*dying) DescribeWorkflow(_ context.Context, id, _ string) (*client.WorkflowExecutionDescription, error) {
	kind := engine.HumanTaskWorkflowName
	if strings.HasPrefix(id, "run/") {
		kind = engine.RunWorkflowName
	}
	return &client.WorkflowExecutionDescription{WorkflowExecutionMetadata: client.WorkflowExecutionMetadata{
		WorkflowExecution: workflow.Execution{ID: id, RunID: "r"}, WorkflowType: workflow.Type{Name: kind}, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}}, nil
}

func (*dying) QueryWorkflow(_ context.Context, id, _, _ string, _ ...any) (converter.EncodedValue, error) {
	if strings.HasSuffix(id, "/gone") {
		time.Sleep(10 * time.Second)
		return nil, context.DeadlineExceeded
	}
	return yes()
}

func yes() (converter.EncodedValue, error) {
	data, err := converter.GetDefaultDataConverter().ToPayloads(true)
	return client.NewValue(data), err
}

func (*dying) UpdateWorkflow(ctx context.Context, _ client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	<-ctx.Done()
	return nil, client.NewWorkflowUpdateServiceTimeoutOrCanceledError(ctx.Err())
}

func (*dying) ListWorkflow(ctx context.Context, _ *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// The Slack bridge gives up on a call after 30 seconds, and the inbox's page waits for as long as the server does.
func TestARequestEndsBeforeTheBridgeGivesUp(t *testing.T) {
	for name, tt := range map[string]struct {
		method, path, body, route string
		took                      time.Duration
		says                      string
	}{
		"an answer":                 {http.MethodPost, "/v1/tasks/respond", `{"id": "task-1", "approved": true}`, "respond", 20 * time.Second, mayStillGoThrough},
		"a message":                 {http.MethodPost, "/v1/runs/team-a/fix/1/messages", `{"text": "hi", "id": "m1"}`, "message", 20 * time.Second, mayStillGoThrough},
		"an interrupt":              {http.MethodPost, "/v1/runs/team-a/fix/1/interrupt", `{"message": 1}`, "interrupt", 20 * time.Second, mayStillGoThrough},
		"a message without a query": {http.MethodPost, "/v1/runs/team-a/fix/gone/messages", `{"text": "hi", "id": "m1"}`, "message", 10 * time.Second, nothingSent},
		"a read":                    {http.MethodGet, "/v1/tasks", "", "tasks", 20 * time.Second, nothingSent},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mux := http.NewServeMux()
				(&Inbox{Temporal: &dying{}, Tokens: Tokens{"alice-token": {User: "alice"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
				unavailable := counted(t, tt.route, "unavailable")
				start := time.Now()
				w := call(mux, tt.method, tt.path, "alice-token", tt.body)
				require.Equal(t, http.StatusServiceUnavailable, w.Code)
				require.Contains(t, w.Body.String(), tt.says)
				require.Equal(t, tt.took, time.Since(start))
				require.EqualValues(t, 1, unavailable())
			})
		})
	}
	t.Run("a tool's message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			_, err := (&Inbox{Temporal: &dying{}, Logger: slog.New(slog.DiscardHandler)}).SendMessage(t.Context(), Agent("factory"), "team-a", "run/team-a/fix/1", "hi", "m1", time.Time{})
			require.ErrorContains(t, err, mayStillGoThrough)
			require.Equal(t, 20*time.Second, time.Since(start))
		})
	})
}

// givesUp is a Temporal client that calls die before each update, and gives up on the update once the server has it.
type givesUp struct {
	client.Client
	t   *testing.T
	die func()
}

// QueryWorkflow answers as a worker that dies right after.
func (givesUp) QueryWorkflow(context.Context, string, string, string, ...any) (converter.EncodedValue, error) {
	return yes()
}

func (g givesUp) UpdateWorkflow(ctx context.Context, o client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	g.die()
	ctx, cancel := context.WithTimeout(ctx, testutil.Scale(15*time.Second))
	go func() {
		defer cancel()
		for ctx.Err() == nil {
			update, err := g.WorkflowService().PollWorkflowExecutionUpdate(ctx, &workflowservice.PollWorkflowExecutionUpdateRequest{
				Namespace:  cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow"),
				UpdateRef:  &updatepb.UpdateRef{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: o.WorkflowID, RunId: o.RunID}, UpdateId: o.UpdateID},
				WaitPolicy: &updatepb.WaitPolicy{},
			})
			if err == nil && update.Stage == enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		g.t.Errorf("Temporal never admitted the update %s", o.UpdateID)
	}()
	return g.Client.UpdateWorkflow(ctx, o)
}

// timeoutRig is a Temporal dev server with two inboxes. impatient gives up on each update that no worker takes.
type timeoutRig struct {
	tc             client.Client
	queue          string
	mux, impatient *http.ServeMux
	worker         worker.Worker
}

func newTimeoutRig(t *testing.T) *timeoutRig {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	r := &timeoutRig{tc: tc, queue: testutil.Queue(t), mux: http.NewServeMux(), impatient: http.NewServeMux()}
	for mux, temporal := range map[*http.ServeMux]temporalAPI{r.mux: tc, r.impatient: givesUp{tc, t, func() {
		if r.worker != nil {
			r.worker.Stop()
		}
	}}} {
		(&Inbox{Temporal: temporal, Tokens: Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	}
	return r
}

func (r *timeoutRig) startWorker(t *testing.T) {
	r.worker = testutil.Worker(r.tc, r.queue, worker.Options{})
	engine.Register(r.worker, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, r.worker.Start())
	t.Cleanup(r.worker.Stop)
}

// approval starts an approval that alice or bob may decide, and returns its run and what sends an answer to it.
func (r *timeoutRig) approval(t *testing.T) (client.WorkflowRun, func(mux *http.ServeMux, token string, approved bool) (int, string)) {
	run, err := r.tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: r.queue + "/h", TaskQueue: r.queue}, engine.HumanTaskWorkflowName, engine.TaskInput{
		Namespace: "team-a", Workflow: "wf", Step: "s", Kind: engine.KindApproval, Title: "T", Policy: ir.Policy{Users: []string{"alice", "bob"}},
	})
	require.NoError(t, err)
	return run, func(mux *http.ServeMux, token string, approved bool) (int, string) {
		w := call(mux, http.MethodPost, "/v1/tasks/respond", token, fmt.Sprintf(`{"id": %q, "approved": %t}`, run.GetID(), approved))
		return w.Code, w.Body.String()
	}
}

// TestAnAnswerWithoutAWorker answers an approval before any worker runs, on the Temporal dev server. The inbox
// gives up on the answer, and Temporal keeps it for the worker that comes. Whatever comes next, the task takes
// that one answer.
func TestAnAnswerWithoutAWorker(t *testing.T) {
	type answer struct {
		token    string
		approved bool
	}
	first := answer{"alice-token", true}
	for name, tt := range map[string]struct {
		// meanwhile also comes while no worker runs, and then comes once one does.
		meanwhile []answer
		then      answer
		want      int
	}{
		"the same answer again":    {then: first, want: http.StatusOK},
		"another answer":           {then: answer{"alice-token", false}, want: http.StatusConflict},
		"another answer meanwhile": {meanwhile: []answer{{"alice-token", false}}, then: answer{"alice-token", false}, want: http.StatusConflict},
		"someone else":             {then: answer{"bob-token", false}, want: http.StatusConflict},
		"someone else in between":  {meanwhile: []answer{{"bob-token", false}}, then: first, want: http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newTimeoutRig(t)
			run, respond := r.approval(t)
			for _, a := range append([]answer{first}, tt.meanwhile...) {
				code, body := respond(r.impatient, a.token, a.approved)
				require.Equal(t, http.StatusServiceUnavailable, code, body)
				require.Contains(t, body, mayStillGoThrough)
			}
			r.startWorker(t)
			code, body := respond(r.mux, tt.then.token, tt.then.approved)
			require.Equal(t, tt.want, code, body)

			var d engine.Decision
			require.NoError(t, run.Get(t.Context(), &d))
			require.Equal(t, engine.Decision{Responder: "alice", Approved: true, DecidedAt: d.DecidedAt}, d)
			code, body = respond(r.mux, tt.then.token, tt.then.approved)
			require.Equal(t, tt.want, code, "once the task closed: %s", body)
		})
	}
}

// TestAnAnswerWhoseWorkerDies as alice sends it. The dying worker can still take her answer from Temporal and lose
// it. So either hers or bob's next one counts, and each of them hears which.
func TestAnAnswerWhoseWorkerDies(t *testing.T) {
	t.Parallel()
	r := newTimeoutRig(t)
	r.startWorker(t)
	run, respond := r.approval(t)
	require.Eventually(t, func() bool {
		d, err := r.tc.DescribeWorkflow(t.Context(), run.GetID(), "")
		return err == nil && d.RawResponse.GetPendingWorkflowTask() == nil
	}, testutil.Scale(30*time.Second), 50*time.Millisecond, "the task opens")
	code, body := respond(r.impatient, "alice-token", true)
	require.Equal(t, http.StatusServiceUnavailable, code, body)
	require.Contains(t, body, mayStillGoThrough)
	r.startWorker(t)
	bobs, _ := respond(r.mux, "bob-token", false)
	alices, _ := respond(r.mux, "alice-token", true)

	var d engine.Decision
	require.NoError(t, run.Get(t.Context(), &d))
	want := map[string][2]int{"alice": {http.StatusOK, http.StatusConflict}, "bob": {http.StatusConflict, http.StatusOK}}[d.Responder]
	require.Equal(t, want, [2]int{alices, bobs})
	require.Equal(t, d.Responder == "alice", d.Approved)
}

// TestAMessageAfterItsWorkerDied is alice's, once a worker said that she may send it. The run takes it when another
// worker comes, and once.
func TestAMessageAfterItsWorkerDied(t *testing.T) {
	t.Parallel()
	r := newTimeoutRig(t)
	ship := approve("ship")
	ship.Next = []ir.Transition{{To: ir.End}}
	trigger := strings.ToLower(r.queue)
	id := engine.RunID("team-a", trigger, "1")
	_, err := r.tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: r.queue}, engine.RunWorkflowName,
		engine.RunInput{Definition: ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Start: "ship", Stages: []ir.Stage{ship}}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.tc.TerminateWorkflow(context.Background(), id, "", "test over") })
	send := func(mux *http.ServeMux, message string) (int, string) {
		w := call(mux, http.MethodPost, "/v1/runs/team-a/"+trigger+"/1/messages", "alice-token", fmt.Sprintf(`{"text": "hi", "id": %q}`, message))
		return w.Code, w.Body.String()
	}
	code, body := send(r.impatient, "m1")
	require.Equal(t, http.StatusServiceUnavailable, code, body)
	require.Contains(t, body, mayStillGoThrough)
	r.startWorker(t)
	for i, message := range []string{"m1", "m2"} {
		code, body = send(r.mux, message)
		require.Equal(t, http.StatusAccepted, code, body)
		require.Contains(t, body, fmt.Sprintf(`"number":%d`, i+1))
	}
}
