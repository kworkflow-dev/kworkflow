package engine

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

func deliverToLockedSession(t *testing.T, spent deliveryTime) *temporal.ApplicationError {
	t.Helper()
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("r1", "Q?", "A"), Locked: true}}
	})
	t.Cleanup(fake.Close)
	a := &Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a)
	v, err := env.ExecuteActivity(a.SendOpening, SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	var ref TaskRef
	if err := v.Get(&ref); err != nil {
		t.Fatal(err)
	}
	env.SetHeartbeatDetails(spent)
	_, err = env.ExecuteActivity(a.DeliverAnswer, DeliverInput{
		Namespace: "n", Agent: "a", TaskID: ref.TaskID, ContextID: ref.ContextID, MessageID: "answer-1", RequestKey: "r1",
		Answer: kagent.Answer{Type: kagent.TypeAskUserResponse, RequestID: "r1", Answers: [][]string{{"A"}}},
	})
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	if !ok || app.Type() != ErrSessionLocked {
		t.Fatalf("error = %v, want %s", err, ErrSessionLocked)
	}
	return app
}

func TestDeliverAnswerStopsRetryingOnceItHasTriedForTheBudget(t *testing.T) {
	err := deliverToLockedSession(t, deliveryTime{Tried: deliveryBudget, Ended: time.Now()})
	if !err.NonRetryable() {
		t.Errorf("%v is retried after trying for %s", err, deliveryBudget)
	}
}

func TestDeliverAnswerKeepsRetryingWithinTheBudget(t *testing.T) {
	err := deliverToLockedSession(t, deliveryTime{Tried: deliveryBudget - 10*time.Minute, Ended: time.Now()})
	if err.NonRetryable() {
		t.Errorf("%v is final with 10 minutes of the budget left", err)
	}
}

func TestDeliverAnswerCountsAnOutageBetweenAttemptsAsOneRetryDelay(t *testing.T) {
	err := deliverToLockedSession(t, deliveryTime{Tried: deliveryBudget - 2*LockedRetryDelay, Ended: time.Now().Add(-5 * time.Hour)})
	if err.NonRetryable() {
		t.Errorf("%v is final after a 5-hour outage with two retry delays of the budget left", err)
	}
}

// hungKagent starts a DeliverAnswer workflow against a kagent that accepts requests and
// never answers, with a StartToClose of stc and delivery budget of budget, and returns it
// with the activities and a count of requests kagent received. The HTTP client has no
// timeout, so only the attempt's own deadline ends an attempt.
func hungKagent(t *testing.T, stc, budget time.Duration) (client.Client, client.WorkflowRun, *Activities, string, *atomic.Int32) {
	t.Helper()
	addr := os.Getenv("TEMPORAL_ADDRESS")
	if addr == "" {
		t.Skip("needs TEMPORAL_ADDRESS")
	}
	const timeScale = 60
	saved := deliveryBudget
	t.Cleanup(func() { deliveryBudget = saved })
	deliveryBudget = budget
	opts := deliverAnswerOptions
	policy := *opts.RetryPolicy
	policy.InitialInterval /= timeScale
	policy.MaximumInterval /= timeScale
	opts.RetryPolicy = &policy
	opts.StartToCloseTimeout = stc

	var requests atomic.Int32
	done := make(chan struct{})
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	t.Cleanup(hung.Close)
	t.Cleanup(func() { close(done) })

	tc, err := client.Dial(client.Options{HostPort: addr, Namespace: cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kagent-workflows")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tc.Close)
	queue := "deliver-hung-" + time.Now().Format("150405.000000")
	workflows := worker.New(tc, queue, worker.Options{LocalActivityWorkerOnly: true})
	a := &Activities{Kagent: &kagent.Client{BaseURL: hung.URL, HTTP: &http.Client{}}}
	workflows.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), a.DeliverAnswer, DeliverInput{
			Namespace: "ns", Agent: "agent", TaskID: "t1", ContextID: "c1", MessageID: "m1", RequestKey: "k",
		}).Get(ctx, nil)
	}, workflow.RegisterOptions{Name: "deliverToHungKagent"})
	if err := workflows.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(workflows.Stop)
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{TaskQueue: queue}, "deliverToHungKagent")
	if err != nil {
		t.Fatal(err)
	}
	return tc, run, a, queue, &requests
}

func awaitGivingUp(t *testing.T, run client.WorkflowRun, wait time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	if err := run.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "answer not delivered after trying") {
		t.Fatalf("error = %v, want delivery to give up", err)
	}
}

func TestDeliverAnswerGivesUpOnAHungKagentAfterTheBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	const timeScale = 60
	tc, run, a, queue, requests := hungKagent(t, deliverAnswerOptions.StartToCloseTimeout/timeScale, deliveryBudget/timeScale)
	time.Sleep(deliveryBudget)
	d, err := tc.DescribeWorkflow(t.Context(), run.GetID(), run.GetRunID())
	if err != nil {
		t.Fatal(err)
	}
	if p := d.RawResponse.GetPendingActivities(); len(p) != 1 || p[0].State != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || p[0].Attempt != 1 {
		t.Fatalf("pending activities = %v, want DeliverAnswer waiting for a worker", p)
	}
	activities := worker.New(tc, queue, worker.Options{DisableWorkflowWorker: true})
	activities.RegisterActivity(a)
	start := time.Now()
	if err := activities.Start(); err != nil {
		t.Fatal(err)
	}
	defer activities.Stop()
	awaitGivingUp(t, run, 2*time.Minute)
	tried := time.Since(start) * timeScale
	t.Logf("gave up after %s of trying (scaled), %d requests reached kagent", tried.Round(time.Second), requests.Load())
	if requests.Load() == 0 {
		t.Error("no attempt reached kagent")
	}
	if limit := 45 * time.Minute; tried < 30*time.Minute || tried > limit {
		t.Errorf("delivery tried for %s, want between 30m and %s (30 attempts took 88m)", tried.Round(time.Second), limit)
	}
}

func TestDeliverAnswerGivesUpWhenWorkersRestartFasterThanOneAttempt(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	tc, run, a, queue, requests := hungKagent(t, 12*time.Second, 20*time.Second)
	for range 30 {
		w := worker.New(tc, queue, worker.Options{DisableWorkflowWorker: true})
		w.RegisterActivity(a)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		w.Stop()
		if d, err := tc.DescribeWorkflow(t.Context(), run.GetID(), run.GetRunID()); err != nil {
			t.Fatal(err)
		} else if d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			break
		}
	}
	awaitGivingUp(t, run, time.Second)
	if requests.Load() == 0 {
		t.Error("no attempt reached kagent")
	}
}
