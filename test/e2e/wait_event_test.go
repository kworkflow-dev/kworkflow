//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// queueStarter starts the gateway's dispatches on the test's own task queue, away from other
// workers on the Temporal server. Runs and mailboxes follow the dispatch.
type queueStarter struct {
	client.Client
	queue string
}

func (s queueStarter) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	o.TaskQueue = s.queue
	return s.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

// race is a gateway with a correlated GitHub source and a pull request review that waits
// for CI on its head commit, on real Temporal with the Kubernetes side faked.
type race struct {
	ctx  context.Context
	tc   client.Client
	kube kclient.Client
	mux  *http.ServeMux
	name string

	mu      sync.Mutex
	started []string
}

func newRace(t *testing.T, ctx context.Context, retention time.Duration) *race {
	t.Helper()
	tc := dial(t)
	queue := queueWorker(t, ctx, tc, "wait-event-race-", &engine.Activities{Temporal: tc})

	name := fmt.Sprint("race-", time.Now().UnixNano())
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(
		&corev1.Secret{ObjectMeta: sharedWith(meta, name), Data: map[string][]byte{"current": []byte(webhookKey)}},
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{
			Webhook: &v1alpha1.WebhookSource{Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}}},
			Correlation: &v1alpha1.Correlation{
				Keys:      map[string]string{"commit": "${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}"},
				Retention: metav1.Duration{Duration: retention},
			},
		}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			Output: map[string]string{"events": "${{ steps.ci.output.events }}"},
			Steps: []v1alpha1.Step{{
				Name:    "ci",
				Timeout: metav1.Duration{Duration: 2 * time.Minute},
				WaitEvent: &v1alpha1.WaitEventStep{
					SourceRef:   v1alpha1.LocalRef{Name: name},
					Correlation: v1alpha1.WaitCorrelation{Key: "commit", Value: "${{ input.repo + '@' + input.headSha }}"},
					Filter:      "event.type == 'check_suite.completed' && event.data.check_suite.conclusion == 'success'",
				},
			}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'pull_request.opened' || event.type == 'pull_request.synchronize'",
			Input: map[string]string{
				"repo":    "${{ event.data.repository.full_name }}",
				"headSha": "${{ event.data.pull_request.head.sha }}",
			},
		}},
	).Build()
	r := &race{ctx: ctx, tc: tc, kube: kube, mux: http.NewServeMux(), name: name}
	(&gateway.Gateway{Kube: kube, Temporal: queueStarter{tc, queue}, Logger: slog.New(slog.DiscardHandler)}).Routes(r.mux)
	// Nothing on this queue may outlive the test: a dispatch, run or mailbox still open
	// when the worker stops would stay open with no worker to close it.
	t.Cleanup(func() {
		for _, id := range r.started {
			_ = tc.TerminateWorkflow(context.Background(), id, "", "test over")
		}
	})
	return r
}

// commit is one pull request head, with a mailbox of its own.
type commit struct {
	t         *testing.T
	r         *race
	repo, sha string
}

func (r *race) commit(t *testing.T, label string) commit {
	return commit{t: t, r: r, repo: "o/" + r.name, sha: label + "-" + uuid.NewString()[:8]}
}

func (c commit) mailbox() string {
	return engine.MailboxKey{Namespace: testNS, Source: c.r.name, Key: "commit", Value: c.repo + "@" + c.sha}.ID()
}

// post sends one signed delivery through the gateway handler and returns its result.
func (c commit) post(event, body string) gateway.Result {
	req := signedWebhook(c.t, "/hooks/"+testNS+"/"+c.r.name, uuid.NewString(), body)
	req.Header.Set("X-GitHub-Event", event)
	w := httptest.NewRecorder()
	c.r.mux.ServeHTTP(w, req)
	var res gateway.Result
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil || res.Outcome != gateway.OutcomeAccepted {
		c.t.Errorf("%s: %d %s", event, w.Code, w.Body)
	}
	c.r.mu.Lock()
	c.r.started = append(c.r.started, fmt.Sprintf("evt/%s/%s/%s", testNS, c.r.name, ids.Short(res.EventID)))
	c.r.started = append(c.r.started, append(res.Targets, res.Mailboxes...)...)
	c.r.mu.Unlock()
	return res
}

// passed posts a successful GitHub Actions check suite on the commit and returns its event ID.
func (c commit) passed(suite int) string { return c.completed(suite, "success") }

func (c commit) completed(suite int, conclusion string) string {
	res := c.post("check_suite", fmt.Sprintf(`{"action":"completed","repository":{"full_name":%q},`+
		`"check_suite":{"id":%d,"head_sha":%q,"conclusion":%q,"app":{"slug":"github-actions"}}}`, c.repo, suite, c.sha, conclusion))
	if len(res.Mailboxes) != 1 || res.Mailboxes[0] != c.mailbox() || len(res.Targets) != 0 {
		c.t.Errorf("check suite reached %+v, want only %s", res, c.mailbox())
	}
	return res.EventID
}

// opened posts the pull request and returns the run it starts.
func (c commit) opened() string {
	res := c.post("pull_request", fmt.Sprintf(`{"action":"opened","number":1,`+
		`"pull_request":{"title":"t","head":{"sha":%q}},"repository":{"full_name":%q},"sender":{"login":"bob"}}`, c.sha, c.repo))
	if len(res.Targets) != 1 || len(res.Mailboxes) != 0 {
		c.t.Errorf("pull request reached %+v, want one run", res)
		return ""
	}
	return res.Targets[0]
}

// received checks that the run's wait ended on the event and, unless forwards is
// negative, that the mailbox forwarded to the run that many times in all.
func (c commit) received(run, eventID string, forwards int) {
	if run == "" {
		return
	}
	// The gateway acks once the dispatch has started, which may be before the run has.
	for deadline := time.Now().Add(30 * time.Second); !c.r.exists(run); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Errorf("run %s never started", run)
			return
		}
	}
	var res engine.RunResult
	if err := c.r.tc.GetWorkflow(c.r.ctx, run, "").Get(c.r.ctx, &res); err != nil {
		c.t.Errorf("run %s: %v", run, err)
		return
	}
	if events, _ := res.Output["events"].([]any); len(events) != 1 || events[0].(map[string]any)["id"] != eventID {
		c.t.Errorf("run %s matched %v, want only %s", run, events, eventID)
	}
	if forwards < 0 {
		return
	}
	if n, err := signals(c.r.ctx, c.r.tc, run, engine.WaitEventSignal); err != nil || n != forwards {
		c.t.Errorf("run %s received %d forwards (%v), want %d", run, n, err, forwards)
	}
}

// signals counts the signals named name that an execution received.
func signals(ctx context.Context, tc client.Client, id, name string) (int, error) {
	iter := tc.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	n := 0
	for iter.HasNext() {
		e, err := iter.Next()
		if err != nil {
			return n, err
		}
		if s := e.GetWorkflowExecutionSignaledEventAttributes(); s != nil && s.SignalName == name {
			n++
		}
	}
	return n, nil
}

// exists is false until a workflow with the ID has started. Any error but not-found counts
// as started, so the caller's next call reports it.
func (r *race) exists(id string) bool {
	_, err := r.tc.DescribeWorkflow(r.ctx, id, "")
	_, notFound := errors.AsType[*serviceerror.NotFound](err)
	return !notFound
}

// TestWaitEventRace is the phase 4 criterion that the race tests pass in both orders: a CI
// result and the pull request that waits for it reach the real gateway handler in either
// order, or at once, and every run receives its CI result exactly once. An event that
// arrives while its mailbox closes is not lost either.
func TestWaitEventRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	r := newRace(t, ctx, 20*time.Second)

	t.Run("event then subscribe", func(t *testing.T) {
		c := r.commit(t, "first")
		eventID := c.passed(1)
		waitFor(t, 30*time.Second, "the mailbox to buffer the event", func() bool { return r.exists(c.mailbox()) })
		run := c.opened()
		c.received(run, eventID, 1)
		// The mailbox closes once the event's retention has passed with no subscriber left.
		if err := r.tc.GetWorkflow(ctx, c.mailbox(), "").Get(ctx, nil); err != nil {
			t.Fatalf("mailbox: %v", err)
		}
		recordHistory(t, ctx, r.tc, run, "wait_event_v1")
		recordHistory(t, ctx, r.tc, c.mailbox(), "event_mailbox_v1")
	})

	t.Run("subscribe then event", func(t *testing.T) {
		c := r.commit(t, "second")
		run := c.opened()
		waitFor(t, 30*time.Second, "the run to subscribe", func() bool { return r.exists(c.mailbox()) })
		ib := &inbox.Inbox{Temporal: r.tc, Logger: slog.New(slog.DiscardHandler)}
		waitFor(t, 30*time.Second, "the wait to count as open", func() bool { return waiting(t, ib, "kw_event_waits_open") >= 1 })
		c.received(run, c.passed(2), 1)
	})

	// The run comes back to its wait until CI passes. Its first visit takes both failures, and
	// the mailbox sends it nothing twice.
	t.Run("a run that comes back to its wait", func(t *testing.T) {
		r := newRace(t, ctx, 20*time.Second)
		var wf v1alpha1.Workflow
		if err := r.kube.Get(ctx, kclient.ObjectKey{Namespace: testNS, Name: r.name}, &wf); err != nil {
			t.Fatal(err)
		}
		ci := wf.Spec.Steps[0]
		ci.WaitEvent.Filter = "event.type == 'check_suite.completed'"
		ci.WaitEvent.Asks = "Make CI pass on ${{ input.headSha }}, which failed ${{ arrived.size() }} times"
		ci.WaitEvent.Now = "${{ arrived.size() == 0 ? 'Waiting for the first result' : '' }}"
		wf.Spec.Steps, wf.Spec.Start = nil, "ci"
		wf.Spec.Stages = map[string]v1alpha1.Stage{"ci": {
			Timeout: ci.Timeout, WaitEvent: ci.WaitEvent,
			Next: []v1alpha1.Transition{
				{When: "steps.ci.output.events.exists(e, e.data.check_suite.conclusion == 'success')", To: "end"},
				{To: "ci"},
			},
		}}
		if err := r.kube.Update(ctx, &wf); err != nil {
			t.Fatal(err)
		}
		c := r.commit(t, "again")
		mailboxGot := func(signal string, want int) func() bool {
			return func() bool {
				n, err := signals(ctx, r.tc, c.mailbox(), signal)
				return err == nil && n >= want
			}
		}
		c.completed(1, "failure")
		c.completed(2, "failure")
		waitFor(t, 30*time.Second, "the mailbox to buffer both failures", mailboxGot(engine.EventSignal, 2))
		run := c.opened()
		waitFor(t, 30*time.Second, "the run to come back to its wait", mailboxGot(engine.SubscribeSignal, 2))
		var got engine.RunStatus
		if v, err := r.tc.QueryWorkflow(ctx, run, "", engine.StatusQuery); err != nil {
			t.Fatal(err)
		} else if err := v.Get(&got); err != nil {
			t.Fatal(err)
		}
		if want := "Make CI pass on " + c.sha + ", which failed 2 times"; got.Current() == nil || got.Current().Asks != want || got.Current().Now != "" {
			t.Errorf("the run waits as %+v, want it to ask %q with the failures that its first visit returned", got.Current(), want)
		}
		c.received(run, c.passed(3), 2)
	})

	// The run already waits when two results come, as it does when GitHub sends a review.
	t.Run("a wait collects two events", func(t *testing.T) {
		r := newRace(t, ctx, 20*time.Second)
		var wf v1alpha1.Workflow
		if err := r.kube.Get(ctx, kclient.ObjectKey{Namespace: testNS, Name: r.name}, &wf); err != nil {
			t.Fatal(err)
		}
		wf.Spec.Steps[0].WaitEvent.CollectFor.Duration = 10 * time.Second
		if err := r.kube.Update(ctx, &wf); err != nil {
			t.Fatal(err)
		}
		c := r.commit(t, "collect")
		run := c.opened()
		waitFor(t, 30*time.Second, "the run to subscribe", func() bool { return r.exists(c.mailbox()) })
		want := []string{c.passed(1), c.passed(2)}
		var res engine.RunResult
		if err := r.tc.GetWorkflow(ctx, run, "").Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, ev := range res.Output["events"].([]any) {
			got = append(got, ev.(map[string]any)["id"].(string))
		}
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("the wait returned %v, want both events %v", got, want)
		}
	})

	t.Run("both at once, 20 times", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := range 20 {
			c := r.commit(t, fmt.Sprint("both", i))
			wg.Go(func() {
				var run, eventID string
				var pair sync.WaitGroup
				pair.Go(func() { eventID = c.passed(100 + i) })
				pair.Go(func() { run = c.opened() })
				pair.Wait()
				c.received(run, eventID, 1)
			})
		}
		wg.Wait()
	})

	// Temporal refuses a close while a signal is pending, and a Signal-With-Start after the
	// close starts a new mailbox, so an event sent at any offset around the close arrives.
	t.Run("an event while its mailbox closes", func(t *testing.T) {
		const retention = 5 * time.Second
		r := newRace(t, ctx, retention)
		opened := 0
		for offset := -300 * time.Millisecond; offset <= 300*time.Millisecond; offset += 50 * time.Millisecond {
			c := r.commit(t, "closing")
			// Both events take the same path to the mailbox, so the second arrives about
			// retention plus offset after the first, which is when the first mailbox
			// closes. The first fails CI, so only the second can end the wait.
			sent := time.Now()
			c.completed(1, "failure")
			waitFor(t, 30*time.Second, "the mailbox to start", func() bool { return r.exists(c.mailbox()) })
			first, err := r.tc.DescribeWorkflow(ctx, c.mailbox(), "")
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Until(sent.Add(retention + offset)))
			eventID := c.passed(2)
			// The failed suite is forwarded too while it is within retention, so only the
			// match is checked.
			c.received(c.opened(), eventID, -1)
			last, err := r.tc.DescribeWorkflow(ctx, c.mailbox(), "")
			if err == nil && last.WorkflowExecution.RunID != first.WorkflowExecution.RunID {
				opened++
			}
		}
		// Offsets on both sides of the close show the sweep reached it.
		t.Logf("the second event started a new mailbox at %d of 13 offsets", opened)
	})
}
