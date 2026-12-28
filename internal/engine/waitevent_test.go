package engine_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const success = "event.data.conclusion == 'success'"

func waitStep(value, filter string) ir.Step {
	return ir.Step{Name: "ci", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 2 * time.Hour, WaitEvent: &ir.WaitEventStep{
		Source: "github", Key: "commit", Value: value, Filter: filter, Early: true,
	}}
}

func TestACorrelationValueOver8KiBFailsTheStep(t *testing.T) {
	for name, step := range map[string]ir.Step{
		"alone":        waitStep("${{ input.v }}", ""),
		"in a forEach": forEachStep(1, false, waitStep("${{ input.v }}", "")),
	} {
		env, subscribed := newEnv(t, nil), 0
		env.OnActivity("Subscribe", mock.Anything, mock.Anything).Return(func(context.Context, engine.SubscribeInput) error {
			subscribed++
			return nil
		})
		in := prs(1)
		in["v"] = strings.Repeat("v", 8<<10+1)
		if _, err := run(t, env, definition(step), in); engine.ErrorType(err) != engine.ErrInputTooLarge || subscribed != 0 {
			t.Errorf("%s: the run ended with %v after %d subscribes, want InputTooLarge after none", name, err, subscribed)
		}
	}
}

// approveAfter is an approval step whose human decides after d.
func approveAfter(env *testsuite.TestWorkflowEnvironment, d time.Duration) ir.Step {
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(d).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	return approvalStep(false)
}

// mailboxCalls records the run's side of the mailbox protocol: unsubscribed holds mailbox
// IDs, and unsubscribedPaths the subscriber paths, in the same order.
type mailboxCalls struct {
	mu                sync.Mutex
	start             time.Time
	subscribed        []engine.SubscribeInput
	unsubscribed      []string
	unsubscribedPaths []string
}

// until is how long after the run started a subscription lasts.
func (c *mailboxCalls) until(i int) time.Duration {
	return c.subscribed[i].Subscriber.Until.Sub(c.start)
}

func waitEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, *mailboxCalls) {
	t.Helper()
	env := newEnv(t, nil)
	return env, watchMailboxes(env)
}

func watchMailboxes(env *testsuite.TestWorkflowEnvironment) *mailboxCalls {
	calls := &mailboxCalls{start: env.Now()}
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SubscribeInput) error {
		calls.mu.Lock()
		defer calls.mu.Unlock()
		calls.subscribed = append(calls.subscribed, in)
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(
		func(_, mailbox, _, _ string, sub any) error {
			calls.mu.Lock()
			defer calls.mu.Unlock()
			calls.unsubscribed = append(calls.unsubscribed, mailbox)
			calls.unsubscribedPaths = append(calls.unsubscribedPaths, sub.(engine.Subscriber).Step)
			return nil
		})
	return calls
}

func ciEvent(id, conclusion string) map[string]any {
	return map[string]any{"id": id, "type": "check_suite.completed", "data": map[string]any{"conclusion": conclusion}}
}

// forwarded is the signal that brings events to the run's subscriber at path.
func forwarded(path string, events ...map[string]any) engine.WaitEvent {
	w := engine.WaitEvent{Step: path}
	for _, ev := range events {
		w.Events = append(w.Events, engine.ForwardedEvent{Event: ev})
	}
	return w
}

// forwardAt delivers ev to the run's ci step at d after it starts, as its mailbox would.
func forwardAt(env *testsuite.TestWorkflowEnvironment, d time.Duration, ev map[string]any) {
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(engine.WaitEventSignal, forwarded("ci", ev))
	}, d)
}

// forwardTo delivers ev to the run's subscriber at path at d after it starts.
func forwardTo(env *testsuite.TestWorkflowEnvironment, d time.Duration, path string, ev map[string]any) {
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(engine.WaitEventSignal, forwarded(path, ev))
	}, d)
}

func runWith(t *testing.T, env *testsuite.TestWorkflowEnvironment, def ir.Definition) (*runResult, error) {
	t.Helper()
	return run(t, env, def, map[string]any{"sha": "abc", "v": "1"})
}

func matchedID(t *testing.T, res *runResult) string {
	t.Helper()
	ci := res.Steps["ci"]
	if ci.Status != engine.StatusSucceeded {
		t.Fatalf("ci = %+v", ci)
	}
	return ci.Output["events"].([]any)[0].(map[string]any)["id"].(string)
}

func TestWaitEventReceivesAMatchingEventWheneverItArrives(t *testing.T) {
	for _, tt := range []struct {
		name string
		at   time.Duration
	}{
		{"forwarded when the run subscribes, from the mailbox's buffer", 0},
		{"after the start but before the step", 30 * time.Minute},
		{"during the step", 90 * time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env, calls := waitEnv(t)
			def := definition(approveAfter(env, time.Hour), waitStep("${{ input.sha }}", success))
			forwardAt(env, tt.at, ciEvent("e1", "success"))
			res, err := runWith(t, env, def)
			if err != nil {
				t.Fatal(err)
			}
			if id := matchedID(t, res); id != "e1" {
				t.Errorf("matched %s", id)
			}
			want := engine.MailboxKey{Namespace: "ns", Source: "github", Key: "commit", Value: "abc"}
			if len(calls.subscribed) != 1 || calls.subscribed[0].MailboxKey != want {
				t.Fatalf("subscribed = %+v", calls.subscribed)
			}
			// Subscribed at the start, for the approval's hour, the wait's two hours and a
			// day in case Subscribe retries that long.
			if sub := calls.subscribed[0].Subscriber; sub.Step != "ci" || sub.Run == "" || calls.until(0) != 27*time.Hour {
				t.Errorf("subscriber = %+v, lasting %v", sub, calls.until(0))
			}
			if len(calls.unsubscribed) != 1 || calls.unsubscribed[0] != want.ID() {
				t.Errorf("unsubscribed = %v", calls.unsubscribed)
			}
		})
	}
}

// Subscribe retries for up to a day while Temporal is unreachable, and the run never
// subscribes again, so the mailbox must keep the subscriber until the wait can end.
func TestASlowSubscribeStillCoversTheWait(t *testing.T) {
	env := newEnv(t, nil)
	var sub engine.Subscriber
	var subscribed time.Time
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).After(20 * time.Hour).Return(func(_ context.Context, in engine.SubscribeInput) error {
		sub, subscribed = in.Subscriber, env.Now()
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	step := waitStep("${{ input.sha }}", success)
	step.WaitEvent.ContinueOnTimeout = true
	if _, err := runWith(t, env, definition(step)); err != nil {
		t.Fatal(err)
	}
	if end := subscribed.Add(step.Timeout); sub.Until.Before(end) {
		t.Errorf("the mailbox drops the subscriber at %v, before the wait can end at %v", sub.Until, end)
	}
}

func TestWaitEventSkipsEventsTheFilterRejects(t *testing.T) {
	env, _ := waitEnv(t)
	forwardAt(env, 10*time.Minute, ciEvent("failed", "failure"))
	forwardAt(env, 20*time.Minute, ciEvent("failed", "failure"))
	forwardAt(env, 30*time.Minute, map[string]any{"id": "other-shape", "type": "check_run.completed"})
	forwardAt(env, 40*time.Minute, ciEvent("passed", "success"))
	res, err := runWith(t, env, definition(waitStep("${{ input.sha }}", success)))
	if err != nil {
		t.Fatal(err)
	}
	if id := matchedID(t, res); id != "passed" {
		t.Errorf("matched %s", id)
	}
}

func TestWaitFilterDeadlineIsRetried(t *testing.T) {
	t.Cleanup(func() { expr.Stall = 0 })
	env, _ := waitEnv(t)
	env.RegisterDelayedCallback(func() { expr.Stall = 2 * expr.EvalTimeout }, 9*time.Minute)
	forwardAt(env, 10*time.Minute, ciEvent("passed", "success"))
	env.RegisterDelayedCallback(func() { expr.Stall = 0 }, 10*time.Minute+4*time.Second)
	res, err := runWith(t, env, definition(waitStep("${{ input.sha }}", success)))
	if err != nil {
		t.Fatal(err)
	}
	if id := matchedID(t, res); id != "passed" {
		t.Errorf("matched %s", id)
	}

	env, _ = waitEnv(t)
	env.RegisterDelayedCallback(func() { expr.Stall = 2 * expr.EvalTimeout }, 9*time.Minute)
	forwardAt(env, 10*time.Minute, ciEvent("passed", "success"))
	_, err = runWith(t, env, definition(waitStep("${{ input.sha }}", success)))
	if engine.ErrorType(err) != engine.ErrExpression || !strings.Contains(err.Error(), "step ci: filter: evaluation ran past its deadline") {
		t.Fatalf("error = %v, want an expression error naming the step and the deadline", err)
	}
}

func TestEarlyWaitValueDeadlineIsRetried(t *testing.T) {
	t.Cleanup(func() { expr.Stall = 0 })
	env, _ := waitEnv(t)
	expr.Stall = 2 * expr.EvalTimeout
	env.RegisterDelayedCallback(func() { expr.Stall = 0 }, 4*time.Second)
	forwardAt(env, 5*time.Minute, ciEvent("early", "success"))
	res, err := runWith(t, env, definition(approveAfter(env, 10*time.Minute), waitStep("${{ input.sha }}", success)))
	if err != nil {
		t.Fatal(err)
	}
	if id := matchedID(t, res); id != "early" {
		t.Errorf("matched %s", id)
	}
}

func TestWaitEventDoesNotMatchTheEventThatStartedTheRun(t *testing.T) {
	env, _ := waitEnv(t)
	forwardAt(env, 0, map[string]any{"id": "start", "type": "check_suite.completed", "data": map[string]any{"conclusion": "success"}})
	forwardAt(env, time.Minute, ciEvent("e1", "success"))
	res, err := runWith(t, env, definition(waitStep("${{ input.sha }}", "")))
	if err != nil {
		t.Fatal(err)
	}
	if id := matchedID(t, res); id != "e1" {
		t.Errorf("matched %s", id)
	}
}

func TestWaitEventTimeout(t *testing.T) {
	t.Run("fail", func(t *testing.T) {
		env, calls := waitEnv(t)
		timedOut := growth(t, "kw_steps_total", map[string]string{"step": "ci", "kind": "wait_event", "status": "timed_out", "failure_type": engine.ErrTimedOut})
		forwardAt(env, time.Minute, ciEvent("e1", "failure"))
		_, err := runWith(t, env, definition(waitStep("${{ input.sha }}", success)))
		if engine.ErrorType(err) != engine.ErrTimedOut {
			t.Fatalf("error = %v", err)
		}
		if n := timedOut(); n != 1 {
			t.Errorf("timed out steps = %v", n)
		}
		if len(calls.unsubscribed) != 1 {
			t.Errorf("unsubscribed = %v", calls.unsubscribed)
		}
	})
	t.Run("continue", func(t *testing.T) {
		env, _ := waitEnv(t)
		step := waitStep("${{ input.sha }}", success)
		step.WaitEvent.ContinueOnTimeout = true
		timedOut := growth(t, "kw_steps_total", map[string]string{"step": "ci", "status": "timed_out", "failure_type": engine.ErrTimedOut})
		def := definition(step)
		def.Output = map[string]string{"ci": "${{ steps.ci.status }}"}
		res, err := runWith(t, env, def)
		if err != nil {
			t.Fatal(err)
		}
		if ci := res.Steps["ci"]; ci.Status != engine.StatusTimedOut || firstEvent(ci.Output) != nil || res.Output["ci"] != "timed_out" {
			t.Errorf("result = %+v", res)
		}
		if n := timedOut(); n != 1 {
			t.Errorf("timed out steps = %v", n)
		}
	})
}

func TestASkippedWaitUnsubscribes(t *testing.T) {
	env, calls := waitEnv(t)
	step := waitStep("${{ input.sha }}", success)
	step.If = "input.v == 'never'"
	res, err := runWith(t, env, definition(step))
	if err != nil {
		t.Fatal(err)
	}
	if res.Steps["ci"].Status != engine.StatusSkipped || len(calls.subscribed) != 1 || len(calls.unsubscribed) != 1 {
		t.Errorf("ci = %+v, subscribed %d, unsubscribed %d", res.Steps["ci"], len(calls.subscribed), len(calls.unsubscribed))
	}
}

func TestAFailedRunUnsubscribesItsEarlyWait(t *testing.T) {
	env, calls := waitEnv(t)
	decide(env, engine.Decision{Responder: "alice"})
	_, err := runWith(t, env, definition(approvalStep(false), waitStep("${{ input.sha }}", success)))
	if engine.ErrorType(err) != engine.ErrRejected {
		t.Fatalf("error = %v", err)
	}
	if len(calls.subscribed) != 1 || len(calls.unsubscribed) != 1 {
		t.Errorf("subscribed %d, unsubscribed %d", len(calls.subscribed), len(calls.unsubscribed))
	}
}

func TestAWaitOnAStepOutputSubscribesWhenTheStepStarts(t *testing.T) {
	env, calls := waitEnv(t)
	step := waitStep("${{ steps.ok.output.responder }}", "")
	step.WaitEvent.Early = false
	forwardAt(env, 90*time.Minute, ciEvent("e1", "success"))
	res, err := runWith(t, env, definition(approveAfter(env, time.Hour), step))
	if err != nil {
		t.Fatal(err)
	}
	// Subscribed when the approval ended an hour in, for both steps' timeouts from then and
	// a day in case Subscribe retries that long.
	if len(calls.subscribed) != 1 || calls.until(0) != 28*time.Hour || calls.subscribed[0].Value != "alice" {
		t.Errorf("subscribed %+v", calls.subscribed)
	}
	if id := matchedID(t, res); id != "e1" {
		t.Errorf("matched %s", id)
	}
}

// commits is a forEach's items: one {sha} per argument.
func commits(shas ...string) map[string]any {
	items := make([]any, len(shas))
	for i, sha := range shas {
		items[i] = map[string]any{"sha": sha}
	}
	return map[string]any{"prs": items}
}

func matchedIn(it map[string]any, step string) any {
	out, _ := inner(it, step)["output"].(map[string]any)
	ev := firstEvent(out)
	return ev["id"]
}

// Each item runs an hour-long approval and then waits for CI on its commit, one item at a
// time. Items 0 and 2 wait on one commit, so they share item 0's subscription, and its
// event arrives before either reaches its wait, while item 2 is still queued. Item 1's
// event arrives while it waits.
func TestWaitsInAForEachEachGetTheirEvent(t *testing.T) {
	env, calls := waitEnv(t)
	ok := approveAfter(env, time.Hour)
	ok.Approval.Title = "Item ${{ index }}"
	ci := waitStep("${{ item.sha }}", success)
	ci.Timeout = 3 * time.Hour
	forwardTo(env, 30*time.Minute, "each/0/ci", ciEvent("on-a", "success"))
	forwardTo(env, 150*time.Minute, "each/1/ci", ciEvent("on-b", "success"))
	res, err := run(t, env, definition(forEachStep(1, false, ok, ci)), commits("a", "b", "a"))
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"on-a", "on-b", "on-a"} {
		if got := matchedIn(items(t, res)[i], "ci"); got != want {
			t.Errorf("item %d matched %v, want %s", i, got, want)
		}
	}
	// Each commit was subscribed when the forEach started, for its day and a day of
	// Subscribe retries.
	if len(calls.subscribed) != 2 {
		t.Fatalf("subscribed = %+v", calls.subscribed)
	}
	// The subscriptions run at once, so they reach the mailbox in any order.
	slices.SortFunc(calls.subscribed, func(a, b engine.SubscribeInput) int { return strings.Compare(a.Subscriber.Step, b.Subscriber.Step) })
	for i, sha := range []string{"a", "b"} {
		sub := calls.subscribed[i]
		if sub.Value != sha || sub.Subscriber.Step != fmt.Sprintf("each/%d/ci", i) || calls.until(i) != 48*time.Hour {
			t.Errorf("subscribed[%d] = %+v, lasting %v", i, sub, calls.until(i))
		}
	}
	// Commit a's subscription ends with item 2, the last wait on it.
	if !slices.Equal(calls.unsubscribedPaths, []string{"each/1/ci", "each/0/ci"}) {
		t.Errorf("unsubscribed = %v", calls.unsubscribedPaths)
	}
}

// A mailbox forwards its whole buffer to each new subscriber. 50 items that wait on one
// commit subscribe once, so the run receives the buffer once, and every item still gets
// the event.
func TestWaitsOnOneKeyShareASubscription(t *testing.T) {
	env, calls := waitEnv(t)
	buffered := []map[string]any{ciEvent("e1", "failure"), ciEvent("e2", "failure"), ciEvent("e3", "success")}
	forwards := 0
	env.RegisterDelayedCallback(func() {
		for _, in := range calls.subscribed {
			for _, ev := range buffered {
				forwards++
				env.SignalWorkflow(engine.WaitEventSignal, forwarded(in.Subscriber.Step, ev))
			}
		}
	}, time.Minute)
	input := commits(slices.Repeat([]string{"a"}, 50)...)
	input["sha"] = "abc"
	res, err := run(t, env, definition(forEachStep(5, false, waitStep("${{ input.sha }}", success))), input)
	if err != nil {
		t.Fatal(err)
	}
	if forwards != len(buffered) {
		t.Errorf("the run received %d forwards of %d buffered events", forwards, len(buffered))
	}
	for i, it := range items(t, res) {
		if got := matchedIn(it, "ci"); got != "e3" {
			t.Errorf("item %d matched %v", i, got)
		}
	}
	if !slices.Equal(calls.unsubscribedPaths, []string{"each/0/ci"}) {
		t.Errorf("unsubscribed = %v", calls.unsubscribedPaths)
	}
}

// A later wait on the key outlasts the subscription an earlier one made, so the run
// subscribes again to keep it, and the mailbox does not drop it while the later one waits.
func TestALaterWaitOnTheSameKeyKeepsTheSubscription(t *testing.T) {
	env, calls := waitEnv(t)
	again := waitStep("${{ input.sha }}", "event.data.conclusion == 'failure'")
	again.Name = "again"
	forwardAt(env, time.Minute, ciEvent("passed", "success"))
	forwardAt(env, 90*time.Minute, ciEvent("failed", "failure"))
	def := definition(waitStep("${{ input.sha }}", success), again)
	def.Output = map[string]string{"again": "${{ steps.again.output.event.id }}"}
	res, err := runWith(t, env, def)
	if err != nil {
		t.Fatal(err)
	}
	if id := matchedID(t, res); id != "passed" || res.Output["again"] != "failed" {
		t.Errorf("ci matched %s, again %v", id, res.Output["again"])
	}
	// ci's own two hours, then again's two more, each with a day of Subscribe retries.
	if len(calls.subscribed) != 2 || calls.subscribed[1].Subscriber.Step != "ci" || calls.until(0) != 26*time.Hour || calls.until(1) != 28*time.Hour {
		t.Errorf("subscribed = %+v", calls.subscribed)
	}
	if !slices.Equal(calls.unsubscribedPaths, []string{"ci"}) {
		t.Errorf("unsubscribed = %v", calls.unsubscribedPaths)
	}
}

// Two waits on one key value with filters that accept the same event both match it. Early
// waits share one feed and each reads it from the start. A wait that starts after the run
// dropped the feed gets a new one.
func TestTwoWaitsOnOneKeyCanMatchTheSameEvent(t *testing.T) {
	for _, early := range []bool{true, false} {
		t.Run(fmt.Sprintf("early=%v", early), func(t *testing.T) {
			env, _ := waitEnv(t)
			passed := ciEvent("passed", "success")
			forwardAt(env, time.Minute, passed)
			if !early {
				// The mailbox forwards its buffer again to the second subscription, as
				// TestMailboxDeliversInEitherOrder's "event then subscribe" case checks.
				forwardTo(env, 2*time.Minute, "again", passed)
			}
			ci := waitStep("${{ input.sha }}", success)
			ci.WaitEvent.Early = early
			again := ci
			again.Name = "again"
			def := definition(ci, again)
			def.Output = map[string]string{"again": "${{ steps.again.output.event.id }}"}
			res, err := runWith(t, env, def)
			if err != nil {
				t.Fatal(err)
			}
			if id := matchedID(t, res); id != "passed" || res.Output["again"] != "passed" {
				t.Errorf("ci matched %s, again %v", id, res.Output["again"])
			}
		})
	}
}

// Item 0's wait times out and fails the forEach, so item 1 never starts, and its
// subscription from the forEach's start is dropped.
func TestACancelledItemUnsubscribesItsPath(t *testing.T) {
	env, calls := waitEnv(t)
	ci := waitStep("${{ item.sha }}", success)
	ci.Timeout = time.Hour
	_, err := run(t, env, definition(forEachStep(1, false, ci)), commits("a", "b"))
	if engine.ErrorType(err) != engine.ErrTimedOut {
		t.Fatalf("error = %v", err)
	}
	if len(calls.subscribed) != 2 || !slices.Equal(calls.unsubscribedPaths, []string{"each/0/ci", "each/1/ci"}) {
		t.Errorf("subscribed %d, unsubscribed %v", len(calls.subscribed), calls.unsubscribedPaths)
	}
}

// The run goes on after the timeout, so the fan-out must drop its waits itself: the open one,
// and the one no step reached.
func TestAFanOutThatTimesOutUnsubscribesBeforeTheRunGoesOn(t *testing.T) {
	first, second := waitStep("${{ 'a' }}", success), waitStep("${{ 'b' }}", success)
	second.Name = "later"
	for _, tt := range []struct {
		step ir.Step
		want []string
	}{
		{forEachStep(1, true, waitStep("${{ item.sha }}", success)), []string{"each/0/ci", "each/1/ci"}},
		{parallelStep(true, []ir.Step{first, second}), []string{"ci", "later"}},
	} {
		t.Run(string(tt.step.Kind), func(t *testing.T) {
			env, calls := waitEnv(t)
			tt.step.Timeout = time.Hour
			var dropped []string
			env.RegisterDelayedCallback(func() {
				calls.mu.Lock()
				defer calls.mu.Unlock()
				dropped = slices.Clone(calls.unsubscribedPaths)
			}, 90*time.Minute)
			input := commits("a", "b")
			input["v"] = "1"
			if _, err := run(t, env, definition(tt.step, approveAfter(env, time.Hour)), input); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(dropped, tt.want) {
				t.Errorf("unsubscribed %v while the next step ran, want %v", dropped, tt.want)
			}
		})
	}
}

// Item 0's Subscribe fails, which fails the forEach. The other items subscribed at the same
// time, and the run must still drop them.
func TestAFailedSubscribeStillDropsTheOthers(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SubscribeInput) error {
		if in.Value == "a" {
			return temporal.NewNonRetryableApplicationError("no mailbox", "test", nil)
		}
		return nil
	})
	var mu sync.Mutex
	var dropped []string
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(func(_, _, _, _ string, sub any) error {
		mu.Lock()
		defer mu.Unlock()
		dropped = append(dropped, sub.(engine.Subscriber).Step)
		return nil
	})
	_, err := run(t, env, definition(forEachStep(1, false, waitStep("${{ item.sha }}", success))), commits("a", "b", "c"))
	if err == nil {
		t.Fatal("the forEach ran without its subscriptions")
	}
	if !slices.Contains(dropped, "each/1/ci") || !slices.Contains(dropped, "each/2/ci") {
		t.Errorf("unsubscribed = %v", dropped)
	}
}

// Under continue, a Subscribe that fails must not leave the key's later waits unsubscribed.
func TestAFailedSubscribeLetsTheNextWaitSubscribe(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	var mu sync.Mutex
	calls := 0
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(func(context.Context, engine.SubscribeInput) error {
		mu.Lock()
		defer mu.Unlock()
		if calls++; calls == 1 {
			return temporal.NewNonRetryableApplicationError("no mailbox", "test", nil)
		}
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	forwardTo(env, time.Minute, "each/0/ci", ciEvent("ci-done", "success"))
	wait := waitStep("${{ 'shared' }}", success)
	wait.WaitEvent.Early = false
	res, err := run(t, env, definition(forEachStep(1, true, wait)), commits("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Errorf("Subscribe called %d times, want 2", calls)
	}
	if got := items(t, res); got[0]["status"] != "failed" || got[1]["status"] != "succeeded" {
		t.Errorf("items = %v", got)
	}
}

// Two branches wait at once on one signal channel. Whichever wakes first must hand the
// other its event.
func TestWaitsInParallelBranchesEachGetTheirEvent(t *testing.T) {
	env, calls := waitEnv(t)
	ci := waitStep("${{ input.sha }}", success)
	docs := waitStep("${{ input.sha + '-docs' }}", success)
	docs.Name = "docs"
	forwardTo(env, 10*time.Minute, "docs", ciEvent("docs-done", "success"))
	forwardTo(env, 20*time.Minute, "ci", ciEvent("ci-done", "success"))
	def := definition(parallelStep(false, []ir.Step{ci}, []ir.Step{docs}))
	def.Output = map[string]string{"docs": "${{ steps.docs.output.event.id }}", "ci": "${{ steps.ci.output.event.id }}"}
	res, err := runWith(t, env, def)
	if err != nil {
		t.Fatal(err)
	}
	if res.Output["docs"] != "docs-done" || res.Output["ci"] != "ci-done" {
		t.Errorf("output = %v", res.Output)
	}
	// Both values read only input, so both subscribed when the run started.
	if len(calls.subscribed) != 2 || calls.until(0) != 48*time.Hour {
		t.Errorf("subscribed = %+v", calls.subscribed)
	}
}

// An early wait subscribes when the run starts, so the subscription must outlast every
// attempt of an agent step before it, and the longest wait before each.
func TestAnEarlyWaitOutlastsTheAttemptsBeforeIt(t *testing.T) {
	until := func(attempts int) time.Duration {
		env, calls := waitEnv(t)
		env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(&engine.AgentStepResult{Text: "built"}, nil)
		build := agentStep("build", "go")
		build.MaxAttempts = attempts
		forwardAt(env, time.Minute, ciEvent("e1", "success"))
		if _, err := runWith(t, env, definition(build, waitStep("${{ input.sha }}", success))); err != nil {
			t.Fatal(err)
		}
		return calls.until(0)
	}
	for attempts, waits := range map[int]time.Duration{2: 10 * time.Second, 3: 40 * time.Second, 8: 18*time.Minute + 40*time.Second} {
		if got, want := until(attempts)-until(1), time.Duration(attempts-1)*time.Hour+waits; got != want {
			t.Errorf("with %d attempts of a one-hour step, the subscription lasts %s longer than with one, want %s", attempts, got, want)
		}
	}
}

// Two parallel waits share a mailbox. The second joins while the first's Subscribe is in
// flight. When that Subscribe fails, the first wait fails with it, and the second subscribes
// itself and gets the event, rather than wait out its timeout with no subscription.
func TestAJoinedWaitSubscribesWhenTheSubscribeItJoinedFails(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	var mu sync.Mutex
	subscribes := 0
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).After(2 * time.Hour).Return(func(context.Context, engine.SubscribeInput) error {
		mu.Lock()
		defer mu.Unlock()
		if subscribes++; subscribes == 1 {
			return temporal.NewNonRetryableApplicationError("the mailbox was unreachable for a day", "Unavailable", nil)
		}
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	wait := func(name string) ir.Step {
		return ir.Step{Name: name, Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 48 * time.Hour, WaitEvent: &ir.WaitEventStep{
			Source: "github", Key: "commit", Value: "${{ input.sha }}", Filter: success,
		}}
	}
	par := parallelStep(true, []ir.Step{wait("a")}, []ir.Step{approveAfter(env, time.Minute), wait("b")})
	par.Timeout = 72 * time.Hour
	forwardTo(env, 5*time.Hour, "a", ciEvent("e1", "success"))
	start := env.Now()
	res, err := runWith(t, env, definition(par))
	if err != nil {
		t.Fatal(err)
	}
	if took := env.Now().Sub(start); took > 6*time.Hour {
		t.Errorf("the run took %s, want it to end with the event at 5h", took)
	}
	if subscribes != 2 {
		t.Errorf("Subscribe ran %d times, want twice: the first wait's, then the joined wait's own", subscribes)
	}
	if got := res.Steps["a"].Status; got != engine.StatusFailed {
		t.Errorf("wait a = %s, want %s with its Subscribe", got, engine.StatusFailed)
	}
	if got := res.Steps["b"].Status; got != engine.StatusSucceeded {
		t.Errorf("wait b = %s, want %s with the event", got, engine.StatusSucceeded)
	}
}

// joinedWaits runs wait a, which subscribes, beside a one-hour parallel whose wait b joins
// a's Subscribe. The Subscribe on sha abc takes 20h. More branches can follow.
func joinedWaits(env *testsuite.TestWorkflowEnvironment, more ...[]ir.Step) (ir.Definition, *[]time.Duration) {
	var mu sync.Mutex
	var subscribes []time.Duration
	start := env.Now()
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.MatchedBy(func(in engine.SubscribeInput) bool { return in.MailboxKey.Value == "abc" })).After(20 * time.Hour).Return(func(context.Context, engine.SubscribeInput) error {
		mu.Lock()
		defer mu.Unlock()
		subscribes = append(subscribes, env.Now().Sub(start))
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	inner := ir.Step{Name: "inner", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: time.Hour, Parallel: &ir.ParallelStep{
		Branches: [][]ir.Step{{approveAfter(env, time.Minute), shaWait("b")}},
	}}
	outer := ir.Step{Name: "outer", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: 72 * time.Hour, Parallel: &ir.ParallelStep{
		Branches: append([][]ir.Step{{shaWait("a")}, {inner}}, more...), ContinueOnFailure: len(more) > 0,
	}}
	return definition(outer), &subscribes
}

func shaWait(name string) ir.Step {
	return ir.Step{Name: name, Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 48 * time.Hour, WaitEvent: &ir.WaitEventStep{
		Source: "github", Key: "commit", Value: "${{ input.sha }}", Filter: success,
	}}
}

// A wait that joined another wait's Subscribe ends when its fan-out's timeout cancels it,
// not when that Subscribe ends.
func TestAJoinedWaitEndsWithItsFanOutsTimeout(t *testing.T) {
	env := newEnv(t, nil)
	def, _ := joinedWaits(env)
	start := env.Now()
	_, err := runWith(t, env, def)
	if engine.ErrorType(err) != engine.ErrTimedOut {
		t.Fatalf("the run ended with %v, want the one-hour parallel's timeout", err)
	}
	if took := env.Now().Sub(start); took > 2*time.Hour {
		t.Errorf("the one-hour parallel holding the joined wait ended the run after %s", took)
	}
}

// A joined wait that its fan-out cancels leaves f.until to the Subscribe it joined, so a
// later wait on the key joins that Subscribe too rather than send another.
func TestACancelledJoinedWaitLeavesTheSubscribeItJoined(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.MatchedBy(func(in engine.SubscribeInput) bool { return in.MailboxKey.Value == "1" })).Return(nil)
	gate := ir.Step{Name: "gate", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 3 * time.Hour, WaitEvent: &ir.WaitEventStep{
		Source: "github", Key: "commit", Value: "${{ input.v }}", Filter: success,
	}}
	def, subscribes := joinedWaits(env, []ir.Step{gate, shaWait("c")})
	forwardTo(env, 2*time.Hour, "gate", ciEvent("g1", "success"))
	forwardTo(env, 21*time.Hour, "a", ciEvent("e1", "success"))
	start := env.Now()
	res, err := runWith(t, env, def)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["inner"].Status; got != engine.StatusTimedOut {
		t.Errorf("inner = %s, want %s", got, engine.StatusTimedOut)
	}
	if got := res.Steps["c"].Status; got != engine.StatusSucceeded {
		t.Errorf("wait c = %s, want %s with the event", got, engine.StatusSucceeded)
	}
	if took := env.Now().Sub(start); took > 22*time.Hour {
		t.Errorf("the run took %s, want it to end with the event at 21h", took)
	}
	if len(*subscribes) != 1 {
		t.Errorf("Subscribes on sha abc ended at %v, want one: a's, which b and then c joined", *subscribes)
	}
}

// earlyShaForEach is a one-hour forEach over one item whose early wait b waits on sha abc.
func earlyShaForEach() ir.Step {
	b := shaWait("b")
	b.WaitEvent.Early = true
	each := forEachStep(1, false, b)
	each.Timeout = time.Hour
	return each
}

// A one-hour forEach whose early wait joins a 20h Subscribe of a wait outside it times out
// at 1h, as the compiler emits it: a gate before the forEach, and a wait beside it that
// subscribes first.
func TestAForEachsTimeoutEndsAnEarlyWaitThatJoinedAnotherSubscribe(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.MatchedBy(func(in engine.SubscribeInput) bool { return in.MailboxKey.Value == "abc" })).After(20 * time.Hour).Return(nil)
	env.OnActivity(a.Subscribe, mock.Anything, mock.MatchedBy(func(in engine.SubscribeInput) bool { return in.MailboxKey.Value == "1" })).Return(nil)
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	gate := shaWait("gate")
	gate.WaitEvent.Value, gate.WaitEvent.Early = "${{ input.v }}", true
	outer := ir.Step{Name: "outer", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: 72 * time.Hour, Parallel: &ir.ParallelStep{
		Branches: [][]ir.Step{{approveAfter(env, time.Minute), shaWait("a")}, {gate, earlyShaForEach()}},
	}}
	forwardTo(env, 2*time.Minute, "gate", ciEvent("g1", "success"))
	start := env.Now()
	_, err := run(t, env, definition(outer), map[string]any{"sha": "abc", "v": "1", "prs": []any{1}})
	if took := env.Now().Sub(start); engine.ErrorType(err) != engine.ErrTimedOut || took > 2*time.Hour {
		t.Errorf("the run ended after %s with %v, want the one-hour forEach's timeout at about 1h", took, err)
	}
}

// A one-hour forEach whose own early Subscribe takes 20h times out at 1h.
func TestAForEachsTimeoutEndsItsEarlySubscribe(t *testing.T) {
	for _, keepGoing := range []bool{false, true} {
		t.Run(fmt.Sprintf("continue %v", keepGoing), func(t *testing.T) {
			env := newEnv(t, nil)
			var a *engine.Activities
			env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).After(20 * time.Hour).Return(nil)
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
			each := earlyShaForEach()
			each.ForEach.ContinueOnFailure = keepGoing
			start := env.Now()
			res, err := run(t, env, definition(each), map[string]any{"sha": "abc", "prs": []any{1, 2}})
			if took := env.Now().Sub(start); took > 2*time.Hour {
				t.Errorf("the run ended after %s, want the one-hour forEach's timeout at about 1h", took)
			}
			if !keepGoing {
				if engine.ErrorType(err) != engine.ErrTimedOut {
					t.Errorf("error = %v, want %s", err, engine.ErrTimedOut)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantItems(t, res, []string{"b"}, "skipped: skipped", "skipped: skipped")
		})
	}
}

// Waits b and c join a's Subscribe, and c in a three-hour parallel joins first. When a's
// Subscribe fails at 2h, one Subscribe goes out for both, kept as long as b, the longer,
// needs. c's parallel times out while that Subscribe is in flight, and b still gets the
// event at 40h.
func TestJoinedWaitsResubscribeOnceForTheLongestOfThem(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	var mu sync.Mutex
	var subs []engine.SubscribeInput
	start := env.Now()
	env.OnActivity(a.Subscribe, mock.Anything, mock.MatchedBy(func(in engine.SubscribeInput) bool { return in.MailboxKey.Value == "1" })).Return(nil)
	env.OnActivity(a.Subscribe, mock.Anything, mock.MatchedBy(func(in engine.SubscribeInput) bool { return in.MailboxKey.Value == "abc" })).After(2 * time.Hour).Return(func(_ context.Context, in engine.SubscribeInput) error {
		mu.Lock()
		defer mu.Unlock()
		if subs = append(subs, in); len(subs) == 1 {
			return temporal.NewNonRetryableApplicationError("the mailbox was unreachable for a day", "Unavailable", nil)
		}
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	gate := shaWait("gate")
	gate.WaitEvent.Value, gate.WaitEvent.Early = "${{ input.v }}", true
	inner := ir.Step{Name: "inner", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: 3 * time.Hour, Parallel: &ir.ParallelStep{
		Branches: [][]ir.Step{{gate, shaWait("c")}},
	}}
	outer := ir.Step{Name: "outer", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: 72 * time.Hour, Parallel: &ir.ParallelStep{
		Branches:          [][]ir.Step{{shaWait("a")}, {approveAfter(env, 2*time.Minute), shaWait("b")}, {inner}},
		ContinueOnFailure: true,
	}}
	forwardTo(env, time.Minute, "gate", ciEvent("g1", "success"))
	forwardTo(env, 40*time.Hour, "a", ciEvent("e1", "success"))
	res, err := runWith(t, env, definition(outer))
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(subs) != 2 {
		t.Fatalf("Subscribe on sha abc ran %d times, want twice: a's, then one for b and c", len(subs))
	}
	if until := subs[1].Subscriber.Until.Sub(start); until < 72*time.Hour {
		t.Errorf("the second Subscribe lasts until %s, want past b's parallel at 72h", until)
	}
	if got := res.Steps["b"].Status; got != engine.StatusSucceeded {
		t.Errorf("wait b = %s, want %s with the event at 40h", got, engine.StatusSucceeded)
	}
	if got := res.Steps["inner"].Status; got != engine.StatusTimedOut {
		t.Errorf("inner = %s, want %s", got, engine.StatusTimedOut)
	}
}

// firstEvent is the first event that a wait's output has in the run's result, or nil.
func firstEvent(output map[string]any) map[string]any {
	events, _ := output["events"].([]any)
	if len(events) == 0 {
		return nil
	}
	return events[0].(map[string]any)
}
