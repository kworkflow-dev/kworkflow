package engine_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// forwards records what a mailbox signals to runs. A run in closed answers like a run
// Temporal can no longer find.
type forwards struct {
	mu       sync.Mutex
	calls    int
	got      map[string][]string
	closed   map[string]bool
	accepted []time.Time
}

func (f *forwards) signal(_, run, _, _ string, arg any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.closed[run] {
		return errors.New("unknown external workflow execution")
	}
	w := arg.(engine.WaitEvent)
	for _, e := range w.Events {
		f.got[run] = append(f.got[run], w.Step+"/"+e.Event["id"].(string))
		f.accepted = append(f.accepted, e.Accepted)
	}
	return nil
}

func (f *forwards) to(run string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.got[run]
}

const retention = time.Hour

// acceptedAt is when the gateway accepted each mailboxEvent.
var acceptedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func mailboxEnv(t *testing.T, closed ...string) (*testsuite.TestWorkflowEnvironment, *forwards) {
	t.Helper()
	env := newEnv(t, nil)
	f := &forwards{got: map[string][]string{}, closed: map[string]bool{}}
	for _, run := range closed {
		f.closed[run] = true
	}
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.WaitEventSignal, mock.Anything).Return(f.signal)
	return env, f
}

func mailboxEvent(id string) engine.MailboxEvent {
	return engine.MailboxEvent{Event: map[string]any{"id": id, "type": "check_suite.completed"}, Retention: retention, Accepted: acceptedAt}
}

func subscriber(env *testsuite.TestWorkflowEnvironment, run string) engine.Subscriber {
	return engine.Subscriber{Run: run, Step: "ci", Until: env.Now().Add(48 * time.Hour)}
}

// at sends a signal at d after the mailbox starts. At 0 it arrives with the start, as
// Signal-With-Start delivers it.
func at(env *testsuite.TestWorkflowEnvironment, d time.Duration, signal string, arg any) {
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(signal, arg) }, d)
}

func runMailbox(t *testing.T, env *testsuite.TestWorkflowEnvironment) {
	t.Helper()
	env.ExecuteWorkflow(engine.MailboxWorkflowName, engine.MailboxState{Namespace: "ns", Source: "github", Key: "commit", Retention: 24 * time.Hour})
	if !env.IsWorkflowCompleted() {
		t.Fatal("the mailbox did not complete")
	}
}

func TestMailboxDeliversInEitherOrder(t *testing.T) {
	t.Run("event then subscribe", func(t *testing.T) {
		env, f := mailboxEnv(t)
		at(env, 0, engine.EventSignal, mailboxEvent("e1"))
		at(env, time.Minute, engine.SubscribeSignal, subscriber(env, "run/a"))
		runMailbox(t, env)
		if got := f.to("run/a"); len(got) != 1 || got[0] != "ci/e1" {
			t.Errorf("forwards = %v", got)
		}
		require.Equal(t, []time.Time{acceptedAt}, f.accepted)
	})
	t.Run("subscribe then event", func(t *testing.T) {
		env, f := mailboxEnv(t)
		at(env, 0, engine.SubscribeSignal, subscriber(env, "run/a"))
		at(env, time.Minute, engine.EventSignal, mailboxEvent("e1"))
		forwarded := growth(t, "kw_correlated_events_total", map[string]string{"namespace": "ns", "source": "github", "key": "commit", "outcome": "forwarded"})
		runMailbox(t, env)
		if got := f.to("run/a"); len(got) != 1 || got[0] != "ci/e1" {
			t.Errorf("forwards = %v", got)
		}
		require.Equal(t, []time.Time{acceptedAt}, f.accepted)
		if n := forwarded(); n != 1 {
			t.Errorf("forwarded events = %v", n)
		}
	})
}

func TestMailboxForwardsARedeliveredEventOnce(t *testing.T) {
	env, f := mailboxEnv(t)
	duplicates := growth(t, "kw_correlated_events_total", map[string]string{"outcome": "duplicate"})
	at(env, 0, engine.SubscribeSignal, subscriber(env, "run/a"))
	at(env, time.Minute, engine.EventSignal, mailboxEvent("e1"))
	at(env, 2*time.Minute, engine.EventSignal, mailboxEvent("e1"))
	runMailbox(t, env)
	if got := f.to("run/a"); len(got) != 1 {
		t.Errorf("forwards = %v", got)
	}
	if n := duplicates(); n != 1 {
		t.Errorf("duplicates = %v", n)
	}
}

func TestMailboxForwardsToEverySubscriber(t *testing.T) {
	env, f := mailboxEnv(t)
	at(env, 0, engine.SubscribeSignal, subscriber(env, "run/a"))
	at(env, time.Minute, engine.SubscribeSignal, subscriber(env, "run/b"))
	at(env, 2*time.Minute, engine.EventSignal, mailboxEvent("e1"))
	runMailbox(t, env)
	if len(f.to("run/a")) != 1 || len(f.to("run/b")) != 1 {
		t.Errorf("forwards = %v", f.got)
	}
}

// Two items of one forEach wait on one commit, each under its own path.
func TestMailboxForwardsToEveryItemOfARun(t *testing.T) {
	env, f := mailboxEnv(t)
	for _, path := range []string{"each/0/ci", "each/2/ci"} {
		sub := subscriber(env, "run/a")
		sub.Step = path
		at(env, 0, engine.SubscribeSignal, sub)
	}
	at(env, time.Minute, engine.EventSignal, mailboxEvent("e1"))
	runMailbox(t, env)
	if got := f.to("run/a"); !slices.Equal(got, []string{"each/0/ci/e1", "each/2/ci/e1"}) {
		t.Errorf("forwards = %v", got)
	}
}

func TestMailboxDoesNotForwardAnEventPastRetention(t *testing.T) {
	env, f := mailboxEnv(t)
	buffered := growth(t, "kw_correlated_events_total", map[string]string{"outcome": "buffered"})
	at(env, 0, engine.EventSignal, mailboxEvent("e1"))
	at(env, retention+time.Minute, engine.SubscribeSignal, subscriber(env, "run/a"))
	runMailbox(t, env)
	if got := f.to("run/a"); len(got) != 0 {
		t.Errorf("forwards = %v", got)
	}
	if n := buffered(); n != 1 {
		t.Errorf("buffered = %v", n)
	}
}

func TestMailboxKeepsEachEventForItsOwnRetention(t *testing.T) {
	retained := func(id string, r time.Duration) engine.MailboxEvent {
		return engine.MailboxEvent{Event: map[string]any{"id": id}, Retention: r}
	}
	t.Run("a shorter later retention", func(t *testing.T) {
		env, f := mailboxEnv(t)
		at(env, 0, engine.EventSignal, retained("e1", 3*time.Hour))
		at(env, 10*time.Minute, engine.EventSignal, retained("e2", time.Hour))
		at(env, 2*time.Hour, engine.SubscribeSignal, subscriber(env, "run/a"))
		runMailbox(t, env)
		if got := f.to("run/a"); !slices.Equal(got, []string{"ci/e1"}) {
			t.Errorf("forwards = %v, want e1 kept for its 3h", got)
		}
	})
	t.Run("a longer later retention", func(t *testing.T) {
		env, f := mailboxEnv(t)
		at(env, 0, engine.EventSignal, retained("e1", time.Hour))
		at(env, 10*time.Minute, engine.EventSignal, retained("e2", 3*time.Hour))
		at(env, 2*time.Hour, engine.SubscribeSignal, subscriber(env, "run/a"))
		runMailbox(t, env)
		if got := f.to("run/a"); !slices.Equal(got, []string{"ci/e2"}) {
			t.Errorf("forwards = %v, want e1 gone after its 1h", got)
		}
	})
	t.Run("a carried event without its own", func(t *testing.T) {
		env, f := mailboxEnv(t)
		at(env, 2*time.Hour, engine.SubscribeSignal, subscriber(env, "run/a"))
		env.ExecuteWorkflow(engine.MailboxWorkflowName, engine.MailboxState{Namespace: "ns", Source: "github", Key: "commit", Retention: 3 * time.Hour,
			Events: []engine.BufferedEvent{{ID: "e0", At: env.Now(), Event: map[string]any{"id": "e0"}}}})
		if !env.IsWorkflowCompleted() {
			t.Fatal("the mailbox did not complete")
		}
		if got := f.to("run/a"); !slices.Equal(got, []string{"ci/e0"}) {
			t.Errorf("forwards = %v, want e0 kept for the mailbox's 3h", got)
		}
	})
}

func TestMailboxDropsASubscriberWhoseRunClosed(t *testing.T) {
	env, f := mailboxEnv(t, "run/gone")
	at(env, 0, engine.SubscribeSignal, subscriber(env, "run/gone"))
	at(env, time.Minute, engine.SubscribeSignal, subscriber(env, "run/a"))
	at(env, 2*time.Minute, engine.EventSignal, mailboxEvent("e1"))
	at(env, 3*time.Minute, engine.EventSignal, mailboxEvent("e2"))
	runMailbox(t, env)
	if got := f.to("run/a"); len(got) != 2 {
		t.Errorf("forwards to the open run = %v", got)
	}
	if f.calls != 3 {
		t.Errorf("signals = %d, want the closed run tried once", f.calls)
	}
}

func TestACancelledMailboxStillDelivers(t *testing.T) {
	env, f := mailboxEnv(t)
	at(env, 0, engine.EventSignal, mailboxEvent("e1"))
	at(env, 0, engine.SubscribeSignal, subscriber(env, "run/a"))
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
	at(env, 2*time.Minute, engine.EventSignal, mailboxEvent("e2"))
	at(env, 3*time.Minute, engine.SubscribeSignal, subscriber(env, "run/b"))
	// A mailbox that never yields hangs the environment.
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		env.ExecuteWorkflow(engine.MailboxWorkflowName, engine.MailboxState{})
	}()
	select {
	case <-closed:
	case <-time.After(testutil.Scale(10 * time.Second)):
		t.Fatal("the mailbox never yielded after the cancel")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Errorf("the mailbox ended with %v", err)
	}
	for _, run := range []string{"run/a", "run/b"} {
		if got := f.to(run); !slices.Equal(got, []string{"ci/e1", "ci/e2"}) {
			t.Errorf("forwards to %s = %v, want both events", run, got)
		}
	}
}

func TestMailboxCompletesWhenIdle(t *testing.T) {
	t.Run("after its last event expires", func(t *testing.T) {
		env, _ := mailboxEnv(t)
		at(env, 0, engine.EventSignal, mailboxEvent("e1"))
		start := env.Now()
		runMailbox(t, env)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
		if took := env.Now().Sub(start); took < retention {
			t.Errorf("completed after %s, before the event's %s retention", took, retention)
		}
	})
	t.Run("after its last subscriber leaves", func(t *testing.T) {
		env, _ := mailboxEnv(t)
		s := subscriber(env, "run/a")
		at(env, 0, engine.SubscribeSignal, s)
		at(env, time.Minute, engine.UnsubscribeSignal, s)
		runMailbox(t, env)
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("after a subscriber's Until", func(t *testing.T) {
		env, _ := mailboxEnv(t)
		s := subscriber(env, "run/a")
		s.Until = env.Now().Add(3 * time.Hour)
		at(env, 0, engine.SubscribeSignal, s)
		start := env.Now()
		runMailbox(t, env)
		if took := env.Now().Sub(start); took < 3*time.Hour {
			t.Errorf("completed after %s", took)
		}
	})
}

// Two waits on one feed send Subscribes, and the first's retry lands after the second.
func TestMailboxKeepsTheLaterUntilOfTwoSubscribes(t *testing.T) {
	env, f := mailboxEnv(t)
	start := env.Now()
	first := engine.Subscriber{Run: "run/a", Step: "ci", Until: start.Add(3 * time.Hour)}
	retry := engine.Subscriber{Run: "run/a", Step: "ci", Until: start.Add(2 * time.Hour)}
	at(env, 0, engine.SubscribeSignal, first)
	at(env, time.Minute, engine.SubscribeSignal, retry)
	// An event past the retry's Until and before the first's, with a retention that ends
	// before the first's Until, so a mailbox that dropped the subscriber ends sooner.
	short := engine.MailboxEvent{Event: map[string]any{"id": "e1"}, Retention: 30 * time.Minute, Accepted: acceptedAt}
	at(env, 150*time.Minute, engine.EventSignal, short)
	runMailbox(t, env)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if got := f.to("run/a"); !slices.Equal(got, []string{"ci/e1"}) {
		t.Errorf("forwards = %v, want the event forwarded to the run", got)
	}
	if took := env.Now().Sub(start); took < 3*time.Hour {
		t.Errorf("completed after %s, before the later Until", took)
	}
}

func TestMailboxBufferIsBounded(t *testing.T) {
	t.Run("by count", func(t *testing.T) {
		env, f := mailboxEnv(t)
		dropped := growth(t, "kw_correlated_events_total", map[string]string{"key": "commit", "outcome": "dropped"})
		at(env, 0, engine.SubscribeSignal, subscriber(env, "run/live"))
		for i := range 150 {
			at(env, time.Duration(i+1)*time.Second, engine.EventSignal, mailboxEvent(fmt.Sprint("e", i)))
		}
		at(env, time.Hour/2, engine.SubscribeSignal, subscriber(env, "run/late"))
		runMailbox(t, env)
		if got := f.to("run/live"); len(got) != 150 {
			t.Errorf("the live subscriber got %d events, want all 150", len(got))
		}
		if got := f.to("run/late"); len(got) != 100 || got[0] != "ci/e50" || got[99] != "ci/e149" {
			t.Errorf("the late subscriber got %d events from %v, want the newest 100", len(got), got[:1])
		}
		if n := dropped(); n != 50 {
			t.Errorf("dropped = %v", n)
		}
	})
	t.Run("by size", func(t *testing.T) {
		env, f := mailboxEnv(t)
		dropped := growth(t, "kw_correlated_events_total", map[string]string{"key": "commit", "outcome": "dropped"})
		big := func(id string, size int) engine.MailboxEvent {
			e := mailboxEvent(id)
			e.Event["data"] = strings.Repeat("x", size)
			return e
		}
		at(env, 0, engine.SubscribeSignal, subscriber(env, "run/live"))
		for i := range 5 {
			at(env, time.Duration(i+1)*time.Second, engine.EventSignal, big(fmt.Sprint("e", i), 300<<10))
		}
		at(env, time.Minute, engine.EventSignal, big("huge", 2<<20))
		at(env, time.Hour/2, engine.SubscribeSignal, subscriber(env, "run/late"))
		runMailbox(t, env)
		if got := f.to("run/live"); len(got) != 6 {
			t.Errorf("the live subscriber got %v, want all 6", got)
		}
		// Three 300 KB events fit in 1 MB. The 2 MB one is over the cap on its own.
		if got := f.to("run/late"); !slices.Equal(got, []string{"ci/e2", "ci/e3", "ci/e4"}) {
			t.Errorf("the late subscriber got %v", got)
		}
		if n := dropped(); n != 3 {
			t.Errorf("dropped = %v", n)
		}
	})
}

func TestMailboxEvictsTheEventThatExpiresSoonest(t *testing.T) {
	env, f := mailboxEnv(t)
	dropped := growth(t, "kw_correlated_events_total", map[string]string{"key": "commit", "outcome": "dropped"})
	for i := range 100 {
		at(env, time.Duration(i)*time.Second, engine.EventSignal, engine.MailboxEvent{Event: map[string]any{"id": fmt.Sprint("e", i)}, Retention: 24 * time.Hour})
	}
	at(env, 101*time.Second, engine.EventSignal, engine.MailboxEvent{Event: map[string]any{"id": "short"}, Retention: time.Second})
	at(env, time.Hour, engine.SubscribeSignal, subscriber(env, "run/late"))
	runMailbox(t, env)
	got := f.to("run/late")
	if len(got) != 100 || got[0] != "ci/e0" || slices.Contains(got, "ci/short") {
		t.Errorf("the late subscriber got %d events from %v, want e0 to e99 and not the 1s event", len(got), got[:min(2, len(got))])
	}
	if n := dropped(); n != 1 {
		t.Errorf("dropped = %v", n)
	}
}

func TestMailboxEvictsABufferedEventThatExpiresSoonest(t *testing.T) {
	env, f := mailboxEnv(t)
	dropped := growth(t, "kw_correlated_events_total", map[string]string{"key": "commit", "outcome": "dropped"})
	for i := range 50 {
		at(env, time.Duration(i)*time.Second, engine.EventSignal, engine.MailboxEvent{Event: map[string]any{"id": fmt.Sprint("e", i)}, Retention: 24 * time.Hour})
	}
	at(env, 50*time.Second, engine.EventSignal, engine.MailboxEvent{Event: map[string]any{"id": "short"}, Retention: time.Hour})
	for i := 50; i < 100; i++ {
		at(env, time.Duration(i+1)*time.Second, engine.EventSignal, engine.MailboxEvent{Event: map[string]any{"id": fmt.Sprint("e", i)}, Retention: 24 * time.Hour})
	}
	at(env, 200*time.Second, engine.SubscribeSignal, subscriber(env, "run/late"))
	runMailbox(t, env)
	got := f.to("run/late")
	if len(got) != 100 || got[0] != "ci/e0" || got[99] != "ci/e99" || slices.Contains(got, "ci/short") {
		t.Errorf("the late subscriber got %d events from %v, want e0 to e99 without the 1h event", len(got), got[:min(2, len(got))])
	}
	if n := dropped(); n != 1 {
		t.Errorf("dropped = %v", n)
	}
}

func TestMailboxContinuesAsNewWithItsState(t *testing.T) {
	env, _ := mailboxEnv(t)
	env.SetContinueAsNewSuggested(true)
	at(env, 0, engine.EventSignal, mailboxEvent("e1"))
	at(env, 0, engine.SubscribeSignal, subscriber(env, "run/a"))
	runMailbox(t, env)
	can, ok := errors.AsType[*workflow.ContinueAsNewError](env.GetWorkflowError())
	if !ok {
		t.Fatalf("error = %v, want continue-as-new", env.GetWorkflowError())
	}
	var next engine.MailboxState
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &next); err != nil {
		t.Fatal(err)
	}
	if len(next.Events) != 1 || next.Events[0].ID != "e1" || len(next.Subscribers) != 1 || next.Events[0].Retention != retention || next.Key != "commit" {
		t.Errorf("carried state = %+v", next)
	}
}
