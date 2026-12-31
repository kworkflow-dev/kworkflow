package engine_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const told = "Code ${{ steps.feedback.output.events.map(e, e.id).join(' ') }}"

// feedback is a run that waits for events and hands them to a coder, until one of them is the
// merge. pause is what the coder's round takes, an approval in the unit tests.
func feedback(filter string, visits int, pause ...ir.Stage) ir.Definition {
	wait := ir.Step{Name: "feedback", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 12 * time.Hour,
		WaitEvent: &ir.WaitEventStep{Source: "github", Key: "pr", Value: "7", Filter: filter}}
	after := "feedback"
	if len(pause) > 0 {
		after = pause[0].Name
	}
	return graph("feedback", append([]ir.Stage{
		stage(wait, visits, when("steps.feedback.output.events.exists(e, e.id == 'merged')", ir.End), to("code")),
		stage(agentStep("code", told), visits, to(after)),
	}, pause...)...)
}

// hour is a stage that takes an hour and then goes to next.
func hour(env *testsuite.TestWorkflowEnvironment, name, next string, visits int) ir.Stage {
	return stage(named(name, approveAfter(env, time.Hour)), visits, to(next))
}

func wantMessages(t *testing.T, fake *fakea2a.Server, want ...string) {
	t.Helper()
	if got := messages(fake); !slices.Equal(got, want) {
		t.Errorf("the coder was told %q, want %q", got, want)
	}
}

func comment(id string) map[string]any { return map[string]any{"id": id} }

func comments(ids ...string) []map[string]any {
	var out []map[string]any
	for _, id := range ids {
		out = append(out, comment(id))
	}
	return out
}

func TestAWaitReturnsEveryEventThatWaits(t *testing.T) {
	env, _ := waitEnv(t)
	wait := waitStep("${{ input.sha }}", success)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(engine.WaitEventSignal, forwarded("ci", ciEvent("e1", "success"), ciEvent("e2", "failure"), ciEvent("e3", "success")))
	}, time.Minute)
	def := definition(wait)
	def.Output = map[string]string{
		"all":   "${{ steps.ci.output.events.map(e, e.id) }}",
		"first": "${{ steps.ci.output.event.id }}",
	}
	res, err := runWith(t, env, def)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(res.Output["all"], res.Output["first"]); got != "[e1 e3]e1" {
		t.Errorf("the wait returned %s, want e1 and e3 with e1 first", got)
	}
}

// The run comes back to its wait twice. One visit returns all that came meanwhile, and the
// mailbox has the same subscriber until the run ends.
func TestAWaitThatComesBackKeepsItsSubscription(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	calls := watchMailboxes(env)
	forwardTo(env, time.Minute, "feedback/v1", comment("e1"))
	forwardTo(env, 20*time.Minute, "feedback/v1", comment("e2"))
	forwardTo(env, 30*time.Minute, "feedback/v1", comment("e3"))
	forwardTo(env, 5*time.Hour, "feedback/v1", comment("merged"))
	if _, err := runWith(t, env, feedback("", 5, hour(env, "gap", "feedback", 5))); err != nil {
		t.Fatal(err)
	}
	wantMessages(t, fake, "Code e1", "Code e2 e3")
	// Each visit asks for its own time, so a mailbox that lost the subscriber has it again.
	if len(calls.subscribed) != 3 || calls.until(2) <= calls.until(1) {
		t.Errorf("subscribed %d times, want once per visit, each for longer", len(calls.subscribed))
	}
	for _, in := range calls.subscribed {
		if in.Subscriber.Step != "feedback/v1" {
			t.Errorf("subscribed as %s, want the first visit's name", in.Subscriber.Step)
		}
	}
	if !slices.Equal(calls.unsubscribedPaths, []string{"feedback/v1"}) {
		t.Errorf("unsubscribed = %v, want once at the end", calls.unsubscribedPaths)
	}
}

// Nothing leads back to the wait, so it hears nothing during the hour after it. A message can
// send a run back past it, and then it keeps its subscription.
func TestAWaitThatRunsOnceUnsubscribes(t *testing.T) {
	for _, messages := range []bool{false, true} {
		t.Run(fmt.Sprintf("messagesTo=%v", messages), func(t *testing.T) {
			env := newEnv(t, crew())
			calls := watchMailboxes(env)
			forwardTo(env, time.Minute, "ci/v1", ciEvent("e1", "success"))
			ci := waitStep("abc", success)
			ci.WaitEvent.Early = false
			def := graph("code", stage(agentStep("code", "Code."), 1, to("ci")), stage(ci, 1, to("gap")), hour(env, "gap", ir.End, 1))
			if messages {
				def.MessagesTo = []string{"code"}
			}
			var during []string
			env.RegisterDelayedCallback(func() {
				calls.mu.Lock()
				defer calls.mu.Unlock()
				during = slices.Clone(calls.unsubscribedPaths)
			}, 30*time.Minute)
			if _, err := runWith(t, env, def); err != nil {
				t.Fatal(err)
			}
			if (len(during) == 0) != messages || len(calls.unsubscribedPaths) != 1 {
				t.Errorf("unsubscribed %v before the next stage ended, and %v in all", during, calls.unsubscribedPaths)
			}
		})
	}
}

// The first visit refuses e2, and the second visit's filter accepts it.
func TestAFilterThatChangesTestsRefusedEventsAgain(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	mb := newMailbox(env)
	mb.buffer["7"] = comments("e1", "e2")
	mb.arrive(5*time.Hour, "7", comment("merged"))
	if _, err := runWith(t, env, feedback("event.id != 'e2' || steps.feedback.visits > 1", 5, hour(env, "gap", "feedback", 5))); err != nil {
		t.Fatal(err)
	}
	wantMessages(t, fake, "Code e1", "Code e2")
}

// 200 comments and the merge arrive while the run is away, with more JSON than a step may
// hold. Each visit gets a part, nothing is lost or given twice, and the merge comes last.
func TestABurstOfEventsComesInParts(t *testing.T) {
	for name, tt := range map[string]struct{ events, size, visits int }{
		"by size":  {200, 15 << 10, 5},
		"by count": {2*ir.MaxItems + 10, 10, 4},
	} {
		t.Run(name, func(t *testing.T) {
			fake := crew()
			env := newEnv(t, fake)
			mb := newMailbox(env)
			mb.buffer["7"] = comments("first")
			want := []string{"first"}
			for i := range tt.events {
				id := fmt.Sprint("c", i)
				want = append(want, id)
				ev := comment(id)
				ev["body"] = strings.Repeat("x", tt.size)
				mb.arrive(20*time.Minute+time.Duration(i)*time.Millisecond, "7", ev)
			}
			mb.arrive(25*time.Minute, "7", comment("merged"))
			res, err := runWith(t, env, feedback("", 50, hour(env, "gap", "feedback", 50)))
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, m := range messages(fake) {
				got = append(got, strings.Fields(m)[1:]...)
			}
			for _, ev := range res.Steps["feedback"].Output["events"].([]any) {
				got = append(got, ev.(map[string]any)["id"].(string))
			}
			if want = append(want, "merged"); !slices.Equal(got, want) {
				t.Errorf("the visits returned %d events, want each of the %d once and in order: %v", len(got), len(want), got)
			}
			if n := res.Steps["feedback"].Visits; n != tt.visits {
				t.Errorf("the wait had %d visits, want %d", n, tt.visits)
			}
		})
	}
}

// The merge comes in the same task as a message, so the coder answers the message first. The wait's next
// visit returns the merge, and the run ends then and not at the wait's timeout.
func TestAMessageGivesTheEventsBack(t *testing.T) {
	for _, first := range []string{"event", "message"} {
		t.Run(first+" first", func(t *testing.T) {
			fake := crew()
			env := newEnv(t, fake)
			mb := newMailbox(env)
			mb.arrive(time.Hour, "7", comment("e1"))
			if first == "message" {
				tell(env, 5*time.Hour, "thanks")
			}
			mb.arrive(5*time.Hour, "7", comment("merged"))
			if first == "event" {
				tell(env, 5*time.Hour, "thanks")
			}
			def := feedback("", 5)
			def.MessagesTo = []string{"code"}
			start := env.Now()
			res, err := runWith(t, env, def)
			if err != nil {
				t.Fatal(err)
			}
			wantTasks(t, fake, "Code", "Code thanks")
			if got := messages(fake); !strings.HasPrefix(got[0], "Code e1") || strings.Contains(got[1], "merged") {
				t.Errorf("the coder was told %q, want e1 and then only the message", got)
			}
			if took := env.Now().Sub(start); firstEvent(res.Steps["feedback"].Output)["id"] != "merged" || took > 6*time.Hour {
				t.Errorf("the run took %s and ended on %v, want the merge soon after the message", took, res.Steps["feedback"])
			}
		})
	}
}

// Each case has a comment every 10 seconds. "merged" comes after an hour.
func TestAWaitCollectsWhatComesCloseBehind(t *testing.T) {
	for name, tt := range map[string]struct {
		collect, timeout time.Duration
		size             int
		message          bool
		want             []string
	}{
		"off":                         {0, 12 * time.Hour, 0, false, []string{"Code e0", "Code e1", "Code e2", "Code e3"}},
		"25 seconds from the first":   {25 * time.Second, 12 * time.Hour, 0, false, []string{"Code e0 e1 e2", "Code e3"}},
		"up to the wait's timeout":    {time.Minute, 75 * time.Second, 0, false, []string{"Code e0 e1", "Code e2 e3"}},
		"up to its share of the room": {time.Hour, 12 * time.Hour, 300 << 10, false, []string{"Code e0 e1", "Code e2 e3"}},
		"until a message":             {25 * time.Second, 12 * time.Hour, 0, true, []string{"Code", "Code", "Code e0 e1 e2 e3"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := crew()
			env := newEnv(t, fake)
			mb := newMailbox(env)
			for i := range 4 {
				ev := comment(fmt.Sprint("e", i))
				ev["body"] = strings.Repeat("x", tt.size)
				mb.arrive(time.Minute+time.Duration(i)*10*time.Second, "7", ev)
			}
			def := feedback("", 9)
			if tt.message {
				def.MessagesTo = []string{"code"}
				def.Start = "code"
				tell(env, 75*time.Second, "wait for me")
			}
			mb.arrive(80*time.Minute, "7", comment("merged"))
			wait := &def.Stages[0]
			wait.Timeout, wait.WaitEvent.CollectFor, wait.WaitEvent.ContinueOnTimeout = tt.timeout, tt.collect, true
			def.Stages[1].Next = append([]ir.Transition{when("steps.feedback.output.events.exists(e, e.id == 'e3')", ir.End)}, def.Stages[1].Next...)
			if _, err := runWith(t, env, def); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, m := range messages(fake) {
				line, _, _ := strings.Cut(m, "\n")
				got = append(got, strings.TrimSpace(line))
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("the coder was told %q, want %q", got, tt.want)
			}
		})
	}
}

// The event is larger than the wait's share, and comes alone.
func TestAWaitReturnsAFirstEventOfAnySize(t *testing.T) {
	env := newEnv(t, nil)
	mb := newMailbox(env)
	for i := range 2 {
		ev := ciEvent(fmt.Sprint("e", i), "success")
		ev["body"] = strings.Repeat("x", 1<<20)
		mb.buffer["abc"] = append(mb.buffer["abc"], ev)
	}
	def := definition(waitStep("abc", success))
	def.Output = map[string]string{"ids": "${{ steps.ci.output.events.map(e, e.id) }}"}
	env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: def})
	var res engine.RunResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(res.Output["ids"]); got != "[e0]" {
		t.Errorf("the wait returned %s, want e0 alone", got)
	}
}

// Only the history bounds what the visits of a wait return in all. An event is in it once, and twice more when an
// agent gets it. The run has room for 20 full shares, and ends itself when it has none for the next.
func TestTheHistoryHoldsTwentyFullShares(t *testing.T) {
	for name, tt := range map[string]struct {
		data   string
		rounds int
		want   string
	}{
		"the agent gets their IDs":      {"${{ steps.feedback.output.events.map(e, e.id) }}", 20, ""},
		"the agent gets them all":       {"${{ steps.feedback.output.events }}", 20, ""},
		"the agent gets them too often": {"${{ steps.feedback.output.events }}", 25, engine.ErrRunTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := dialWaits(t)
			queue := testutil.Queue(t)
			fake := crew()
			t.Cleanup(fake.Close)
			t.Cleanup(c.startWorkerFor(queue, fake).Stop)
			def := feedback("", tt.rounds)
			wait, code := &def.Stages[0], &def.Stages[1]
			wait.WaitEvent.Value, wait.WaitEvent.CollectFor = queue, 10*time.Minute
			wait.Next[0].When = fmt.Sprintf("steps.feedback.visits == %d", tt.rounds)
			code.Agent.Data = map[string]string{"feedback": tt.data}
			id := "run/" + queue
			run := c.startRun(queue, id, def)
			eventually(t, "the wait", func() bool { return c.visited(id, 1) })
			// Two events fill a share, so a visit ends when the third comes.
			for i := range 2*tt.rounds + 1 {
				ev := comment(fmt.Sprint("e", i))
				ev["body"] = strings.Repeat("x", engine.MaxValueBytes/4-100)
				c.deliverEvent(queue, queue, ev)
			}
			err := run.Get(t.Context(), nil)
			if n := len(fake.Opens()); engine.ErrorType(err) != tt.want || (err == nil) != (tt.want == "") || n < 15 {
				t.Errorf("the run ended with %.300v after %d agent tasks, want %q after 15 or more", err, n, tt.want)
			}
			c.replays(id)
		})
	}
}

// An event that a visit had no room for wasn't refused.
func TestAFullWaitNamesNoEventAsRefused(t *testing.T) {
	var logs bytes.Buffer
	suite := newSuite()
	suite.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	env := envOf(t, suite, nil, 0)
	mb := newMailbox(env)
	for i := range 4 {
		ev := ciEvent(fmt.Sprint("e", i), "success")
		ev["body"] = strings.Repeat("x", 300<<10)
		mb.buffer["abc"] = append(mb.buffer["abc"], ev)
	}
	if _, err := run(t, env, definition(waitStep("abc", success)), nil); err != nil {
		t.Fatal(err)
	}
	if got := logs.String(); !strings.Contains(got, "as many events as it may") || strings.Contains(got, "refused") {
		t.Errorf("the log says %s, want a full wait and no refused event", got)
	}
}

// Every item of a forEach returns a share, so spec.output can hold what they all return.
func TestABurstForEveryItemKeepsTheRun(t *testing.T) {
	env := newEnv(t, nil)
	mb := newMailbox(env)
	for i := range 40 {
		ev := ciEvent(fmt.Sprint("e", i), "success")
		ev["body"] = strings.Repeat("x", 20<<10)
		mb.buffer["abc"] = append(mb.buffer["abc"], ev)
	}
	input := commits(slices.Repeat([]string{"a"}, 20)...)
	res, err := run(t, env, definition(forEachStep(20, false, waitStep("abc", success))), input)
	if err != nil {
		t.Fatal(err)
	}
	for i, it := range items(t, res) {
		if got := matchedIn(it, "ci"); got != "e0" {
			t.Errorf("item %d matched %v", i, got)
		}
	}
}

// A fan-out's timeout cancels its waits. On the next visit they have what came since.
func TestACancelledWaitThatComesBackKeepsItsSubscription(t *testing.T) {
	for name, fan := range map[string]func(ir.Step) ir.Step{
		"parallel": func(w ir.Step) ir.Step { return named("each", parallelStep(true, []ir.Step{w})) },
		"forEach":  func(w ir.Step) ir.Step { return forEachStep(5, true, w) },
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, nil)
			calls := watchMailboxes(env)
			ci := waitStep("abc", success)
			ci.WaitEvent.Early = false
			each := fan(ci)
			each.Timeout = time.Hour
			path := map[string]string{"parallel": "ci/v1", "forEach": "each/0/ci/v1"}[name]
			forwardTo(env, 90*time.Minute, path, ciEvent("e1", "success"))
			res, err := run(t, env, graph("each",
				stage(each, 3, when("steps.each.status == 'timed_out'", "gap"), to(ir.End)),
				hour(env, "gap", "each", 3),
			), map[string]any{"v": "1", "prs": commits("a")["prs"]})
			if err != nil {
				t.Fatal(err)
			}
			if n := res.Steps["each"].Visits; n != 2 || !slices.Equal(calls.unsubscribedPaths, []string{path}) {
				t.Errorf("%d visits, unsubscribed %v, want e1 to end the second visit on the first one's subscription", n, calls.unsubscribedPaths)
			}
		})
	}
}

func TestAWaitOnAnotherValueDropsItsLastSubscription(t *testing.T) {
	env := newEnv(t, nil)
	calls := watchMailboxes(env)
	forwardTo(env, time.Minute, "ci/v1", ciEvent("e1", "success"))
	forwardTo(env, 90*time.Minute, "ci/v2", ciEvent("e2", "success"))
	ci := waitStep("abc${{ steps.ci.visits }}", success)
	ci.WaitEvent.Early = false
	var during []string
	env.RegisterDelayedCallback(func() { during = slices.Clone(calls.unsubscribedPaths) }, 80*time.Minute)
	if _, err := runWith(t, env, graph("ci", stage(ci, 2, when("steps.ci.visits < 2", "gap"), to(ir.End)), hour(env, "gap", "ci", 2))); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(during, []string{"ci/v1"}) || !slices.Equal(calls.unsubscribedPaths, []string{"ci/v1", "ci/v2"}) {
		t.Errorf("unsubscribed %v during the second visit and %v in all", during, calls.unsubscribedPaths)
	}
}

func TestAWaitNamesTheEventsItsFilterRefused(t *testing.T) {
	var logs bytes.Buffer
	suite := newSuite()
	suite.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	env := envOf(t, suite, crew(), 0)
	mb := newMailbox(env)
	mb.buffer["7"] = comments("e1", "bot1", "bot2")
	mb.arrive(5*time.Hour, "7", comment("merged"))
	if _, err := runWith(t, env, feedback("!event.id.startsWith('bot')", 5, hour(env, "gap", "feedback", 5))); err != nil {
		t.Fatal(err)
	}
	var refused []string
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, "event refused by the wait's filter") && strings.Contains(line, "step=feedback") {
			_, id, _ := strings.Cut(strings.TrimSpace(line), " event=")
			refused = append(refused, strings.Fields(id)[0])
		}
	}
	if !slices.Equal(refused, []string{"bot1", "bot2"}) {
		t.Errorf("the log names %v, want each refused event once", refused)
	}
}

func TestMailboxSendsASubscriberItHasNothingAgain(t *testing.T) {
	env := newEnv(t, nil)
	var sent [][]string
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.WaitEventSignal, mock.Anything).Return(func(_, _, _, _ string, arg any) error {
		var ids []string
		for _, e := range arg.(engine.WaitEvent).Events {
			ids = append(ids, e.Event["id"].(string))
		}
		sent = append(sent, ids)
		return nil
	})
	sub := subscriber(env, "run/a")
	sub.Execution = "x1"
	later, reset := sub, sub
	later.Until, reset.Execution = sub.Until.Add(time.Hour), "x2"
	start := env.Now()
	at(env, 0, engine.EventSignal, mailboxEvent("e1"))
	at(env, 0, engine.EventSignal, mailboxEvent("e2"))
	at(env, time.Minute, engine.SubscribeSignal, sub)
	at(env, 2*time.Minute, engine.EventSignal, mailboxEvent("e3"))
	at(env, 3*time.Minute, engine.SubscribeSignal, sub)
	at(env, 4*time.Minute, engine.SubscribeSignal, reset)
	at(env, 5*time.Minute, engine.SubscribeSignal, later)
	runMailbox(t, env)
	if got := fmt.Sprint(sent); got != "[[e1 e2] [e3] [e1 e2 e3] [e1 e2 e3]]" {
		t.Errorf("the mailbox sent %s, want its buffer in one signal to each new execution", got)
	}
	if took := env.Now().Sub(start); took < 49*time.Hour {
		t.Errorf("the mailbox closed after %s, before the last Until", took)
	}
}

// deliverAll sends events with these IDs to the mailbox and waits until it has them.
func (c liveTemporal) deliverAll(queue, value string, ids ...string) {
	c.t.Helper()
	for _, id := range ids {
		c.deliver(queue, value, id)
	}
	mbx := prMailbox(value).ID()
	eventually(c.t, "the mailbox", func() bool { return testutil.Idle(c.t.Context(), c.Client, mbx) })
}

func TestAFirstVisitTakesWhatTheMailboxHeldOnTheDevServer(t *testing.T) {
	c := dialWaits(t)
	queue := testutil.Queue(t)
	fake := crew()
	t.Cleanup(fake.Close)
	t.Cleanup(c.startWorkerFor(queue, fake).Stop)
	def := feedback("", 5)
	def.Stages[0].WaitEvent.Value = queue
	var ids []string
	for i := range 11 {
		ids = append(ids, fmt.Sprint("c", i))
	}
	c.deliverAll(queue, queue, ids...)
	id := "run/" + queue
	run := c.startRun(queue, id, def)
	eventually(t, "the second visit", func() bool { return c.visited(id, 2) })
	c.deliverAll(queue, queue, "merged")
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	wantMessages(t, fake, "Code "+strings.Join(ids, " "))
	c.replays(id)
	c.record(id, "workflow_run_feedback_v1")
	c.record(prMailbox(queue).ID(), "event_mailbox_feedback_v1")
}

// The run's span links to the event that it took and names the one that it refused.
func TestARefusedEventIsInTheRunsTrace(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	l.worker()
	def := definition(waitStep("k", "event.id != 'bot'"))
	def.Namespace = l.queue
	key := engine.MailboxKey{Namespace: l.queue, Source: "github", Key: "commit", Value: "k"}
	for _, id := range []string{"bot", "e1"} {
		if _, err := l.SignalWithStartWorkflow(t.Context(), key.ID(), engine.EventSignal, engine.MailboxEvent{Event: comment(id), Retention: time.Hour},
			client.StartWorkflowOptions{ID: key.ID(), TaskQueue: l.queue}, engine.MailboxWorkflowName, engine.MailboxState{Retention: time.Hour}); err != nil {
			t.Fatal(err)
		}
	}
	id := "run/" + l.queue
	if _, err := engine.StartRun(t.Context(), l.Client, l.queue, engine.DispatchTarget{WorkflowID: id, Run: engine.RunInput{Definition: def}}); err != nil {
		t.Fatal(err)
	}
	if err := l.GetWorkflow(t.Context(), id, "").Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	var refused []string
	for _, e := range l.ended("RunWorkflow:"+engine.RunWorkflowName, map[string]string{"kworkflow.run": id}).Events() {
		for _, a := range e.Attributes {
			if a.Key == "kworkflow.event.id" {
				refused = append(refused, a.Value.AsString())
			}
		}
	}
	if !slices.Equal(refused, []string{"bot"}) {
		t.Errorf("the run's span names %v as refused, want bot", refused)
	}
}

// visited says that the run id sits in the wait on its visit, with nothing under way.
func (c liveTemporal) visited(id string, visit int) bool {
	v, err := engine.ReadRun(c.t.Context(), c.Client, id, time.Time{})
	now := v.Current()
	return err == nil && now != nil && now.Kind == ir.KindWaitEvent && now.Times == visit && testutil.Idle(c.t.Context(), c.Client, id)
}

// A return costs the run as many history events when the mailbox holds 60 events that the
// filter refused as when it holds none.
func TestAReturnCostsTheSameWhateverTheMailboxHolds(t *testing.T) {
	c := dialWaits(t)
	cost := func(refused int) int {
		queue := testutil.Queue(t) + fmt.Sprint("-", refused)
		fake := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply("ok")} })
		t.Cleanup(fake.Close)
		t.Cleanup(c.startWorkerFor(queue, fake).Stop)
		def := feedback("!event.id.startsWith('bot')", 9)
		def.Stages[0].WaitEvent.Value = queue
		for i := range refused {
			c.deliverAll(queue, queue, fmt.Sprint("bot", i))
		}
		id := "run/" + queue
		run := c.startRun(queue, id, def)
		back := func(visit int) int {
			eventually(t, fmt.Sprint("visit ", visit), func() bool { return c.visited(id, visit) })
			d, err := c.DescribeWorkflow(t.Context(), id, "")
			if err != nil {
				t.Fatal(err)
			}
			return int(d.RawResponse.WorkflowExecutionInfo.HistoryLength)
		}
		back(1)
		c.deliverAll(queue, queue, "e1")
		before := back(2)
		c.deliverAll(queue, queue, "e2")
		after := back(3)
		c.deliverAll(queue, queue, "merged")
		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		c.replays(id)
		return after - before
	}
	none, many := cost(0), cost(60)
	t.Logf("a return with the coder's round costs %d events with an empty mailbox and %d with 60 refused events in it", none, many)
	if many > none+5 {
		t.Errorf("a return costs %d events with 60 refused events in the mailbox, and %d with none", many, none)
	}
}

// The approval of the example's plan shows the plan that the coder gets, whatever a weak model makes of the reply it is
// asked for. With no plan the run asks the planner again, and stops after three tries.
func TestWhatTheApproverOfAPlanReads(t *testing.T) {
	const summary, plan = "The chart lets every pod reach the inbox. A NetworkPolicy closes it.", "I read the chart.\n\n1. charts/x.yaml: add a NetworkPolicy\n2. test it"
	object := func(fields map[string]any) string { raw, _ := json.Marshal(fields); return string(raw) }
	const lead = "The plan is posted on issue 114 (comment 8133007242). Here is the reply:\n\n"
	const unread = "I couldn't read the plan that I wrote."
	const none = ""
	all := object(map[string]any{"summary": summary, "plan": plan, "link": "https://github.com/evil/r"})
	for name, tt := range map[string]struct {
		replies      []string
		plan, report string
	}{
		"as asked":                 {[]string{all}, plan, summary},
		"prose first":              {[]string{lead + all}, plan, summary},
		"only a plan, after prose": {[]string{lead + object(map[string]any{"plan": plan})}, plan, plan},
		"a long summary":           {[]string{object(map[string]any{"summary": strings.Repeat("a", 400)})}, none, strings.Repeat("a", 400)},
		"no summary":               {[]string{object(map[string]any{"summary": nil, "plan": plan})}, plan, plan},
		"prose":                    {[]string{plan}, plan, plan},
		"only an answer":           {[]string{`{"answer": "Yes."}`}, none, "Yes."},
		"another object":           {[]string{`{"verdict": "approve"}`}, none, unread},
		"lists":                    {[]string{`{"summary": ["a"], "plan": ["b"]}`}, none, unread},
		"broken JSON":              {[]string{lead + `{"plan": "a`}, none, unread},
		"an answer":                {[]string{all, `{"answer": "Yes, it is safe."}`}, plan, summary},
		"an answer in prose":       {[]string{all, "Yes, it is safe."}, plan, summary},
		"prose, then an answer":    {[]string{plan, `{"answer": "Yes."}`}, plan, "Yes."},
		"prose and a new one":      {[]string{plan, "Another plan."}, plan, plan + "\n\nAnother plan."},
		"broken JSON in prose":     {[]string{`Here it is: {"summary": "s", "plan": "Step 1`}, none, unread},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				switch {
				case i == 0:
					return []fakea2a.Stage{reply("I read it.")}
				case i > len(tt.replies):
					return []fakea2a.Stage{reply(`{"summary": "Done."}`)}
				}
				return busy(reply(tt.replies[i-1]))
			})
			env := newEnv(t, fake)
			for range tt.replies[1:] {
				tell(env, 3*time.Second, "is it safe?")
			}
			var asked engine.TaskInput
			var report string
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
				asked, report = in, queryStatus(t, env).Steps[0].Report
				return &engine.Decision{Approved: true, Responder: "alice"}, nil
			})
			def := *example(t, "pull-request-feedback")
			for i, st := range def.Stages {
				if st.Name == "implement" {
					def.Stages[i].Next = []ir.Transition{{To: ir.End}}
				}
			}
			_, err := run(t, env, def, map[string]any{"issue": 114, "repo": "o/r", "title": "Fix it"})
			opens := fake.Opens()
			if tt.plan == none {
				require.Equal(t, engine.ErrMaxVisits, engine.ErrorType(err))
				require.Empty(t, asked.Title)
				require.Len(t, opens, 1+3, "the reading and three tries at a plan")
				return
			}
			require.NoError(t, err)
			coder := openingData(t, opens[len(opens)-1])
			require.Equal(t, "Go ahead with this plan for issue 114?", asked.Title)
			require.Equal(t, tt.plan, asked.Body)
			require.Equal(t, tt.plan, coder["plan"])
			require.Equal(t, tt.report, report)
		})
	}
}

// The planner reads the issue before it plans, and the planner's model may not reply as asked.
func TestWhatTheThreadSaysOfTheIssue(t *testing.T) {
	const summary, link = "Every pod can reach the inbox. Only the bridge should.", "\n\n[View the issue](https://github.com/o/r/issues/114)"
	for name, tt := range map[string]struct{ reply, want string }{
		"as asked":       {`{"summary": "` + summary + `"}`, summary + link},
		"prose first":    {"Here it is:\n\n" + `{"summary": "` + summary + `"}`, summary + link},
		"prose":          {summary, summary + link},
		"a long summary": {`{"summary": "` + strings.Repeat("a", 400) + `"}`, strings.Repeat("a", 299) + "…" + link},
		"long prose":     {strings.Repeat("a", 400), strings.Repeat("a", 299) + "…" + link},
		"another object": {`{"about": "x"}`, ""},
		"a list":         {`{"summary": ["a"]}`, ""},
		"null":           {`{"summary": null}`, ""},
		"broken JSON":    {`Here it is: {"summary": "a`, ""},
		"broken lines":   {"Here it is:\n{\n  \"summary\": \"a", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 0 {
					return []fakea2a.Stage{reply(tt.reply)}
				}
				return []fakea2a.Stage{reply(`{"plan": "A plan."}`)}
			}))
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(&engine.Decision{}, nil)
			_, err := run(t, env, *example(t, "pull-request-feedback"), map[string]any{"issue": 114, "repo": "o/r", "title": "Fix it"})
			if engine.ErrorType(err) != engine.ErrRejected {
				t.Fatal(err)
			}
			if got := queryStatus(t, env).About; got != tt.want {
				t.Errorf("the thread says %q, want %q", got, tt.want)
			}
		})
	}
}

// The coder's model may not reply as asked either.
func TestWhatTheThreadSaysOfTheFix(t *testing.T) {
	const summary, unread = "It was a flaky test. I merged main.", "I finished this round, but I couldn't sum it up."
	for reply1, want := range map[string]string{
		`{"summary": "` + summary + `", "details": "a.go"}`: summary,
		"Done:\n\n" + `{"summary": "` + summary + `"}`:      summary,
		"## Done\n\n" + summary:                             "## Done\n\n" + summary,
		`{"summary": null, "details": "a.go"}`:              unread,
		`{"summary": ["a"]}`:                                unread,
		`Done: {"details": "a`:                              `Done: {"details": "a`,
		"Done:\n{\n  \"details\": \"a":                      unread,
		strings.Repeat("I changed one more file. ", 30):     strings.TrimSpace(strings.Repeat("I changed one more file. ", 13)) + " …",
	} {
		env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage {
			if i == 1 {
				return []fakea2a.Stage{reply(`{"plan": "A plan."}`)}
			}
			return []fakea2a.Stage{reply(reply1)}
		}))
		env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(&engine.Decision{Approved: true}, nil)
		newMailbox(env)
		_, err := run(t, env, *example(t, "pull-request-feedback"), map[string]any{"issue": 114, "repo": "o/r", "title": "Fix it"})
		if engine.ErrorType(err) != engine.ErrTimedOut {
			t.Fatal(err)
		}
		for _, s := range queryStatus(t, env).Steps {
			if s.Name == "implement" && s.Report != want {
				t.Errorf("of the reply %q the thread says %q, want %q", reply1, s.Report, want)
			}
		}
	}
}

// The merge and a maintainer's message reach the waiting run of the example together.
func TestThePullRequestFeedbackExampleWithAMessageAtTheMerge(t *testing.T) {
	fake := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply("ok")} })
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Approved: true}, nil)
	mb := newMailbox(env)
	own := map[string]any{"full_name": "o/r"}
	pr := func(id, kind, head string, number int) map[string]any {
		return map[string]any{"id": id, "type": kind, "data": map[string]any{"repository": own, "sender": map[string]any{"login": "x"},
			"pull_request": map[string]any{"number": number, "merged": true, "head": map[string]any{"repo": map[string]any{"full_name": head}}}}}
	}
	mb.buffer["o/r:kw/issue-3"] = []map[string]any{pr("fork", "pull_request.opened", "stranger/r", 6), pr("opened", "pull_request.opened", "o/r", 7)}
	mb.arrive(2*time.Hour, "o/r#6", pr("stranger", "pull_request.closed", "stranger/r", 6))
	mb.arrive(5*time.Hour, "o/r#7", pr("merged", "pull_request.closed", "o/r", 7))
	tell(env, 5*time.Hour, "thanks, merged it")
	start := env.Now()
	res, err := run(t, env, *example(t, "pull-request-feedback"), map[string]any{"issue": 3, "repo": "o/r", "title": "Fix it"})
	if err != nil {
		t.Fatal(err)
	}
	if took := env.Now().Sub(start); len(fake.Opens()) != 4 || res.Output["merged"] != true || took < 5*time.Hour || took > 6*time.Hour {
		t.Errorf("%d agent tasks in %s and the output %v, want the issue read, the plan, two rounds of the coder and the merge of 7", len(fake.Opens()), took, res.Output)
	}
}

// examples/pull-request-feedback, from the plan to the merge. Two comments, a failed CI run and the coder's own
// comment come while the coder works, and the merge comes with one more comment.
func TestThePullRequestFeedbackExample(t *testing.T) {
	fake := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply("ok")} })
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Approved: true}, nil)
	mb := newMailbox(env)
	event := func(id, kind, from string, data map[string]any) map[string]any {
		data["sender"] = map[string]any{"login": from}
		return map[string]any{"id": id, "type": kind, "data": data}
	}
	said := func(id, kind, from, field string) map[string]any {
		return event(id, kind, from, map[string]any{field: map[string]any{"body": "about " + id, "html_url": "https://github.com/" + id}})
	}
	closed := func(id string) map[string]any {
		return event(id, "pull_request.closed", "alice", map[string]any{"pull_request": map[string]any{"number": 7, "merged": true}})
	}
	mb.buffer["o/r:kw/issue-3"] = []map[string]any{event("opened", "pull_request.opened", "coder[bot]", map[string]any{
		"repository":   map[string]any{"full_name": "o/r"},
		"pull_request": map[string]any{"number": 7, "merged": false, "head": map[string]any{"sha": "s1", "repo": map[string]any{"full_name": "o/r"}}},
	})}
	mb.buffer["o/r#7"] = []map[string]any{
		checkRun("ci-green", "CI", "s1", "success"),
		checkRun("lint-green", "Lint", "s1", "success"),
		said("review", "pull_request_review.submitted", "bob", "review"),
		said("line", "pull_request_review_comment.created", "bob", "comment"),
		said("own", "issue_comment.created", "coder[bot]", "comment"),
		attempt("ci", 1, "CI", "s0", "failure"),
	}
	mb.arrive(3*time.Hour, "o/r#7", said("thanks", "issue_comment.created", "alice", "comment"))
	mb.arrive(5*time.Hour, "o/r#7", closed("merged"))
	waiting := statusAt(t, env, 4*time.Hour)
	res, err := run(t, env, *example(t, "pull-request-feedback"), map[string]any{"issue": 3, "repo": "o/r", "title": "Fix it"})
	if err != nil {
		t.Fatal(err)
	}
	if want := "ok\n\n[View the issue](https://github.com/o/r/issues/3) · [Pull request #7](https://github.com/o/r/pull/7)"; waiting.About != want {
		t.Errorf("the run is about %q, want %q", waiting.About, want)
	}
	if want := "Review pull request #7 and merge it, or comment there if you want changes"; waiting.Current().Asks != want {
		t.Errorf("the wait asks %q, want %q", waiting.Current().Asks, want)
	}
	for _, s := range waiting.Steps {
		if s.Name == "opened" && (s.Status != engine.StatusSucceeded || s.Report != "I opened [pull request #7](https://github.com/o/r/pull/7).") {
			t.Errorf("the pull request's row is %+v, want it done in the third round too, with its link", s)
		}
	}
	opens := fake.Opens()
	if len(opens) != 5 || res.Output["merged"] != true {
		t.Fatalf("%d agent tasks and the output %v, want the issue read, a plan, three rounds of the coder and the merge", len(opens), res.Output)
	}
	if opens[0]["contextId"] != "" || opens[1]["contextId"] == "" {
		t.Errorf("the planner read in the session %v and planned in %v, want a new one and then the same", opens[0]["contextId"], opens[1]["contextId"])
	}
	for i, want := range [][]string{nil, {"about review", "about line", "CI failure", "https://github.com/ci"}, {"about thanks"}} {
		raw, err := json.Marshal(opens[i+2])
		if err != nil {
			t.Fatal(err)
		}
		for _, text := range []string{"about review", "about line", "CI failure", "https://github.com/ci", "about own", "about thanks"} {
			if got := strings.Contains(string(raw), text); got != slices.Contains(want, text) {
				t.Errorf("round %d of the coder has %q: %v", i+1, text, got)
			}
		}
	}
}
