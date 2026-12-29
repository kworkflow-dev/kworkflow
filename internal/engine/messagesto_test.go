package engine_test

import (
	"cmp"
	"context"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// waited is a run whose coder works and then waits for an event. A message goes to the coder, which ends
// the run once the wait has its event.
func waited(value string, visits int) ir.Definition {
	wait := ir.Step{Name: "merged", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: time.Hour,
		WaitEvent: &ir.WaitEventStep{Source: "github", Key: "pr", Value: value}}
	def := graph("work",
		stage(agentStep("work", "Code it."), visits, when("steps.merged.status == 'succeeded'", ir.End), to("merged")),
		stage(wait, visits, to(ir.End)),
	)
	def.MessagesTo = []string{"work"}
	return def
}

// crew is an agent for every step: the reviewers and the reporter work for some seconds, and the others
// answer at once.
func crew() *fakea2a.Server {
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Re") {
			return busy(reply("ok"))
		}
		return []fakea2a.Stage{reply("ok")}
	}
	return fake
}

// tasks is each agent task in order, as the first word of its message and the messages in its data.
func tasks(t *testing.T, fake *fakea2a.Server) []string {
	t.Helper()
	var out []string
	for i, o := range fake.Opens() {
		word, _, _ := strings.Cut(messages(fake)[i], " ")
		out = append(out, strings.TrimSpace(word+" "+strings.Join(texts(t, o), ",")))
	}
	return out
}

func wantTasks(t *testing.T, fake *fakea2a.Server, want ...string) {
	t.Helper()
	if got := tasks(t, fake); !slices.Equal(got, want) {
		t.Errorf("the agents got %q, want %q", got, want)
	}
}

// coded is a run whose coder takes the messages. Its other stages are between, in order.
func coded(between ...ir.Step) ir.Definition {
	stages := []ir.Stage{stage(agentStep("code", "Code it."), 1, to(between[0].Name))}
	for i, step := range between {
		next := ir.End
		if i+1 < len(between) {
			next = between[i+1].Name
		}
		stages = append(stages, stage(step, 2, to(next)))
	}
	def := graph("code", stages...)
	def.MessagesTo = []string{"code"}
	return def
}

// Whatever kind of stage runs, a message waits until it is done, unless the stage only waits itself. Then
// the coder gets it before the next stage starts. No other agent does, and none has a turn for it.
func TestAMessageGoesToTheReceiverBeforeTheNextStage(t *testing.T) {
	review := []ir.Step{agentStep("tests", "Review the tests.")}
	docs := []ir.Step{agentStep("docs", "Review the docs.")}
	reviewed := []string{"Code", "Review", "Review", "Code use the helper", "Review", "Review", "Report"}
	for name, tt := range map[string]struct {
		step ir.Step
		fate engine.Fate
		want []string
	}{
		"an agent":  {agentStep("review", "Review it."), engine.FateStepEnd, []string{"Code", "Review", "Code use the helper", "Review", "Report"}},
		"parallel":  {parallelStep(false, review, docs), engine.FateStepEnd, reviewed},
		"forEach":   {forEachStep(2, false, review...), engine.FateStepEnd, reviewed},
		"waitEvent": {waitStep("abc", ""), engine.FateDiscussed, []string{"Code", "Code use the helper", "Report"}},
		"approval":  {approvalStep(false), engine.FateDiscussed, []string{"Code", "Code use the helper", "Report"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := crew()
			env := newEnv(t, fake)
			watchMailboxes(env)
			g := watchGates(env)
			g.answer(time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
			forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
			tell(env, 3*time.Second, "use the helper")
			waiting := statusAt(t, env, 2*time.Second)
			res, err := run(t, env, coded(tt.step, agentStep("report", "Report it.")), map[string]any{"v": "1", "prs": []any{1, 2}})
			if err != nil {
				t.Fatal(err)
			}
			wantTasks(t, fake, tt.want...)
			if got := (engine.RunView{RunStatus: *waiting}).Fate(1); got != tt.fate {
				t.Errorf("before the message its fate is %d, want %d", got, tt.fate)
			}
			if got := visits(res); got["code"] != 2 || got[tt.step.Name] != 2 || got["report"] != 1 {
				t.Errorf("visits = %v, want two of the coder and of the stage, and one report", got)
			}
		})
	}
}

// An agent that isn't in messagesTo leaves the messages, and the next one that is takes them (#303).
func TestAnUnlistedAgentLeavesTheMessages(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "early")
	def := graph("review",
		stage(agentStep("review", "Review it."), 1, to("report")),
		stage(agentStep("report", "Report ${{ size(steps.review.output.replies) }} reply."), 1, to("code")),
		stage(agentStep("code", "Code it."), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Review", "Report", "Code early")
	if got := messages(fake)[1]; !strings.HasPrefix(got, "Report 1 reply.") {
		t.Errorf("the reporter was told %q, want the review to have its own reply only", got)
	}
}

func TestAMessageGoesToTheReceiverBeforeTheEnd(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "one more")
	res, err := run(t, env, coded(agentStep("review", "Review it.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Code", "Review", "Code one more", "Review")
	if got := visits(res); got["code"] != 2 || got["review"] != 2 {
		t.Errorf("visits = %v, want two each", got)
	}
}

// The stage that a message ended or kept from starting says so to the coder's visit only. After that, it has
// the result again that it had before.
func TestRepliedLastsForOneVisit(t *testing.T) {
	const state = " ${{ steps.ci.status }} ${{ has(steps.ci.output.event) }}"
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	tell(env, time.Minute, "use the helper")
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	def := graph("code",
		stage(agentStep("code", "Code it:"+state), 2, when("steps.review.visits == 0 && steps.ci.status == 'replied'", "review"), to("ci")),
		stage(waitStep("abc", ""), 1, to(ir.End)),
		stage(agentStep("review", "Review it:"+state), 1, to("code")),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range messages(fake) {
		first, _, _ := strings.Cut(m, "\n")
		got = append(got, first)
	}
	want := []string{"Code it: pending false", "Code it: replied false", "Review it: pending false", "Code it: pending false"}
	if !slices.Equal(got, want) {
		t.Errorf("the agents were told %q, want %q", got, want)
	}
}

func (c liveTemporal) startRun(queue, id string, def ir.Definition) client.WorkflowRun {
	c.t.Helper()
	run, err := c.ExecuteWorkflow(c.t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	if err != nil {
		c.t.Fatal(err)
	}
	return run
}

func prMailbox(value string) engine.MailboxKey {
	return engine.MailboxKey{Namespace: "ns", Source: "github", Key: "pr", Value: value}
}

func (c liveTemporal) deliver(queue, value, id string) {
	c.t.Helper()
	c.deliverEvent(queue, value, comment(id))
}

// deliverEvent sends an event to the mailbox, as DeliverAll does.
func (c liveTemporal) deliverEvent(queue, value string, ev map[string]any) {
	c.t.Helper()
	k := prMailbox(value)
	if _, err := c.SignalWithStartWorkflow(c.t.Context(), k.ID(), engine.EventSignal,
		engine.MailboxEvent{Event: ev, Retention: time.Hour},
		client.StartWorkflowOptions{ID: k.ID(), TaskQueue: queue},
		engine.MailboxWorkflowName, engine.MailboxState{Namespace: k.Namespace, Source: k.Source, Key: k.Key, Retention: time.Hour}); err != nil {
		c.t.Fatal(err)
	}
}

// waits says that the run id waits for the event on its visit of the wait.
func (c liveTemporal) waits(id string, visit int) bool {
	v, err := engine.ReadRun(c.t.Context(), c.Client, id, time.Time{})
	return err == nil && v.Current().EndsOnMessage() && v.Current().Times == visit && testutil.Idle(c.t.Context(), c.Client, id)
}

func dialWaits(t *testing.T) liveTemporal {
	t.Helper()
	c := dialTemporal(t)
	if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")); err != nil {
		t.Fatal(err)
	}
	return c
}

// feedbackWorker runs the workflows of a run that waits, with an agent that replies "plan 1", "plan 2" and so on.
func (c liveTemporal) feedbackWorker(queue string) *fakea2a.Server {
	c.t.Helper()
	fake := planner()
	c.t.Cleanup(fake.Close)
	c.t.Cleanup(c.startWorkerFor(queue, fake).Stop)
	return fake
}

// checkFeedback wants the coder to have the message once, on its second visit, and the wait to end on its
// event. It returns how many visits the wait had.
func checkFeedback(t *testing.T, run client.WorkflowRun, opens []map[string]any) int {
	t.Helper()
	var res engine.RunResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if len(opens) != 2 || texts(t, opens[0]) != nil || !slices.Equal(texts(t, opens[1]), []string{"use the helper"}) {
		t.Fatalf("%d agent tasks, want two, the second with the message once", len(opens))
	}
	m := res.Steps["merged"]
	if m.Status != engine.StatusSucceeded || res.Steps["work"].Visits != 2 {
		t.Fatalf("merged = %+v, work visits = %d, want the event and two visits of the coder", m, res.Steps["work"].Visits)
	}
	return m.Visits
}

// The mailbox keeps an event that comes while the coder works, for the wait's next visit.
func TestAMessageEndsAWaitOnTheDevServer(t *testing.T) {
	c := dialWaits(t)
	queue := testutil.Queue(t)
	fake := c.feedbackWorker(queue)
	id := "run/" + queue
	run := c.startRun(queue, id, waited(queue, 1))
	eventually(t, "the wait", func() bool { return c.waits(id, 1) })
	if err := c.message(id, "m", "use the helper"); err != nil {
		t.Fatal(err)
	}
	c.deliver(queue, queue, "closed")
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if visits := checkFeedback(t, run, fake.Opens()); visits != 2 {
		t.Errorf("the wait had %d visits, want 2", visits)
	}
	c.replays(id)
	c.record(id, "workflow_run_message_ends_wait_v1")
}

// The message and the event are in the run's history before one workflow task, in either order. The
// coder gets the message, and then the event ends the wait's next visit and the run.
func TestAMessageAndItsEventInOneTask(t *testing.T) {
	for _, first := range []string{"event", "message"} {
		t.Run(first+" first", func(t *testing.T) {
			c := dialWaits(t)
			queue := testutil.Queue(t)
			fake := planner()
			t.Cleanup(fake.Close)
			id := "run/" + queue
			w := c.startWorkerFor(queue, fake)
			run := c.startRun(queue, id, waited(queue, 1))
			eventually(t, "the wait", func() bool { return c.waits(id, 1) })
			w.Stop()
			worker.PurgeStickyWorkflowCache()
			event := func() {
				if err := c.SignalWorkflow(t.Context(), id, "", engine.WaitEventSignal, forwarded("merged/v1", map[string]any{"id": "closed"})); err != nil {
					t.Fatal(err)
				}
			}
			if first == "event" {
				event()
			}
			sent := make(chan error, 1)
			go func() { sent <- c.message(id, "m", "use the helper") }()
			// The server says nothing of an update that no worker has accepted.
			time.Sleep(testutil.Scale(500 * time.Millisecond))
			if first == "message" {
				event()
			}
			defer c.startWorkerFor(queue, fake).Stop()
			if err := <-sent; err != nil {
				t.Fatal(err)
			}
			if err := run.Get(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			if visits := checkFeedback(t, run, fake.Opens()); visits != 2 {
				t.Errorf("the wait had %d visits, want the event to end the second", visits)
			}
			c.replays(id)
		})
	}
}

// A run that has decided to end still tells its mailbox and its lane, and no agent reads a message then.
// The run refuses it, so that the writer knows.
func TestAMessageAfterTheLastStageIsRefused(t *testing.T) {
	for _, tell := range []string{"its mailbox", "its lane"} {
		t.Run("the run tells "+tell, func(t *testing.T) {
			fake := planner()
			env := newEnv(t, fake)
			var a *engine.Activities
			env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(nil)
			for signal, slow := range map[string]string{engine.UnsubscribeSignal: "its mailbox", engine.RunClosedSignal: "its lane"} {
				call := env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", signal, mock.Anything)
				if slow == tell {
					call = call.After(time.Minute)
				}
				call.Return(nil)
			}
			forwardTo(env, 10*time.Minute, "merged/v1", map[string]any{"id": "closed"})
			late := send(env, 10*time.Minute+30*time.Second, engine.Message{From: "alice", Text: "too late"})
			env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: waited("7", 1), Lane: "lane/x"})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if late.rejected == nil || len(fake.Opens()) != 1 {
				t.Errorf("the message got %v and the coder had %d rounds, want the message refused", late.rejected, len(fake.Opens()))
			}
		})
	}
}

// A run that fails before its first step refuses messages while it tells its lane.
func TestAMessageToARunThatFailedEarlyIsRefused(t *testing.T) {
	fake := planner()
	env := newEnv(t, fake)
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(temporal.NewNonRetryableApplicationError("no mailbox", "Refused", nil))
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil).Maybe()
	env.OnSignalExternalWorkflow(mock.Anything, "lane/x", "", engine.RunClosedSignal, mock.Anything).After(time.Minute).Return(nil)
	late := send(env, 30*time.Second, engine.Message{From: "alice", Text: "too late"})
	wait := ir.Step{Name: "merged", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: time.Hour,
		WaitEvent: &ir.WaitEventStep{Source: "github", Key: "pr", Value: "7", Early: true}}
	env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: definition(agentStep("work", "Code it."), wait), Lane: "lane/x"})
	require.ErrorContains(t, env.GetWorkflowError(), "no mailbox")
	require.Empty(t, fake.Opens())
	require.ErrorContains(t, late.rejected, "stopping")
}

// Whichever of a message and an event the run sees first, the coder gets the message once and the run ends
// on the event.
func TestAMessageRacesItsEvent(t *testing.T) {
	t.Parallel()
	c := dialWaits(t)
	queue := testutil.Queue(t)
	fake := c.feedbackWorker(queue)
	won := map[int]int{}
	for i := range 12 {
		value := fmt.Sprintf("%s/%d", queue, i)
		id := "run/" + value
		def := waited(value, 1)
		def.Stages[0].Agent.Message = "Code for " + id + "."
		run := c.startRun(queue, id, def)
		eventually(t, "the wait", func() bool { return c.waits(id, 1) })
		sent := make(chan error, 1)
		// The event takes a hop through the mailbox, so the message starts later.
		go func() {
			time.Sleep(time.Duration(i%6) * 25 * time.Millisecond)
			sent <- c.message(id, "m", "use the helper")
		}()
		c.deliver(queue, value, "closed")
		if err := <-sent; err != nil {
			// The event ended the run first, and the writer was told.
			won[0]++
			continue
		}
		if err := run.Get(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		opens := slices.DeleteFunc(fake.Opens(), func(o map[string]any) bool {
			return !strings.Contains(o["parts"].([]map[string]any)[0]["text"].(string), def.Stages[0].Agent.Message)
		})
		if len(opens) != 2 {
			for _, e := range c.history(id).Events {
				t.Log(e.EventId, e.EventTime.AsTime().Format(time.StampMicro), e.EventType)
			}
		}
		won[checkFeedback(t, run, opens)]++
		c.replays(id)
	}
	t.Logf("the event ended the first visit %d times, the run before the message %d times, and the message the first visit %d times", won[1], won[0], won[2])
}

// answering is a coder that names the commit c1 and then answers a message with second. Reviewers work for
// some seconds.
func answering(second fakea2a.Stage) *fakea2a.Server {
	fake := fakea2a.New(nil)
	coded := false
	fake.PlanText = func(text string) []fakea2a.Stage {
		switch {
		case strings.HasPrefix(text, "Re"):
			return busy(reply("ok"))
		case coded:
			return []fakea2a.Stage{second}
		}
		coded = true
		return []fakea2a.Stage{reply(`{"sha": "c1"}`)}
	}
	return fake
}

// A question sends the coder to work again, during a wait or before the next stage. Its answer doesn't
// replace the commit it named, and when it fails, the run goes on from where it was.
func TestAMessageKeepsTheCodersResult(t *testing.T) {
	wait := waitStep("${{ steps.code.output.data.sha }}", "")
	for name, tt := range map[string]struct {
		step    ir.Step
		second  fakea2a.Stage
		waiting int
	}{
		"an answer during a wait":       {wait, reply(`{"answer": "yes"}`), 0},
		"a failure during a wait":       {wait, fakea2a.Stage{State: failed}, 1},
		"an answer after the reviewers": {agentStep("review", "Review it."), reply(`{"answer": "yes"}`), 0},
		"a failure after the reviewers": {agentStep("review", "Review it."), fakea2a.Stage{State: failed}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			fake := answering(tt.second)
			env := newEnv(t, fake)
			calls := watchMailboxes(env)
			tell(env, 3*time.Second, "is it safe?")
			forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
			if _, err := run(t, env, coded(tt.step, agentStep("report", "Report ${{ steps.code.output.data.sha }}.")), nil); err != nil {
				t.Fatal(err)
			}
			sent := messages(fake)
			if last := sent[len(sent)-1]; !strings.HasPrefix(last, "Report c1.") {
				t.Errorf("the reporter was told %q, want the coder's commit", last)
			}
			for _, s := range calls.subscribed {
				if s.Value != "c1" {
					t.Errorf("the run waited for %q, want the coder's commit", s.Value)
				}
			}
			if got := len(queryStatus(t, env).Waiting); got != tt.waiting {
				t.Errorf("%d messages wait at the end, want %d", got, tt.waiting)
			}
		})
	}
}

// Each stage but the review may run once, and the review twice. No message uses that up, and an expression
// doesn't count the visits that it causes.
func TestMessagesUseUpNoVisits(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	for i := range 20 {
		// The odd ones come while the review works.
		tell(env, time.Duration(i/2+1)*10*time.Minute+time.Duration(i%2)*3*time.Second, "ok thanks")
	}
	for visit := range 40 {
		forwardTo(env, 3*time.Hour, fmt.Sprintf("ci/v%d", visit), ciEvent("e1", "success"))
	}
	def := graph("code",
		stage(agentStep("code", "Code round ${{ steps.code.visits }}."), 1, to("review")),
		stage(agentStep("review", "Review round ${{ steps.review.visits }}."), 2, when("steps.review.visits > 1", "code"), to("ci")),
		stage(waitStep("abc", ""), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"code"}
	res, err := run(t, env, def, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := visits(res); got["code"] < 11 || got["ci"] != 11 {
		t.Errorf("visits = %v, want that each of ten messages ended the wait", got)
	}
	for _, m := range messages(fake) {
		if first, _, _ := strings.Cut(m, "\n"); first != "Code round 1." && first != "Review round 1." {
			t.Errorf("an agent was told %q, want round 1", first)
		}
	}
}

// The reviewer sends the coder back twice after a message. The coder's first visit is free, and the others count.
func TestARoundAfterAMessageCounts(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	tell(env, time.Hour, "use the helper")
	def := graph("code",
		stage(agentStep("code", "Code it."), 2, to("review")),
		stage(agentStep("review", "Review it."), 50, when("size(steps.ci.output.events) == 0 && steps.review.visits == 1 && steps.ci.visits == 0", "ci"), to("code")),
		stage(waitStep("abc", ""), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, nil); engine.ErrorType(err) != engine.ErrMaxVisits {
		t.Fatalf("the run ended with %v, want %s", err, engine.ErrMaxVisits)
	}
	wantTasks(t, fake, "Code", "Review", "Code use the helper", "Review", "Code", "Review")
}

// The thread says that the coder gets the message, so an if that holds no longer doesn't skip the coder.
func TestAnIfDoesNotSkipAnAnswer(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	tell(env, 10*time.Minute, "use the helper")
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	code := agentStep("code", "Code it.")
	code.If = "steps.ci.status != 'replied'"
	def := coded(waitStep("abc", ""))
	def.Stages[0].Step = code
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Code", "Code use the helper")
}

// A message kept the second review from starting. No visit of it was lost, so it counts when it starts.
func TestAReviewKeptFromStartingCounts(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return busy(reply([]string{"ok", "ok", " ", "ok", "ok", "ok"}[i]))
	})
	env := newEnv(t, fake)
	tell(env, 17*time.Second, "use the helper")
	def := graph("code",
		stage(agentStep("code", "Code."), 2, to("review")),
		stage(agentStep("review", "Review ${{ steps.review.visits }}."), 2, when("steps.review.visits == 1", "code"), to(ir.End)),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	if got := messages(fake); len(got) != 5 || !strings.HasPrefix(got[4], "Review 2.") {
		t.Errorf("the agents were told %q, want the second review last", got)
	}
}

// An approval inside a parallel isn't a stage either, so its decision still stands after a message.
func TestAMessageLeavesAnApprovalInAParallelOpen(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, 10*time.Minute, "use the helper")
	first := g.answer(50*time.Minute, 1, engine.Response{Responder: "alice", Approved: true})
	g.answer(100*time.Minute, 2, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, coded(parallelStep(false, []ir.Step{approvalStep(false)}, []ir.Step{agentStep("docs", "Review the docs.")})), map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	if first.rejected != nil {
		t.Errorf("the first decision was refused: %v", first.rejected)
	}
	wantTasks(t, fake, "Code", "Review", "Code use the helper", "Review")
}

// A wait inside a parallel isn't a stage, so a message leaves it open and goes to the coder after the stage.
func TestAMessageLeavesAWaitInAParallelOpen(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	tell(env, 10*time.Minute, "use the helper")
	during := statusAt(t, env, 20*time.Minute)
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	forwardTo(env, 2*time.Hour, "ci/v1", ciEvent("e2", "success"))
	res, err := run(t, env, coded(parallelStep(false, []ir.Step{waitStep("abc", "")}, []ir.Step{agentStep("docs", "Review the docs.")})), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Code", "Review", "Code use the helper", "Review")
	if len(during.Waiting) != 1 || visits(res)["code"] != 2 {
		t.Errorf("%d messages waited during the parallel, and the visits are %v", len(during.Waiting), visits(res))
	}
}

// A message keeps the second review from starting, and the coder's next goes elsewhere. What the first review
// found is still there.
func TestAStageKeptFromStartingKeepsItsResult(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		// The coder's second reply is blank, so the message still waits when the review would start.
		return busy(reply([]string{"ok", `{"verdict": "changes"}`, " ", "ok", "ok"}[i]))
	})
	env := newEnv(t, fake)
	tell(env, 17*time.Second, "use the helper")
	def := graph("code",
		stage(agentStep("code", "Code ${{ steps.review.status }}."), 2, when("steps.review.status == 'replied'", "report"), to("review")),
		stage(agentStep("review", "Review."), 2, to("code")),
		stage(agentStep("report", "Report ${{ steps.review.output.data.verdict }}."), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range messages(fake) {
		first, _, _ := strings.Cut(m, "\n")
		got = append(got, first)
	}
	if want := []string{"Code pending.", "Review.", "Code succeeded.", "Code replied.", "Report changes."}; !slices.Equal(got, want) {
		t.Errorf("the agents were told %q, want %q", got, want)
	}
}

// The transitions that docs/stages.md recommends. After a question the run goes past what saw the coder's commit,
// and an event that ended a wait doesn't come again. After a reply without a commit, everything runs again.
func TestAQuestionGoesPastWhatSawTheCommit(t *testing.T) {
	const last = "steps.code.output.replies.last().?data.?sha.orValue('') == "
	for name, tt := range map[string]struct {
		at     time.Duration
		second fakea2a.Stage
		want   map[string]int
	}{
		"a question at the approval":       {30 * time.Minute, reply(`{"sha": "c1"}`), map[string]int{"code": 2, "ci": 1, "review": 1, "ok": 2}},
		"a question while the review runs": {40 * time.Second, reply(`{"sha": "c1"}`), map[string]int{"code": 2, "ci": 1, "review": 1, "ok": 1}},
		"a new commit, in prose":           {30 * time.Minute, reply("I pushed c2."), map[string]int{"code": 2, "ci": 2, "review": 2, "ok": 2}},
		"a failure":                        {30 * time.Minute, fakea2a.Stage{State: failed}, map[string]int{"code": 2, "ci": 2, "review": 2, "ok": 2}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, answering(tt.second))
			watchMailboxes(env)
			g := watchGates(env)
			for visit := range 2 {
				forwardTo(env, time.Duration(visit)*40*time.Minute+30*time.Second, "ci/v1", ciEvent(fmt.Sprint("e", visit), "success"))
				g.answer(50*time.Minute, visit+1, engine.Response{Responder: "alice", Approved: true})
			}
			tell(env, tt.at, "is it safe?")
			review := agentStep("review", "Review c1.")
			def := graph("code",
				stage(agentStep("code", "Code it."), 1, when("steps.ok.status == 'replied' && "+last+"'c1'", "ok"), to("ci")),
				stage(waitStep("abc", ""), 1, to("review")),
				stage(review, 1, to("ok")),
				stage(approvalStep(false), 1, to(ir.End)),
			)
			def.MessagesTo = []string{"code"}
			res, err := run(t, env, def, map[string]any{"v": "1"})
			if err != nil {
				t.Fatal(err)
			}
			for stage, n := range tt.want {
				if visits(res)[stage] != n {
					t.Errorf("visits = %v, want %v", visits(res), tt.want)
					break
				}
			}
		})
	}
}

// A history of few events and many bytes takes no messages back either.
func TestALargeHistoryKeepsMessagesWaiting(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	env.SetCurrentHistorySize(25<<20 + 1)
	tell(env, time.Minute, "use the helper")
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	if _, err := run(t, env, coded(waitStep("abc", "")), nil); err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Code")
	if st := queryStatus(t, env); !st.HistoryFull || len(st.Waiting) != 1 {
		t.Errorf("the status says historyFull %v and that %v wait, want true and the message", st.HistoryFull, st.Waiting)
	}
}

// The coder's last visit was skipped at the cap. Its answer, or its failure to answer, keeps the commit that
// it named before.
func TestAnAnswerAfterASkipKeepsTheResult(t *testing.T) {
	for name, second := range map[string]fakea2a.Stage{"it answers": reply(`{"answer": "yes"}`), "it fails": {State: failed}} {
		t.Run(name, func(t *testing.T) {
			fake := answering(second)
			env := newEnv(t, fake)
			g := watchGates(env)
			tell(env, 10*time.Minute, "is it safe?")
			g.answer(20*time.Minute, 2, engine.Response{Responder: "alice", Approved: true})
			code := agentStep("code", "Code it.")
			code.If = "steps.code.visits < 2"
			def := graph("code",
				stage(code, 2, when("steps.code.visits < 2", "code"), to("ok")),
				stage(approvalStep(false), 1, to(ir.End)),
			)
			def.MessagesTo = []string{"code"}
			res, err := run(t, env, def, map[string]any{"v": "1"})
			if err != nil {
				t.Fatal(err)
			}
			wantTasks(t, fake, "Code", "Code is it safe?")
			if got, _ := res.Steps["code"].Output["text"].(string); !strings.HasPrefix(got, `{"sha": "c1"}`) {
				t.Errorf("the coder's result = %q, want the one with c1", got)
			}
		})
	}
}

// A rejection's round isn't an answer, also when the agent owes one. When it fails, the run fails.
func TestAFailedRoundAfterAFailedAnswerEndsTheRun(t *testing.T) {
	env := newEnv(t, answering(fakea2a.Stage{State: failed}))
	g := watchGates(env)
	tell(env, 10*time.Minute, "is it safe?")
	g.answer(20*time.Minute, 2, engine.Response{Responder: "alice", Reason: "no"})
	def := graph("code",
		stage(agentStep("code", "Code it."), 5, to("ok")),
		stage(approvalStep(true), 5, to("code")),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, map[string]any{"v": "1"}); engine.ErrorType(err) != engine.ErrAgentFailed {
		t.Fatalf("the run ended with %v, want %s", err, engine.ErrAgentFailed)
	}
}

// Lint starts for the first time on the way back from a message, and reads one visit.
func TestTheFirstVisitCounts(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	tell(env, time.Minute, "use the helper")
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	def := graph("code",
		stage(agentStep("code", "Code it."), 1, when("steps.ci.status == 'replied'", "lint"), to("ci")),
		stage(waitStep("abc", ""), 1, to(ir.End)),
		stage(agentStep("lint", "Lint ${{ ['a', 'b'][steps.lint.visits - 1] }}."), 1, to("ci")),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	if got := messages(fake)[2]; !strings.HasPrefix(got, "Lint a.") {
		t.Errorf("lint was told %q, want its first visit", got)
	}
}

// The way back ends at the stage that the message ended. The rejection after that starts a round that counts,
// also for a stage that the way back didn't pass.
func TestTheWayBackEndsWhereTheMessageCame(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	g := watchGates(env)
	forwardTo(env, time.Minute, "ci/v1", ciEvent("e1", "success"))
	g.answer(10*time.Minute, 1, engine.Response{Responder: "alice", Reason: "no"})
	tell(env, 20*time.Minute, "use the helper")
	forwardTo(env, 30*time.Minute, "ci/v1", ciEvent("e2", "success"))
	g.answer(40*time.Minute, 2, engine.Response{Responder: "alice", Reason: "no"})
	def := graph("code",
		stage(agentStep("code", "Code it."), 9, when("steps.ok.visits == 2", "report"), to("ci")),
		stage(waitStep("abc", ""), 9, to("ok")),
		stage(approvalStep(true), 9, to("code")),
		stage(agentStep("report", "Report ${{ [steps.code.visits, steps.ci.visits, steps.ok.visits] }}."), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"code"}
	if _, err := run(t, env, def, map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	sent := messages(fake)
	if got := sent[len(sent)-1]; !strings.HasPrefix(got, "Report [3,2,2].") {
		t.Errorf("the reporter was told %q, want every visit but the message's of the coder and of the wait", got)
	}
}

// loopRun runs examples/review-loop. Each of its agents takes its next reply, CI's conclusion is by commit,
// and a decision comes an hour after its approval opens.
func loopRun(t *testing.T, coder, reviewer []string, ci map[string]string, decisions ...engine.Decision) (*fakea2a.Server, []string) {
	t.Helper()
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		left := &coder
		if strings.HasPrefix(text, "Review") {
			left = &reviewer
		}
		next := (*left)[0]
		*left = (*left)[1:]
		return busy(reply(next))
	}
	env := newEnv(t, fake)
	events := newMailbox(env)
	for sha, conclusion := range ci {
		events.buffer["o/r@"+sha] = []map[string]any{loopCI(sha, conclusion)}
	}
	tell(env, 30*time.Minute, "a message")
	var titles []string
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		titles = append(titles, strings.TrimSpace(in.Title+" "+in.Body))
		return &decisions[len(titles)-1], nil
	})
	if _, err := run(t, env, *exampleLoop(t), map[string]any{"issue": 12, "repo": "o/r", "title": "Fix it"}); err != nil {
		t.Fatal(err)
	}
	return fake, titles
}

func loopCI(sha, conclusion string) map[string]any {
	return map[string]any{"id": "e-" + sha, "type": "workflow_run.completed", "data": map[string]any{"workflow_run": map[string]any{
		"name": "YOUR-CI-WORKFLOW", "conclusion": conclusion, "html_url": "https://ci/" + sha, "head_sha": sha, "pull_requests": []any{}}}}
}

// The last agent answers at stuck, whatever sent the run there, and the approval opens again.
func TestAMessageAtStuckInTheReviewLoop(t *testing.T) {
	const changes, prose = `{"verdict": "changes", "findings": ["Fix X."]}`, "Looks fine."
	commits := []string{`{"sha": "c1"}`, `{"sha": "c2"}`, `{"sha": "c3"}`, `{"sha": "c4"}`, `{"sha": "c5"}`, `{"answer": "I tried."}`}
	five := func(conclusion string) map[string]string {
		return map[string]string{"c1": conclusion, "c2": conclusion, "c3": conclusion, "c4": conclusion, "c5": conclusion}
	}
	for name, tt := range map[string]struct {
		coder, reviewer []string
		ci              map[string]string
		title           string
	}{
		"five failed CI runs":  {commits, nil, five("failure"), "isn't ready after 5 rounds"},
		"five reviews":         {commits, []string{changes, changes, changes, changes, changes, changes}, five("success"), "isn't ready after 5 rounds"},
		"a cancelled CI run":   {[]string{commits[0], commits[1], commits[5]}, nil, map[string]string{"c1": "failure", "c2": "cancelled"}, "concluded cancelled"},
		"no verdict of review": {commits[:1], []string{prose, prose, prose}, five("success"), "couldn't be read"},
	} {
		t.Run(name, func(t *testing.T) {
			_, titles := loopRun(t, tt.coder, tt.reviewer, tt.ci, engine.Decision{Responder: "alice", Replied: true}, engine.Decision{Responder: "alice", Approved: true})
			if len(titles) != 2 || !strings.Contains(titles[0], tt.title) || titles[1] != titles[0] {
				t.Errorf("the approvals say %q, want %q twice", titles, tt.title)
			}
		})
	}
}

// A maintainer asks for a change at the first approval. The reviewer agrees, and the coder hears why.
func TestAChangeAtTheFirstApprovalReachesTheCoder(t *testing.T) {
	const approve = `{"verdict": "approve", "findings": []}`
	fake, _ := loopRun(t, []string{`{"sha": "c1"}`, `{"sha": "c2"}`}, []string{approve, `{"verdict": "changes", "findings": ["Rename X."]}`, approve},
		map[string]string{"c1": "success", "c2": "success"}, engine.Decision{Responder: "alice", Replied: true}, engine.Decision{Responder: "alice", Approved: true})
	if got, _ := openingData(t, fake.Opens()[3])["feedback"].(string); !strings.Contains(got, "Rename X.") {
		t.Errorf("the coder's feedback = %q, want the finding", got)
	}
}

// messagesAnyTime runs an example with 5 to 44 messages at random times. The agents push, answer, answer in
// prose, say nothing or fail when they get one, and CI and the reviewers can send the run back. Every open
// approval gets a yes in the end, so only a message or an agent that fails in an ordinary round fails the run.
func messagesAnyTime(t *testing.T, seed uint64, name string, input map[string]any) error {
	t.Helper()
	const span = 12 * time.Hour
	rng := rand.New(rand.NewPCG(seed, 7))
	fake, commits, head := fakea2a.New(nil), 0, ""
	fake.PlanText = func(text string) []fakea2a.Stage {
		messaged, kind := strings.Contains(text, `"messages"`), rng.IntN(8)
		switch {
		case strings.HasPrefix(text, "Review") && kind < 2:
			return busy(reply(`{"verdict": "changes", "findings": ["Fix X."]}`))
		case strings.HasPrefix(text, "Review") && kind == 2:
			return busy(reply("Looks fine to me."))
		case strings.HasPrefix(text, "Review"):
			return busy(reply(fmt.Sprintf(`{"sha": %q, "verdict": "approve", "findings": []}`, head)))
		case messaged && kind == 3:
			return busy(reply(fmt.Sprintf(`{"sha": %q, "answer": "It is safe."}`, head)))
		case messaged && kind == 4:
			return busy(reply(" "))
		case messaged && kind == 5:
			return busy(fakea2a.Stage{State: failed})
		case messaged && kind == 6:
			return busy(reply("I looked into it."))
		}
		commits++
		head = fmt.Sprint("c", commits)
		return busy(reply(fmt.Sprintf(`{"sha": %q, "answer": "ok"}`, head)))
	}
	env := newEnv(t, fake)
	var mu sync.Mutex
	var wait engine.SubscribeInput
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SubscribeInput) error {
		mu.Lock()
		defer mu.Unlock()
		wait = in
		return nil
	}).Maybe()
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil).Maybe()
	for at := 7 * time.Minute; at < span+3*time.Hour; at += 7 * time.Minute {
		env.RegisterDelayedCallback(func() {
			mu.Lock()
			defer mu.Unlock()
			if sha, ok := strings.CutPrefix(wait.Value, "o/r@"); ok {
				ci := loopCI(sha, []string{"success", "success", "failure", "cancelled"}[crc32.ChecksumIEEE([]byte(sha))%4])
				env.SignalWorkflow(engine.WaitEventSignal, forwarded(wait.Subscriber.Step, ci))
			}
		}, at)
	}
	for range 5 + rng.IntN(40) {
		tell(env, time.Duration(rng.Int64N(int64(span))), "a message")
	}
	g := watchGates(env)
	for at := span + time.Hour; at < span+3*time.Hour; at += 10 * time.Minute {
		env.RegisterDelayedCallback(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			for _, task := range g.runs {
				_ = env.UpdateWorkflowByID(task.ID, engine.RespondUpdate, task.ID, capture{&outcome{}}, inboxkey.Sign(task, engine.Response{Responder: "alice", Approved: true}))
			}
		}, at)
	}
	_, err := run(t, env, *example(t, name), input)
	return err
}

func TestMessagesAnyTimeInTheReviewLoop(t *testing.T) {
	for seed := range uint64(15) {
		if err := messagesAnyTime(t, seed, "review-loop", map[string]any{"issue": 12, "repo": "o/r", "title": "Fix it"}); err != nil && engine.ErrorType(err) != engine.ErrAgentFailed {
			t.Errorf("seed %d: %v", seed, err)
		}
	}
}

// TestTheReviewPanelExample runs examples/review-panel: a reviewer asks for a change, and then a maintainer
// writes at each approval, more often than the stages may run. An answer that names the reviewed commit goes
// back to the approval. The coder also pushes and answers in prose, and the reviewers read that commit first.
func TestTheReviewPanelExample(t *testing.T) {
	answers := []string{`{"sha": "c1", "answer": ""}`, `{"sha": "c2", "answer": ""}`,
		`{"sha": "c2", "answer": "It is safe."}`, "I pushed c3.", `{"sha": "c4", "answer": "Done."}`,
		"I pushed c5.", "I pushed c6.", "I pushed c7.", "I pushed c8."}
	pushed := []string{"c1", "c2", "c2", "c3", "c4", "c5", "c6", "c7", "c8"}
	head := ""
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Review") {
			if head == "c1" {
				return []fakea2a.Stage{reply(`{"sha": "c1", "verdict": "changes", "findings": ["add a test"]}`)}
			}
			return []fakea2a.Stage{reply(fmt.Sprintf(`{"sha": %q, "verdict": "approve", "findings": []}`, head))}
		}
		next := answers[0]
		head, answers, pushed = pushed[0], answers[1:], pushed[1:]
		return busy(reply(next))
	}
	env := newEnv(t, fake)
	var titles []string
	for i := range 7 {
		tell(env, time.Duration(i)*time.Hour+30*time.Minute, "a message")
	}
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		titles = append(titles, strings.Join(strings.Fields(in.Title+" "+in.Body), " "))
		return &engine.Decision{Responder: "alice", Approved: len(titles) == 8, Replied: len(titles) < 8}, nil
	})
	res, err := run(t, env, *example(t, "review-panel"), map[string]any{"repo": "o/r", "task": "add a retry"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"Merge c2 into o/r?", "Merge c2 into o/r? It is safe.", "Merge c3 into o/r? I pushed c3.",
		"Merge c4 into o/r? Done.", "Merge c5 into o/r? I pushed c5.", "Merge c6 into o/r? I pushed c6.",
		"Merge c7 into o/r? I pushed c7.", "Merge c8 into o/r? I pushed c8."}
	if !slices.Equal(titles, want) {
		t.Errorf("the approvals say %q, want %q", titles, want)
	}
	if got := visits(res); got["implement"] != 9 || got["review"] != 8 || res.Output["sha"] != "c8" {
		t.Errorf("visits = %v and output = %v, want nine of the coder, eight reviews and c8", got, res.Output)
	}
	if second := messages(fake)[3]; strings.Count(second, "add a test") != 2 {
		t.Errorf("the coder was told %q, want both reviewers' findings", second)
	}
}

// panelRun runs examples/review-panel. The coder takes its next reply each time and pushes a commit, c1 and
// then c2, and review says what the reviewers think of it. A decision comes an hour after its approval opens.
func panelRun(t *testing.T, coder []fakea2a.Stage, review func(sha string) string, decisions ...engine.Decision) []string {
	t.Helper()
	fake, pushed := fakea2a.New(nil), 0
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Review") {
			return []fakea2a.Stage{reply(review(fmt.Sprint("c", pushed)))}
		}
		pushed++
		return busy(coder[min(pushed, len(coder))-1])
	}
	env := newEnv(t, fake)
	tell(env, 30*time.Minute, "a message")
	var titles []string
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		titles = append(titles, strings.Join(strings.Fields(in.Title+" "+in.Body), " "))
		return &decisions[len(titles)-1], nil
	})
	if _, err := run(t, env, *example(t, "review-panel"), map[string]any{"repo": "o/r", "task": "add a retry"}); err != nil {
		t.Fatal(err)
	}
	return titles
}

func panelApproves(sha string) string {
	return fmt.Sprintf(`{"sha": %q, "verdict": "approve", "findings": []}`, sha)
}

// The coder pushes c2 for a message and then fails. No reply names c2, so the reviewers read it before the
// approval opens.
func TestTheReviewPanelReviewsWhatAFailedCoderPushed(t *testing.T) {
	titles := panelRun(t, []fakea2a.Stage{reply(`{"sha": "c1", "answer": ""}`), {State: failed}}, panelApproves,
		engine.Decision{Responder: "alice", Replied: true}, engine.Decision{Responder: "alice", Approved: true})
	if want := []string{"Merge c1 into o/r?", "Merge c2 into o/r?"}; !slices.Equal(titles, want) {
		t.Errorf("the approvals say %q, want %q", titles, want)
	}
}

func TestTheReviewPanelTakesProse(t *testing.T) {
	titles := panelRun(t, []fakea2a.Stage{reply("I pushed it.")}, panelApproves,
		engine.Decision{Responder: "alice", Replied: true}, engine.Decision{Responder: "alice", Approved: true})
	if want := []string{"Merge c1 into o/r? I pushed it.", "Merge c2 into o/r? I pushed it."}; !slices.Equal(titles, want) {
		t.Errorf("the approvals say %q, want %q", titles, want)
	}
}

// The reviewers never approve. After five rounds the maintainer decides, and a no is another round.
func TestTheReviewPanelGoesOnAfterFiveRounds(t *testing.T) {
	no := engine.Decision{Responder: "alice", Reason: "fix the findings"}
	titles := panelRun(t, []fakea2a.Stage{reply(`{"answer": ""}`)}, func(sha string) string {
		return fmt.Sprintf(`{"sha": %q, "verdict": "changes", "findings": ["more"]}`, sha)
	}, no, no, engine.Decision{Responder: "alice", Approved: true})
	want := []string{"Merge c5 into o/r? The reviewers still ask for changes.", "Merge c6 into o/r? The reviewers still ask for changes.", "Merge c7 into o/r? The reviewers still ask for changes."}
	if !slices.Equal(titles, want) {
		t.Errorf("the approvals say %q, want %q", titles, want)
	}
}

func TestMessagesAnyTimeInTheReviewPanel(t *testing.T) {
	for seed := range uint64(6) {
		if err := messagesAnyTime(t, seed, "review-panel", map[string]any{"repo": "o/r", "task": "add a retry"}); err != nil && engine.ErrorType(err) != engine.ErrAgentFailed {
			t.Errorf("seed %d: %v", seed, err)
		}
	}
}
