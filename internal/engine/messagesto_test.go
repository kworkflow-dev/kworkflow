package engine_test

import (
	"cmp"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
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
			forwardTo(env, time.Hour, "ci/v2", ciEvent("e1", "success"))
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
	forwardTo(env, time.Hour, "ci/v2", ciEvent("e1", "success"))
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

// deliver sends an event to the mailbox, as DeliverAll does.
func (c liveTemporal) deliver(queue, value, id string) {
	c.t.Helper()
	k := prMailbox(value)
	if _, err := c.SignalWithStartWorkflow(c.t.Context(), k.ID(), engine.EventSignal,
		engine.MailboxEvent{Event: map[string]any{"id": id}, Retention: time.Hour},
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
	if m.Status != engine.StatusSucceeded || m.Output["event"] == nil || res.Steps["work"].Visits != 2 {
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

// The message and the event are in the run's history before one workflow task, in either order. The event
// ends the wait, and the coder still gets the message before the run ends.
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
				if err := c.SignalWorkflow(t.Context(), id, "", engine.WaitEventSignal, engine.WaitEvent{Step: "merged/v1", Event: map[string]any{"id": "closed"}}); err != nil {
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
			if visits := checkFeedback(t, run, fake.Opens()); visits != 1 {
				t.Errorf("the wait had %d visits, want the event to end the first", visits)
			}
			c.replays(id)
		})
	}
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
		run := c.startRun(queue, id, waited(value, 1))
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
		won[checkFeedback(t, run, fake.Opens()[len(fake.Opens())-2:])]++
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
			forwardTo(env, time.Hour, "ci/v2", ciEvent("e1", "success"))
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
		stage(agentStep("review", "Review it."), 50, when("size(steps.ci.output) == 0 && steps.review.visits == 1 && steps.ci.visits == 0", "ci"), to("code")),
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
	forwardTo(env, time.Hour, "ci/v2", ciEvent("e1", "success"))
	code := agentStep("code", "Code it.")
	code.If = "steps.ci.status != 'replied'"
	def := coded(waitStep("abc", ""))
	def.Stages[0].Step = code
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Code", "Code use the helper")
}

// A wait inside a parallel isn't a stage, so a message leaves it open and goes to the coder after the stage.
func TestAMessageLeavesAWaitInAParallelOpen(t *testing.T) {
	fake := crew()
	env := newEnv(t, fake)
	watchMailboxes(env)
	tell(env, 10*time.Minute, "use the helper")
	during := statusAt(t, env, 20*time.Minute)
	forwardTo(env, time.Hour, "ci/v1", ciEvent("e1", "success"))
	forwardTo(env, 2*time.Hour, "ci/v2", ciEvent("e2", "success"))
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
		second string
		want   map[string]int
	}{
		"a question at the approval":       {30 * time.Minute, `{"sha": "c1"}`, map[string]int{"code": 2, "ci": 1, "review": 1, "ok": 2}},
		"a question while the review runs": {40 * time.Second, `{"sha": "c1"}`, map[string]int{"code": 2, "ci": 1, "review": 1, "ok": 1}},
		"a new commit, in prose":           {30 * time.Minute, "I pushed c2.", map[string]int{"code": 2, "ci": 2, "review": 2, "ok": 2}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, answering(reply(tt.second)))
			watchMailboxes(env)
			g := watchGates(env)
			for visit := range 2 {
				forwardTo(env, time.Duration(visit)*40*time.Minute+30*time.Second, fmt.Sprintf("ci/v%d", visit+1), ciEvent(fmt.Sprint("e", visit), "success"))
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

// The coder's last visit was skipped at the cap, so it has no result to keep. It fails to answer, and the
// approval still opens again.
func TestAFailedAnswerAfterASkipDoesNotEndTheRun(t *testing.T) {
	fake := answering(fakea2a.Stage{State: failed})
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
	if _, err := run(t, env, def, map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	wantTasks(t, fake, "Code", "Code is it safe?")
}
