package thread

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

const (
	passedOn = "I'll read your message later, if I get to it."
)

// TestEveryReplyGetsAnAnswer has what a run without an agent for people answers, by where it is.
func TestEveryReplyGetsAnAnswer(t *testing.T) {
	on := func(step string, change func(*engine.StepState)) inbox.RunDetail {
		run := runs(issueToPR(), step, clock(9, 0))
		run.Messages, run.Waiting = 1, []int{1}
		return with(run, step, change)
	}
	nothing := func(*engine.StepState) {}
	paused := on("implement", nothing)
	paused.Tasks = []inbox.TaskItem{{ID: "q", Kind: engine.KindQuestion, Title: "Which one?"}}
	stopping := on("implement", nothing)
	stopping.Stopping = true
	taken := on("plan", func(s *engine.StepState) { s.Back = &engine.Return{From: "approve_plan", Status: engine.StatusReplied} })
	taken.Waiting = nil
	taken = with(taken, "approve_plan", func(s *engine.StepState) { s.Times = 1 })
	coding, limit := on("ci", func(s *engine.StepState) { s.MessagesTo = "implement" }), on("ci", nothing)
	limit.HistoryFull = true
	wrote := on("implement", func(s *engine.StepState) { s.Back = &engine.Return{From: "ci", Status: engine.StatusReplied} })
	wrote.Waiting, wrote.MessagesTo = nil, []string{"implement"}
	other := on("implement", nothing)
	other.MessagesTo = []string{"plan"}
	later := on("implement", func(s *engine.StepState) { s.MessagesTo = "plan" })
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"an agent works":                 {on("implement", nothing), "I'm on Write the fix. " + passedOn},
		"an agent takes messages":        {on("implement", func(s *engine.StepState) { s.TakesMessages = true }), "I'm on Write the fix. I'll read your message when I finish what I'm doing, if there's time."},
		"it works again":                 {on("implement", func(s *engine.StepState) { s.Times = 2 }), "I'm on Write the fix. " + passedOn},
		"an agent waits for someone":     {paused, "I'm on Write the fix, and I'm waiting for an answer. A reply here doesn't give it. " + passedOn},
		"it ends its last agent":         {on("implement", func(s *engine.StepState) { s.Agents, s.Ending = 0, 1 }), "I'm on Write the fix. I'm wrapping up my last try before I go on. " + passedOn},
		"it tries again":                 {on("implement", func(s *engine.StepState) { s.Agents, s.Retries = 0, &engine.Retries{Count: 1, Next: *clock(9, 30)} }), "I'm on Write the fix. That failed, and I'll try again soon. " + passedOn},
		"an approval":                    {on("approve_plan", nothing), "I'm waiting for a decision: Approve the plan. A reply here doesn't decide it. " + passedOn},
		"an approval that takes replies": {on("approve_plan", func(s *engine.StepState) { s.MessagesTo = "plan" }), "I'm waiting for a decision: Approve the plan. Got your message. I'll go back to Write a plan with it."},
		"the approval that it closed":    {taken, "I'm on Write a plan. Got your message."},
		"an event":                       {on("ci", nothing), "I'm waiting for an event: Wait for the tests. " + passedOn},
		"a wait that takes replies":      {coding, "I'm waiting for an event: Wait for the tests. Got your message. I'll go back to Write the fix with it."},
		"the wait that it ended":         {wrote, "I'm on Write the fix. Got your message."},
		"another agent takes messages":   {later, "I'm on Write the fix. I'll read your message when Write the fix is done."},
		"no agent took messages yet":     {other, "I'm on Write the fix. I'll read your message later, if I get to it."},
		"messages send it back no more":  {limit, "I'm waiting for an event: Wait for the tests. I can't go back to an earlier step for messages any more, so I'll read your message later, if I get to it."},
		"no step runs":                   {on("implement", func(s *engine.StepState) { s.Status = engine.StatusSucceeded }), "I'm between two steps. " + passedOn},
		"it is stopping":                 {stopping, "I'm stopping. What I've already started can go on for a while. I'm stopping, so I won't read your message."},
	} {
		th := &thread{Told: map[string]bool{}}
		got := th.answers(tt.run, nil, []Reply{{ID: "m1", Number: 1}})
		require.Equal(t, tt.want, plain(got), name)
		require.Equal(t, []string{"m1"}, got[0].Answers)
	}
}

// TestReplies has a run whose agent answers no people.
func TestReplies(t *testing.T) {
	fixing := runs(issueToPR(), "implement", clock(8, 0))
	w := newWorld(t, fixing)
	w.begins()
	w.then(func() { w.say(alice, "use a channel"); w.say(bob, "and a test") })
	w.then(func() { w.say(chat.Person{ID: "UCAROL"}, "me too") })
	w.then(func() { w.say(alice, "") })
	w.then(func() {
		w.Fail("MessageRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Forbidden}})
		w.say(bob, "stop now, bob")
	})
	w.then(func() {
		w.Fail("MessageRun", chattest.Fault{Result: chat.Result{Outcome: chat.Later, Reason: chat.Full}})
		w.say(bob, "again")
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"use a channel", "and a test"}, w.Sent(stubRun))
	shown := w.shown()
	require.Contains(t, shown[0], "I'm on {b:Write the fix}. I'll read your ")
	require.Equal(t, []string{
		"I'm on {b:Write the fix}. <@UALICE>, I can only read text, so I didn't get your file.",
		"I'm on {b:Write the fix}. <@UBOB>, too many messages are waiting, so I didn't take yours. Send it again later.",
		"✓ I'm done. 2 messages still waited for me.",
	}, shown[len(shown)-3:])
	require.Equal(t, []string{unmapped}, w.told(chat.Person{ID: "UCAROL"}))
	require.Equal(t, []string{mayNotWrite}, w.told(bob))
}

// TestARefusedWriterHearsOnceInPrivate has the run refuse people for their rights. Each hears so in private once, and
// the thread says nothing in public. A refused note is given up and counts as told. Mutants: the old public line, a
// note for each message, no giveUp.
func TestARefusedWriterHearsOnceInPrivate(t *testing.T) {
	kind := map[string]string{"kind": lostPrivate}
	before := metricstest.Value(t, "kw_chat_gave_up_total", kind)
	w := newWorld(t, atWork())
	w.Always("MessageRun", refusedFor(chat.Forbidden))
	w.begins()
	w.then(func() { w.say(bob, "one"); w.say(alice, "two") })
	w.then(func() { w.say(bob, "three"); w.say(bob, "four") })
	w.then(func() {
		require.Equal(t, []string{mayNotWrite}, w.told(bob))
		require.Equal(t, []string{mayNotWrite}, w.told(alice))
		require.Empty(t, w.posts())
	})
	w.then(w.close)
	w.lives()

	w = newWorld(t, atWork())
	w.Always("MessageRun", refusedFor(chat.Forbidden))
	w.Always("Tell", chattest.Refused)
	w.begins()
	w.then(func() { w.say(bob, "one") })
	w.then(func() { require.Empty(t, w.posts()); require.Equal(t, 1, w.Calls("Tell")) })
	w.then(w.close)
	w.lives()
	require.EqualValues(t, 1, metricstest.Value(t, "kw_chat_gave_up_total", kind)-before)

	w = newWorld(t, atWork())
	w.Always("MessageRun", refusedFor(chat.Forbidden))
	w.Always("Tell", chattest.Unreadable)
	w.begins()
	w.then(func() { w.say(bob, "one") })
	w.after(10*time.Minute, func() { w.Always("Tell", chattest.Fault{}); w.say(bob, "two") })
	w.after(time.Minute, func() { require.Equal(t, []string{mayNotWrite}, w.told(bob)) })
	w.then(w.close)
	w.lives()
}

// TestAStuckNoteHoldsUpNoPost has the chat service limit, refuse or lose notes. A question and the run's end still go out,
// and a message of somebody else goes to the run. Mutant: the note waits in the loop that takes messages or posts.
func TestAStuckNoteHoldsUpNoPost(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{"limited": chattest.Limited(time.Minute), "down": chattest.Unreadable, "unsure": {Lost: true}} {
		w := newWorld(t, atWork())
		w.Fail("MessageRun", refusedFor(chat.Forbidden))
		w.Always("Tell", fault)
		w.begins()
		w.then(func() { w.say(bob, "one"); w.say(alice, "two") })
		w.then(func() {
			run := w.Run(stubRun)
			run.Tasks = []inbox.TaskItem{{ID: "q", Kind: engine.KindQuestion, Title: "Which one?"}}
			w.show(run)
		})
		w.after(10*time.Second, func() { require.NotEmpty(t, w.posts(), name); require.Equal(t, []string{"two"}, w.Sent(stubRun), name) })
		w.then(w.close)
		w.after(10*time.Second, func() { require.Contains(t, strings.Join(w.shown(), "\n"), "I'm done", name) })
		w.lives()
	}
}

// TestAMessageTakenCancelsTheNote has the run take a message from bob, who heard already. He hears the next refusal
// too. It also takes one from alice while her note is on its way. She doesn't count as told. Mutants: no removal from
// Refused, no cancel.
func TestAMessageTakenCancelsTheNote(t *testing.T) {
	refuse, take := refusedFor(chat.Forbidden), chattest.Fault{}
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.Always("MessageRun", refuse); w.say(bob, "one") })
	w.then(func() { w.Always("MessageRun", take); w.say(bob, "two") })
	w.then(func() { w.Always("MessageRun", refuse); w.say(bob, "three") })
	w.then(func() {
		require.Equal(t, []string{mayNotWrite, mayNotWrite}, w.told(bob))
		w.Always("Tell", chattest.Limited(time.Minute))
		w.say(alice, "four")
	})
	w.then(func() { w.Always("MessageRun", take); w.say(alice, "five") })
	w.then(func() { w.Always("Tell", chattest.Fault{}) })
	w.after(10*time.Minute, func() { require.Empty(t, w.told(alice)) })
	w.then(w.close)
	w.lives()
}

// TestALateLineComesBeforeTheNote has the thread say in public that bob's message waits, while that line is stuck. When the
// run then refuses it, his note follows the line, also when he heard already or a note for him is on its way. Mutants: no
// wait for the line, no note after the line for somebody who heard, a note on its way that stays and goes first.
func TestALateLineComesBeforeTheNote(t *testing.T) {
	for name, first := range map[string]chattest.Fault{"heard": {}, "on its way": chattest.Limited(time.Minute)} {
		w := newWorld(t, atWork())
		w.Always("Tell", first)
		w.begins()
		w.then(func() { w.Fail("MessageRun", refusedFor(chat.Forbidden)); w.say(bob, "one") })
		w.after(5*time.Second, func() {
			w.Always("Post", chattest.Limited(10*time.Minute))
			w.Always("MessageRun", chattest.Unreadable)
			w.say(bob, "two")
		})
		w.after(100*time.Second, func() { w.Always("MessageRun", refusedFor(chat.Forbidden)) })
		w.after(90*time.Second, func() { w.Always("Tell", chattest.Fault{}) })
		w.after(30*time.Second, func() { w.Always("Post", chattest.Fault{}) })
		w.after(20*time.Minute, func() {
			var order []string
			for _, m := range w.Posts()[1:] {
				order = append(order, m.To+drawn(m.Post))
			}
			want := []string{bob.ID + mayNotWrite, "<@UBOB>" + late, bob.ID + mayNotWrite}
			if name == "on its way" {
				want = want[1:]
			}
			require.Equal(t, want, order, name)
		})
		w.then(w.close)
		w.lives()
	}
}

// TestANoteDoesNotKeepAThreadFromContinuingAsNew has a note for bob on its way when the thread wants to continue. It
// cancels the note after answerWait and carries nobody as told. Mutant: the thread waits for the note.
func TestANoteDoesNotKeepAThreadFromContinuingAsNew(t *testing.T) {
	w := newWorld(t, atWork())
	w.Fail("MessageRun", refusedFor(chat.Forbidden))
	w.Always("Tell", chattest.Limited(time.Minute))
	w.begins()
	w.then(func() { w.say(bob, "one") })
	var at time.Time
	w.after(10*time.Second, func() { at = w.env.Now(); w.env.SetCurrentHistoryLength(continueAfter) })
	last := w.continues()
	require.Less(t, w.env.Now().Sub(at), 30*time.Second)
	require.Empty(t, last.Refused)
}

// TestANoteGetsItsChanceBeforeContinuingAsNew has a note for bob that goes out on its second try, 10 seconds after the
// thread wants to continue. Mutant: no wait before the cancel.
func TestANoteGetsItsChanceBeforeContinuingAsNew(t *testing.T) {
	w := newWorld(t, atWork())
	w.Fail("MessageRun", refusedFor(chat.Forbidden))
	w.Fail("Tell", chattest.Limited(20*time.Second))
	w.begins()
	w.then(func() { w.say(bob, "one") })
	w.after(10*time.Second, func() { w.env.SetCurrentHistoryLength(continueAfter) })
	last := w.continues()
	require.Equal(t, []string{mayNotWrite}, w.told(bob))
	require.Equal(t, []string{bob.ID}, last.Refused)
}

// TestTheThreadRemembersTheNewestRefusedWriters is for the bound on State.Refused and for carrying it. Mutants: no bound,
// no carry.
func TestTheThreadRemembersTheNewestRefusedWriters(t *testing.T) {
	th := &thread{}
	for i := range maxNotified + 5 {
		th.noted(fmt.Sprint("U", i))
	}
	require.Len(t, th.Refused, maxNotified)
	require.Equal(t, "U5", th.Refused[0])
	w := newWorld(t, atWork())
	w.Always("MessageRun", refusedFor(chat.Forbidden))
	w.begins()
	w.then(func() { w.say(bob, "one") })
	w.then(func() { w.env.SetCurrentHistoryLength(continueAfter) })
	last := w.continues()
	require.Equal(t, []string{bob.ID}, last.Refused)
	w.again(*last, time.Second)
	w.then(func() { w.say(bob, "two") })
	w.then(func() { require.Equal(t, []string{mayNotWrite}, w.told(bob)) })
	w.then(w.close)
	w.lives()
}

// TestARecordThatRefusesAMessage has alice's record refuse her after the thread took her message. She alone hears why.
func TestARecordThatRefusesAMessage(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		w.Fail("MessageRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
		w.say(alice, "use a channel")
	})
	w.then(func() { require.Equal(t, []string{maybeKept}, w.told(alice)); require.Empty(t, w.posts()) })
	w.then(w.close)
	w.lives()
}

// TestARecordThatRefusesAMessageAfterAnOutage has the thread say to everyone that it keeps trying, before alice's
// record refuses her. She alone hears that it doesn't, and what to do about the message.
func TestARecordThatRefusesAMessageAfterAnOutage(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.Always("MessageRun", chattest.Unreadable); w.say(alice, "use a channel") })
	w.after(lateAfter+5*time.Second, func() {
		require.Equal(t, []string{"<@UALICE>" + late}, w.shown())
		w.Always("MessageRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
	})
	w.after(10*time.Minute, func() {
		require.Equal(t, []string{maybeKept}, w.told(alice))
		require.Equal(t, []string{"<@UALICE>" + late}, w.shown())
		w.Always("MessageRun", chattest.Fault{})
		w.say(alice, "use a channel, please")
	})
	w.after(10*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{"use a channel, please"}, w.Sent(stubRun))
}

// TestARefusalAfterALostAnswer has alice's record refuse the second try of what she asked for. The first try worked
// and only its answer was lost, or it didn't arrive. The thread can't tell which, so she reads the same.
func TestARefusalAfterALostAnswer(t *testing.T) {
	message := func(t *testing.T) (*world, func()) {
		w := newWorld(t, atWork())
		w.begins()
		return w, func() { w.say(alice, "use a channel") }
	}
	first := func(w *world, e chat.Event) (*world, func()) { return w, func() { w.deliver(e) } }
	for name, tt := range map[string]struct {
		method string
		begin  func(*testing.T) (*world, func())
		kept   func(*world) int
	}{
		"a message to a run":    {"MessageRun", message, func(w *world) int { return len(w.Sent(stubRun)) }},
		"a start":               {"StartRun", func(t *testing.T) (*world, func()) { return first(newAsk(t, bot+"fix issue 78")) }, func(w *world) int { return len(w.Started()) }},
		"a message to an agent": {"MessageAgent", func(t *testing.T) (*world, func()) { return first(newTalk(t, bot+"why?")) }, func(w *world) int { return len(w.Asked()) }},
	} {
		for try, fault := range map[string]chattest.Fault{
			"it worked": {Lost: true}, "it didn't arrive": chattest.Unreadable, "nobody knows": {Result: chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}},
		} {
			t.Run(name+", "+try, func(t *testing.T) {
				w, send := tt.begin(t)
				w.then(func() {
					w.Always(tt.method, chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
					w.Fail(tt.method, fault)
					send()
				})
				w.after(10*time.Minute, func() {
					require.Equal(t, []string{maybeKept}, w.told(alice))
					require.Equal(t, fault.Lost, tt.kept(w) == 1)
					if tt.method == "StartRun" && fault.Lost {
						w.opened(Shows{Run: w.Started()[0]})
					}
				})
				w.after(time.Minute, func() {
					if tt.method == "StartRun" && fault.Lost {
						require.Contains(t, w.shown()[0], "{c:"+w.Started()[0]+"}", "the opener tells the thread of the run")
						w.endAsked()
					} else if tt.method == "MessageRun" {
						w.close()
					}
				})
				w.lives()
			})
		}
	}
}

// TestARecordThatRefusesARunsAnswer has alice's record refuse her while the run's agent works on her message and
// on bob's. She alone hears why no answer comes, and bob gets his at once.
func TestARecordThatRefusesARunsAnswer(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "why a channel?"); w.say(bob, "how far are you?") })
	w.after(20*time.Second, func() {
		w.Fail("ReadTurns", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
		w.Reply(w.place, stubRun, 2, "Not far.")
		w.reply(1, "It blocks.")
	})
	w.after(5*time.Second, func() {
		require.Equal(t, []string{personRefused}, w.told(alice))
		require.Equal(t, []string{passedOn + "\n> Not far."}, w.shown())
	})
	w.after(2*engine.RunTurnTimeout, func() { require.Len(t, w.shown(), 1); require.Len(t, w.told(alice), 1) })
	w.then(w.close)
	w.lives()
}

// TestTheRunsAgentAnswers has two quick messages, which get an answer each and in order.
func TestTheRunsAgentAnswers(t *testing.T) {
	answered := map[string]string{"outcome": "answered"}
	before := metricstest.Value(t, "kw_chat_run_answers_total", answered)
	defer func() {
		require.EqualValues(t, 2, metricstest.Value(t, "kw_chat_run_answers_total", answered)-before, "one count for each answer")
	}()
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "why a channel?") })
	w.after(time.Second, func() { w.say(bob, "how far are you?\nI wonder") })
	w.after(10*time.Second, func() { w.reply(2, "Not far.") })
	w.after(5*time.Second, func() { require.Empty(t, w.posts(), "the second answer waits for the first") })
	w.after(time.Second, func() { w.reply(1, "It *blocks*.") })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{
		"~ <@UALICE>: \"why a channel?\"\n" + passedOn + "\n> It *blocks*.",
		"~ <@UBOB>: \"how far are you?…\"\n" + passedOn + "\n> Not far.",
		"✓ I'm done. 2 messages still waited for me.",
	}, w.shown())
}

// TestWhichReplyAnAnswerIsFor shows whose message an answer is for, unless it is right under it.
func TestWhichReplyAnAnswerIsFor(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "why?") })
	w.after(5*time.Second, func() { w.reply(1, "Because.") })
	w.then(w.close)
	w.lives()
	require.Equal(t, passedOn+"\n> Because.", w.shown()[0])
}

// TestWhatBecomesOfAMessageComesFirst has an agent that refuses the request, and agents with nothing to say.
func TestWhatBecomesOfAMessageComesFirst(t *testing.T) {
	const refusal = "I can't change that here. Open a new request."
	for reply, want := range map[string]string{
		refusal:                 passedOn + "\n> " + refusal,
		"No question here.":     passedOn,
		" *no question here*\n": passedOn,
		"OK.":                   passedOn + "\n> OK.",
		" ":                     passedOn,
		"OK, CI is green.":      passedOn + "\n> OK, CI is green.",
	} {
		w := newWorld(t, atWork())
		w.begins()
		w.then(func() { w.say(alice, "Please change the row.") })
		w.after(5*time.Second, func() { w.reply(1, reply) })
		w.then(w.close)
		w.lives()
		require.Equal(t, []string{want, "✓ I'm done. 1 message still waited for me."}, w.shown(), "%q", reply)
	}
}

// TestAnAnswerThatWaitsStaysTrue has an agent take the message while the chat service takes no posts, or while the
// thread doesn't know whether it took one. What happens after people see the post changes nothing.
func TestAnAnswerThatWaitsStaysTrue(t *testing.T) {
	const has = "Got your message.\n> CI is green."
	for name, tt := range map[string]struct {
		fault chattest.Fault
		want  string
	}{
		"nobody can post":    {chattest.Refused, has},
		"its answer is lost": {chattest.Fault{Lost: true}, has},
		"people see it":      {chattest.Fault{}, passedOn + "\n> CI is green."},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, atWork())
			w.begins()
			w.then(func() { w.say(alice, "is CI green?") })
			w.after(5*time.Second, func() { w.Always("Post", tt.fault); w.reply(1, "CI is green.") })
			w.after(10*time.Second, func() {
				run := w.Run(stubRun)
				run.Waiting = nil
				w.show(run)
			})
			w.after(10*time.Second, func() { w.Always("Post", chattest.Fault{}) })
			w.after(10*time.Minute, func() { require.Equal(t, []string{tt.want}, w.shown()) })
			w.then(w.close)
			w.lives()
		})
	}
}

// TestASlowAgent gives no answer within its time, and nobody signals when it does.
func TestASlowAgent(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "why?") })
	w.after(engine.RunTurnTimeout-2*time.Second, func() { require.Empty(t, w.posts()) })
	w.after(10*time.Second, func() {
		require.Equal(t, []string{passedOn + "\nI couldn't answer that. I'm on {b:Write the fix}."}, w.shown())
	})
	w.then(func() { w.say(alice, "and now?") })
	w.after(10*time.Second, func() { w.Reply(w.place, stubRun, 2, "Now I can.") })
	w.after(engine.RunTurnTimeout, w.close)
	w.lives()
	require.Equal(t, passedOn+"\n> Now I can.", w.shown()[1], "the read at the end of its time has it")
}

// TestAnAnswerToAnOlderText has a run that took a message before its writer changed it, and a thread that
// lost its record and hears only the new text. What the agent says is about the text that they took out.
func TestAnAnswerToAnOlderText(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		said := w.Say(w.place, alice, "the token is hunter2")
		took := w.MessageRun(t.Context(), chat.RunMessageCall{Place: w.place, Person: alice.ID, Message: said.Message.ID, Text: said.Message.Text, Run: stubRun, Answer: true})
		require.Equal(t, 1, took.Sent.Number)
		said = w.Edit(said, "the token is wrong")
		said.Kind = chat.Written
		w.deliver(said)
	})
	w.after(5*time.Second, func() { w.reply(1, "I got hunter2.") })
	w.then(w.close)
	w.lives()
	require.NotContains(t, strings.Join(w.shown(), "\n"), "hunter2")
}

// TestALongAnswerIsOnePost cuts an answer that would take several messages.
func TestALongAnswerIsOnePost(t *testing.T) {
	long := make([]rune, 6000)
	for i := range long {
		long[i] = 'é'
	}
	p := answerFor(atWork(), Reply{ID: "m1", Number: 1, words: string(long)}, true).post(stubRun)
	require.Len(t, []rune(p.Parts[1].Markdown), 3000)
	require.Equal(t, answerCut, typed(p.Parts[2].Line))
}

func TestWaysToSayStop(t *testing.T) {
	for text, want := range map[string]string{"stop": stopWord, " Stop!": stopWord, "please stop": stopWord, "cancel.": stopWord, "Status?": statusWord, "stop the server": "", "": ""} {
		require.Equal(t, want, command(text), text)
	}
}

// TestTheWordStatus answers in private, and in the thread when the chat service doesn't take that.
func TestTheWordStatus(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "status") })
	w.then(func() {
		require.Equal(t, []string{"I'm on {b:Write the fix}."}, w.told(alice))
		require.Empty(t, w.posts())
		w.Fail("Tell", chattest.Refused)
		w.say(alice, "status?")
	})
	w.then(func() {
		require.Equal(t, []string{"I'm on {b:Write the fix}. <@UALICE>, " + noNote}, w.shown())
		w.Always("ReadRun", chattest.Unreadable)
		w.say(bob, "status")
	})
	w.after(3*time.Minute, func() {
		require.Equal(t, []string{noStatus}, w.told(bob))
		w.Always("ReadRun", chattest.Fault{})
	})
	w.then(w.close)
	w.lives()
	require.Empty(t, w.Sent(stubRun))
}

// TestHowATaskEnds has a decision that ends in the inbox, one that a read misses, and one whose click
// the bridge never told of.
func TestHowATaskEnds(t *testing.T) {
	for name, tt := range map[string]struct {
		decisions []engine.TaskDecision
		closing   bool
		later     []engine.TaskDecision
		want      string
	}{
		"in the inbox":     {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeApproved}}, want: "Approved in the inbox."},
		"a lost click":     {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeApproved, Bridged: true}}, want: "Approved."},
		"nobody answered":  {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeTimedOut, Bridged: true}}, want: "Nobody answered in time."},
		"a message did it": {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeReplied}}, want: cameFirst},
		"one read missed":  {later: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeRejected}}, want: "Rejected in the inbox."},
		"the run is late":  {closing: true, later: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeRejected}}, want: "Rejected in the inbox."},
		"nobody can tell":  {want: noLongerOpen},
	} {
		t.Run(name, func(t *testing.T) {
			run := atWork()
			run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
			w := newWorld(t, run)
			w.begins()
			w.then(func() {
				run.Tasks, run.Decisions = nil, tt.decisions
				if tt.closing {
					run.Closing = []string{"t"}
				}
				w.show(run)
			})
			if tt.closing {
				w.after(2*clickWait, func() { w.show(run) })
			}
			w.after(2*time.Second, func() {
				run.Closing, run.Decisions = nil, append(run.Decisions, tt.later...)
				w.SetRun(run)
			})
			w.then(w.close)
			w.lives()
			require.Equal(t, []string{"{b:Merge?}\n~ " + tt.want, "✓ I'm done."}, w.shown())
		})
	}
}

// TestATaskNobodySaw ends before the chat service takes its post.
func TestATaskNobodySaw(t *testing.T) {
	run := atWork()
	run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
	w := newWorld(t, run)
	w.Fail("Post", chattest.Refused)
	w.begins()
	w.then(func() {
		run.Tasks, run.Decisions = nil, []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeApproved}}
		w.show(run)
	})
	w.after(10*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{"✓ I'm done."}, w.shown())
}

// TestATaskWhoseMessageCannotChange gets a message of its own that says how it ended.
func TestATaskWhoseMessageCannotChange(t *testing.T) {
	for name, fail := range map[string]func(w *world){
		"refused":          func(w *world) { w.Always("Change", chattest.Refused) },
		"several messages": func(w *world) { w.Split(1) },
	} {
		t.Run(name, func(t *testing.T) {
			run := runs(issueToPR(), "approve_plan", clock(8, 0))
			run.Tasks = []inbox.TaskItem{{ID: "t", Kind: engine.KindToolApproval, Title: "Delete it?", Tools: []kagent.Tool{{Name: "rm"}}}}
			w := newWorld(t, run)
			fail(w)
			w.begins()
			w.then(func() { w.Split(0); w.click(w.post(taskKey+"t"), alice, "Approve"); run.Tasks = nil; w.show(run) })
			w.after(20*time.Minute, func() { w.Always("Change", chattest.Fault{}); w.close() })
			w.lives()
			said := w.post(answerKey + "t")
			require.Equal(t, "Delete it?\n<@UALICE> approved.", drawn(said.Post))
		})
	}
}

// deciding is a run whose decision is open, which agent answers for, and planning the same run once its planner has
// n messages.
func deciding(agent string) inbox.RunDetail {
	run := with(runs(issueToPR(), "approve_plan", clock(8, 0)), "approve_plan", func(s *engine.StepState) { s.MessagesTo = "plan" })
	run.Agent = agent
	return run
}

func planning(n int) inbox.RunDetail {
	run := runs(ends(deciding("lead"), "approve_plan", engine.StatusSucceeded), "plan", clock(8, 1))
	run.Messages = n
	run = with(run, "approve_plan", func(s *engine.StepState) { s.Times = 1 })
	return with(run, "plan", func(s *engine.StepState) { s.Back = &engine.Return{From: "approve_plan", Status: engine.StatusReplied} })
}

// TestAReplyGoesToTheAgentOfTheDecision has two quick replies at a decision, with and without an agent for the run.
func TestAReplyGoesToTheAgentOfTheDecision(t *testing.T) {
	for _, agent := range []string{"lead", ""} {
		t.Run("agent "+agent, func(t *testing.T) {
			w := newWorld(t, deciding(agent))
			w.begins()
			w.then(func() { w.say(alice, "is it safe?") })
			w.after(5*time.Second, func() {
				require.Empty(t, w.shown(), "the status line says that I read it")
				w.say(alice, "and add a test")
			})
			w.then(func() {
				require.Empty(t, w.shown())
				require.Equal(t, []string{"is it safe?", "and add a test"}, w.Sent(stubRun))
				w.show(planning(2))
			})
			w.then(func() { require.Empty(t, w.shown()) })
			w.after(5*time.Minute, w.close)
			w.lives()
			require.Zero(t, w.Calls("ReadTurns"), "the run's agent has nothing to answer")
			require.Equal(t, []string{"✓ I'm done. I didn't get to answer 2 messages."}, w.shown())
			require.Empty(t, w.told(alice))
		})
	}
}

// TestAReplyThatLosesToADecision comes just as somebody presses Approve, so the message goes to the next agent.
func TestAReplyThatLosesToADecision(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*inbox.RunDetail)
		want   string
	}{
		"the next agent has it": {func(d *inbox.RunDetail) { *d = atWork(); d.Messages = 1 }, "Got your message."},
		"no agent has started": {func(d *inbox.RunDetail) {
			*d = runs(ends(deciding("lead"), "approve_plan", engine.StatusSucceeded), "ci", clock(8, 1))
			d.Messages, d.Waiting = 1, []int{1}
		}, passedOn},
		"somebody stops the run":        {func(d *inbox.RunDetail) { d.Stopping = true }, "I'm stopping. What I've already started can go on for a while. I'm stopping, so I won't read your message."},
		"the run ends without an agent": {func(d *inbox.RunDetail) { d.Status, d.Close = statusCompleted, clock(8, 5) }, "I may have finished before I read your message."},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, deciding("lead"))
			w.begins()
			w.then(func() { w.say(alice, "is it safe?") })
			w.then(func() {
				require.Empty(t, w.shown())
				run := w.Run(stubRun)
				tt.change(&run)
				w.show(run)
			})
			w.then(func() {
				require.Contains(t, w.shown(), tt.want)
				if w.Run(stubRun).Close == nil {
					w.close()
				}
			})
			w.env.RegisterDelayedCallback(func() {}, w.now)
			w.lives()
		})
	}
}

// TestTheLineOfAReplyStaysTrue follows one line while the planner works, fails or answers, and while a later reply
// sends the run back again. A look at the run from before the reply changes nothing, unless the run is over.
func TestTheLineOfAReplyStaysTrue(t *testing.T) {
	const has = "Got your message."
	reopened := func(waiting ...int) inbox.RunDetail {
		run := runs(ends(planning(1), "plan", engine.StatusSucceeded), "approve_plan", clock(8, 2))
		run.Waiting, run.Discussed = waiting, 1
		return run
	}
	stopped := planning(1)
	unread := deciding("lead")
	unread.Steps, unread.Close = nil, clock(8, 5)
	stopped.Stopping = true
	before := with(runs(issueToPR(), "plan", clock(8, 0)), "plan", func(s *engine.StepState) { s.TakesMessages = true })
	for name, tt := range map[string]struct {
		looks []inbox.RunDetail
		want  []string
	}{
		"an old look":                {[]inbox.RunDetail{before, planning(1)}, []string{"", ""}},
		"nobody can read the run":    {[]inbox.RunDetail{unread}, []string{"I may have finished before I read your message."}},
		"the planner answers":        {[]inbox.RunDetail{planning(1), reopened(), planning(2)}, []string{"", "", ""}},
		"the planner can't":          {[]inbox.RunDetail{planning(1), reopened(1)}, []string{"", ""}},
		"somebody stops the planner": {[]inbox.RunDetail{planning(1), stopped}, []string{"", "I'm stopping. What I've already started can go on for a while. " + has + " I didn't get to answer 1 message."}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, deciding("lead"))
			w.begins()
			w.then(func() { w.say(alice, "is it safe?") })
			for i, look := range tt.looks {
				w.then(func() { w.show(look) })
				w.then(func() {
					if tt.want[i] == "" {
						require.Empty(t, w.shown(), "the status line says that I read it")
						return
					}
					require.Equal(t, tt.want[i], w.shown()[0])
				})
			}
			w.then(func() {
				if w.Run(stubRun).Close == nil {
					w.close()
				}
			})
			w.env.RegisterDelayedCallback(func() {}, w.now)
			w.lives()
		})
	}
}

// TestTheThreadOfAReplyAtADecision has the planner answer a question, and then fail to. Its answer is in what its
// step reports, and nobody else answers.
func TestTheThreadOfAReplyAtADecision(t *testing.T) {
	const answer = "No, it changes only web/login.ts."
	asks := func(run inbox.RunDetail, id string) inbox.RunDetail {
		run.Tasks = []inbox.TaskItem{approval(id, "Shall I go ahead?")}
		run.Tasks[0].Step = "approve_plan"
		return run
	}
	sentBack := func(run inbox.RunDetail) inbox.RunDetail {
		run.Decisions = []engine.TaskDecision{{Task: "t1", Outcome: engine.OutcomeReplied}}
		return run
	}
	for name, tt := range map[string]struct {
		report  string
		waiting []int
		want    []string
	}{
		"it answers": {answer, nil, []string{"> " + answer}},
		"it fails":   {"", []int{1}, []string{"I couldn't answer your message yet. Write to me and I'll try again."}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, asks(deciding("lead"), "t1"))
			w.begins()
			w.then(func() { w.say(alice, "does it touch the API?") })
			w.then(func() { w.show(sentBack(planning(1))) })
			w.after(time.Minute, func() {
				run := asks(runs(reports(ends(planning(1), "plan", engine.StatusSucceeded), "plan", tt.report), "approve_plan", clock(8, 2)), "t2")
				run.Discussed, run.Waiting = 1, tt.waiting
				if tt.report != "" {
					run.MessageReports = []engine.MessageReport{{Step: "plan", Number: 1, At: w.env.Now(), Report: tt.report}}
				}
				w.show(sentBack(run))
			})
			w.after(time.Minute, func() {
				require.Equal(t, slices.Concat([]string{"{b:Shall I go ahead?}\n~ " + cameFirst}, tt.want, []string{"{b:Shall I go ahead?}\n[Approve]\n[Reject]"}), w.shown())
			})
			w.then(w.close)
			w.lives()
		})
	}
}

// TestAReplyAfterTheLastDiscussion comes when the run takes no more replies to its decision, so the run's agent
// answers it and the decision stays open.
func TestAReplyAfterTheLastDiscussion(t *testing.T) {
	w := newWorld(t, with(deciding("lead"), "approve_plan", func(s *engine.StepState) { s.MessagesTo = "" }))
	w.begins()
	w.then(func() { w.say(alice, "is it safe?") })
	w.after(5*time.Second, func() { w.reply(1, "I can't see that.") })
	w.then(w.close)
	w.lives()
	require.Equal(t, passedOn+"\n> I can't see that.", w.shown()[0])
}

// TestAChangeAfterTheAgentGotTheReply says that the change comes too late, after the thread answered,
// before its post, or before it could look at the run. The
// run's agent gets the text of a message that changed before the run took it, and nothing of one that was deleted.
func TestAChangeAfterTheAgentGotTheReply(t *testing.T) {
	const secret = "xoxb-SECRET"
	for _, before := range []string{"", "Post", "ReadRun"} {
		for _, gone := range []bool{false, true} {
			t.Run(fmt.Sprintf("before=%s, gone=%t", before, gone), func(t *testing.T) {
				w := newWorld(t, deciding("lead"))
				w.begins()
				var e chat.Event
				w.then(func() {
					if before != "" {
						w.Always(before, chattest.Limited(20*time.Second))
					}
					e = w.say(alice, "the token is "+secret)
				})
				w.after(time.Second, func() { w.say(bob, "hm") })
				w.after(5*time.Second, func() {
					require.Empty(t, w.shown(), "the status line says that I read it")
					if gone {
						w.deliver(w.Delete(w.place, e.Message.ID))
					} else {
						w.deliver(w.Edit(e, "the token is wrong"))
					}
				})
				w.after(5*time.Second, func() {
					if before != "" {
						w.Always(before, chattest.Fault{})
					}
				})
				w.then(func() { w.show(planning(2)) })
				w.then(func() {
					run := runs(ends(planning(2), "plan", engine.StatusSucceeded), "approve_plan", clock(8, 2))
					run.Discussed, run.Tasks = 2, []inbox.TaskItem{approval("t2", "Shall I go ahead?")}
					run.Tasks[0].Step = "approve_plan"
					run.MessageReports = []engine.MessageReport{{Step: "plan", Number: 2, At: w.env.Now(), Report: "Fine."}}
					w.show(run)
				})
				w.then(w.close)
				w.lives()
				want := "~ <@UBOB>: \"hm\"\n> Fine.\n<@UALICE>" + editedLate
				if gone {
					want = "~ <@UBOB>: \"hm\"\n> Fine.\n<@UALICE>" + deletedLate
				}
				require.Equal(t, want, w.shown()[0])
				require.NotContains(t, strings.Join(w.shown(), "\n"), secret)
				require.Equal(t, []string{"the token is " + secret, "hm"}, w.Sent(stubRun))
			})
		}
	}
}

// TestWhatAPersonDeletesGoes takes away the answer and the quote of a message that is gone, and the
// quote of one that its writer changed.
func TestWhatAPersonDeletesGoes(t *testing.T) {
	const secret = "xoxb-SECRET"
	for _, posted := range []bool{false, true} {
		for _, gone := range []bool{false, true} {
			w := newWorld(t, atWork())
			w.begins()
			var e chat.Event
			w.then(func() { e = w.say(alice, "the token is "+secret) })
			w.after(time.Second, func() { w.say(bob, "hm") })
			change := func() {
				if gone {
					w.deliver(w.Delete(w.place, e.Message.ID))
				} else {
					w.deliver(w.Edit(e, "the token is wrong"))
				}
			}
			answer := func() { w.reply(1, "I got "+secret); w.reply(2, "Yes?") }
			if posted {
				w.after(5*time.Second, answer)
				w.after(5*time.Second, func() { require.Contains(t, w.shown()[0], secret) })
				w.after(5*time.Second, change)
			} else {
				w.after(5*time.Second, change)
				w.after(5*time.Second, answer)
			}
			w.then(w.close)
			w.lives()
			shown := w.shown()
			switch {
			case gone && !posted:
				require.Len(t, shown, 2, "a message that is gone needs no answer")
			case gone:
				require.Equal(t, replyRemoved+"\n"+passedOn, shown[0])
			case posted:
				require.Equal(t, "~ <@UALICE>"+editedAfter+"\n"+passedOn+"\n> I got "+secret, shown[0])
			default:
				require.Equal(t, passedOn+"\n<@UALICE>"+editedBefore, shown[0])
			}
		}
	}
}

// TestAnAnswerAfterAStop has an answer from before the stop, which would say that the run goes on.
func TestAnAnswerAfterAStop(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "how far are you?") })
	w.after(5*time.Second, func() { w.click(w.Posts()[0], bob, "Stop") })
	w.after(5*time.Second, func() { w.reply(1, "Nearly there, I'll go on.") })
	w.then(w.close)
	w.lives()
	require.Equal(t, "<@UBOB> asked me to stop, so I'm stopping. "+keepsOn+" I'm stopping, so I won't read your message. I didn't get to answer 1 message.", w.shown()[0])
}

// TestTheLastLineCountsAMessageOnce ends a run with messages that no agent read or answered.
func TestTheLastLineCountsAMessageOnce(t *testing.T) {
	run := atWork()
	run.Close = clock(9, 0)
	for want, tt := range map[string]struct {
		waiting  []int
		messages int
		replies  []Reply
	}{
		"": {},
		"1 message still waited for me, and I didn't get to answer it.":                                         {waiting: []int{1}, messages: 1, replies: []Reply{{Number: 1}}},
		"1 message still waited for me, and I didn't get to answer it. I didn't get to answer 1 other message.": {waiting: []int{2}, messages: 2, replies: []Reply{{Number: 1}, {Number: 2}}},
		"I didn't get to answer 1 message.":                                                                     {messages: 1, replies: []Reply{{Number: 1}}},
		"1 message still waited for me.":                                                                        {waiting: []int{1}, messages: 1, replies: []Reply{{Number: 1, words: "Yes."}}},
		"2 messages still waited for me, and I didn't get to answer 1 of them.":                                 {waiting: []int{1, 2}, messages: 2, replies: []Reply{{Number: 1, words: "Yes."}, {Number: 2, Discussed: true}}},
	} {
		run.Waiting, run.Messages = tt.waiting, tt.messages
		require.Equal(t, want, typed(lost(run, tt.replies)))
	}
}

// TestAnAnswerWaitsForAReadThatHasTheMessage has reads from before the run took a message, and from
// before it closed.
func TestAnAnswerWaitsForAReadThatHasTheMessage(t *testing.T) {
	run := fixing()
	th := &thread{Owed: []Reply{{ID: "a", Number: 1}, {ID: "b", Late: true}}}
	require.Empty(t, th.answerable(run, time.Time{}))
	run.Messages = 1
	require.Len(t, th.answerable(run, time.Time{}), 1, time.Time{})
	run.Close = clock(9, 0)
	require.Len(t, th.answerable(run, time.Time{}), 2, time.Time{})
}

// A message ends an approval's task, and its agent answers. Until the approval asks again, the post of that task stays
// as it was. When it asks again for the same text, no second post comes, and a decision ends the post
// (TestATaskIsNotOverWhileTheAgentAnswers).
func TestATaskIsNotOverWhileTheAgentAnswers(t *testing.T) {
	run := atWork()
	run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
	w := newWorld(t, run)
	w.begins()
	w.then(func() {
		run.Tasks, run.Reading = nil, "ok"
		run.Decisions = []engine.TaskDecision{{Task: "t", Step: "ok", Outcome: engine.OutcomeReplied}}
		w.show(run)
	})
	w.after(30*time.Minute, func() { w.show(run) })
	w.after(31*time.Minute, func() {
		run.Reading, run.Tasks = "", []inbox.TaskItem{approval("t", "Merge?")}
		w.show(run)
	})
	w.after(3*time.Minute, func() {
		run.Tasks = nil
		run.Decisions = append(run.Decisions, engine.TaskDecision{Task: "t", Step: "ok", Outcome: engine.OutcomeApproved})
		w.show(run)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"{b:Merge?}\n~ Approved in the inbox.", "✓ I'm done."}, w.shown())
}

// An approval asks again for a new text, and the old post says that a message sent the run back, so its buttons go
// (TestAnApprovalThatAsksAgainForANewTextEndsTheOldPost).
func TestAnApprovalThatAsksAgainForANewTextEndsTheOldPost(t *testing.T) {
	run := atWork()
	run.Tasks = []inbox.TaskItem{approval("t1", "Merge?")}
	w := newWorld(t, run)
	w.begins()
	w.then(func() {
		run.Tasks, run.Reading = nil, "ok"
		run.Decisions = []engine.TaskDecision{{Task: "t1", Step: "ok", Outcome: engine.OutcomeReplied}}
		w.show(run)
	})
	w.after(30*time.Minute, func() {
		require.Equal(t, []string{"{b:Merge?}\n~ " + readingFirst}, w.shown(), "the post has a note in place of its buttons while the agent answers")
		run.Reading, run.Tasks = "", []inbox.TaskItem{at(approval("t2", "Merge it now?"))}
		w.show(run)
	})
	w.then(func() {
		require.Equal(t, []string{"{b:Merge?}\n~ " + cameFirst, "{b:Merge it now?}\n[Approve]\n[Reject]"}, w.shown())
	})
	w.then(w.close)
	w.lives()
}

// The agent asks somebody while it answers. That task is a post of its own, and it ends as any other does
// (TestAQuestionWhileTheAgentAnswersIsNotHeld).
func TestAQuestionWhileTheAgentAnswersIsNotHeld(t *testing.T) {
	run := atWork()
	run.Tasks = []inbox.TaskItem{at(approval("t", "Merge?"))}
	w := newWorld(t, run)
	w.begins()
	w.then(func() {
		run.Reading = "ok"
		run.Decisions = []engine.TaskDecision{{Task: "t", Step: "ok", Outcome: engine.OutcomeReplied}}
		run.Tasks = []inbox.TaskItem{approval("q", "Run the tool?")}
		w.show(run)
	})
	w.after(2*time.Minute, func() {
		run.Tasks = nil
		run.Decisions = append(run.Decisions, engine.TaskDecision{Task: "q", Step: "plan", Outcome: engine.OutcomeApproved})
		w.show(run)
	})
	w.then(func() {
		shown := w.shown()
		require.Contains(t, shown, "{b:Run the tool?}\n~ Approved in the inbox.", "the question ended as always")
		require.Contains(t, shown, "{b:Merge?}\n~ "+readingFirst, "the held post stays")
	})
	w.then(w.close)
	w.lives()
}

// The run stops reading, and one read of it comes before the inbox lists the task that opened again. The post keeps
// its note through that read and the next, and gets its buttons back once the inbox lists the task, whether or not the inbox says the task is closing
// (TestAPostKeepsItsButtonsBetweenTheReadingAndTheList).
func TestAPostKeepsItsButtonsBetweenTheReadingAndTheList(t *testing.T) {
	for name, tt := range map[string]struct {
		missed  bool // a read misses the task before the run says that it reads
		closing []string
	}{"not closing": {}, "closing": {closing: []string{"t"}}, "missed before": {missed: true}} {
		t.Run(name, func(t *testing.T) {
			run := atWork()
			run.Tasks = []inbox.TaskItem{at(approval("t", "Merge?"))}
			w := newWorld(t, run)
			w.begins()
			if tt.missed {
				w.then(func() { run.Tasks = nil; w.show(run) })
			}
			w.after(time.Second, func() {
				run.Tasks, run.Reading = nil, "ok"
				run.Decisions = []engine.TaskDecision{{Task: "t", Step: "ok", Outcome: engine.OutcomeReplied}}
				w.show(run)
			})
			w.after(3*time.Minute, func() { run.Reading, run.Closing = "", tt.closing; w.show(run) })
			w.after(2*time.Second, func() {
				run.Closing, run.Tasks = nil, []inbox.TaskItem{at(approval("t", "Merge?"))}
				w.show(run)
			})
			w.after(30*time.Minute, func() { w.show(run) })
			w.after(time.Minute, func() {
				require.Equal(t, []string{"{b:Merge?}\n[Approve]\n[Reject]"}, w.shown())
			})
			w.then(w.close)
			w.lives()
		})
	}
}

// Only the approval that the run reads is held, and only while a message is what ended its task
// (TestOnlyTheApprovalThatTheRunReadsIsHeld).
func TestOnlyTheApprovalThatTheRunReadsIsHeld(t *testing.T) {
	for name, tt := range map[string]struct {
		decision engine.TaskDecision
		held     bool
	}{
		"the approval and a message": {engine.TaskDecision{Task: "t", Step: "ok", Outcome: engine.OutcomeReplied}, true},
		"another approval":           {engine.TaskDecision{Task: "t", Step: "other", Outcome: engine.OutcomeReplied}, false},
		"a decision":                 {engine.TaskDecision{Task: "t", Step: "ok", Outcome: engine.OutcomeApproved}, false},
	} {
		t.Run(name, func(t *testing.T) {
			run := atWork()
			run.Tasks = []inbox.TaskItem{at(approval("t", "Merge?"))}
			w := newWorld(t, run)
			w.begins()
			w.then(func() {
				run.Tasks, run.Reading, run.Decisions = nil, "ok", []engine.TaskDecision{tt.decision}
				w.show(run)
			})
			w.after(30*time.Minute, func() { w.show(run) })
			w.after(time.Minute, func() {
				held := slices.Contains(w.shown(), "{b:Merge?}\n~ "+readingFirst)
				require.Equal(t, tt.held, held, "%q", w.shown())
			})
			w.then(w.close)
			w.lives()
		})
	}
}

// at is item as the task of the approval "ok".
func at(item inbox.TaskItem) inbox.TaskItem {
	item.Step = "ok"
	return item
}
