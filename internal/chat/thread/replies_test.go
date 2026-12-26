package thread

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

const (
	passedOn = "I'll pass your message to the next agent that starts."
	keptBack = "I kept your message back, to leave the decision open."
	tooLate  = keptBack + " That decision is over now. Reply again if you still want to say it."
	passOn   = "Send my message to the agent"
)

// TestEveryReplyGetsAnAnswer has what a run without an agent for people answers, by where it is.
func TestEveryReplyGetsAnAnswer(t *testing.T) {
	on := func(step string, change func(*engine.StepState)) inbox.RunDetail {
		run := runs(issueToPR(), step, clock(9, 0))
		run.Messages, run.Unread = 1, 1
		return with(run, step, change)
	}
	nothing := func(*engine.StepState) {}
	paused := on("implement", nothing)
	paused.Tasks = []inbox.TaskItem{{ID: "q", Kind: engine.KindQuestion, Title: "Which one?"}}
	stopping := on("implement", nothing)
	stopping.Stopping = true
	taken := on("plan", func(s *engine.StepState) { s.Back = &engine.Return{From: "approve_plan", Status: engine.StatusReplied} })
	taken.Unread = 0
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"an agent works":                 {on("implement", nothing), "I'm on Write the fix. " + passedOn},
		"an agent takes messages":        {on("implement", func(s *engine.StepState) { s.TakesMessages = true }), "I'm on Write the fix. The agent gets your message when it finishes what it's doing, if there's time."},
		"it works again":                 {on("implement", func(s *engine.StepState) { s.Times = 2 }), "I'm on Write the fix (2nd time). " + passedOn},
		"an agent waits for someone":     {paused, "I'm on Write the fix, and I'm waiting for an answer. A reply here doesn't give it. " + passedOn},
		"an approval":                    {on("approve_plan", nothing), "I'm waiting for a decision: Approve the plan. A reply here doesn't decide it. " + passedOn},
		"an approval that takes replies": {on("approve_plan", func(s *engine.StepState) { s.DiscussWith = "plan" }), "I'm waiting for a decision: Approve the plan. The agent for Write a plan gets your message. After that, I'll ask for the decision again."},
		"the approval that it closed":    {taken, "I'm on Write a plan. The agent has your message. After that, I'll ask for the decision again."},
		"an event":                       {on("ci", nothing), "I'm waiting for an event: Wait for the tests. " + passedOn},
		"no step runs":                   {on("implement", func(s *engine.StepState) { s.Status = engine.StatusSucceeded }), "I'm between two steps. " + passedOn},
		"it is stopping":                 {stopping, "I'm stopping. An agent can keep working for a while. I start no more agents, so none will read your message."},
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
	require.Contains(t, shown[0], "I'm on {b:Write the fix}. I'll pass your ")
	require.Equal(t, []string{
		"I'm on {b:Write the fix}. <@UALICE>, I can only read text, so I didn't get your file.",
		"I'm on {b:Write the fix}. <@UBOB>, I can't take messages from you here.",
		"I'm on {b:Write the fix}. <@UBOB>, too many messages wait for an agent, so I didn't pass yours on. Send it again later.",
		"I'm done. 2 messages still waited for an agent.",
	}, shown[len(shown)-4:])
	require.Equal(t, []string{unmapped}, w.told(chat.Person{ID: "UCAROL"}))
}

// TestTheRunsAgentAnswers has two quick messages, which get an answer each and in order.
func TestTheRunsAgentAnswers(t *testing.T) {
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
		"~ <@UALICE>: \"why a channel?\"\nIt *blocks*.\n~ " + passedOn,
		"~ <@UBOB>: \"how far are you?…\"\nNot far.\n~ " + passedOn,
		"I'm done. 2 messages still waited for an agent.",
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
	require.Equal(t, "Because.\n~ "+passedOn, w.shown()[0])
}

// TestASlowAgent gives no answer within its time, and nobody signals when it does.
func TestASlowAgent(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "why?") })
	w.after(engine.RunTurnTimeout-2*time.Second, func() { require.Empty(t, w.posts()) })
	w.after(10*time.Second, func() {
		require.Equal(t, []string{"I couldn't answer that. I'm on {b:Write the fix}.\n~ " + passedOn}, w.shown())
	})
	w.then(func() { w.say(alice, "and now?") })
	w.after(10*time.Second, func() { w.Reply(w.place, stubRun, 2, "Now I can.") })
	w.after(engine.RunTurnTimeout, w.close)
	w.lives()
	require.Equal(t, "Now I can.\n~ "+passedOn, w.shown()[1], "the read at the end of its time has it")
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
	require.Len(t, []rune(p.Parts[0].Markdown), 3000)
	require.Equal(t, answerCut, typed(p.Parts[1].Line))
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

// TestAPersonStopsARun asks first, and the end says who did it.
func TestAPersonStopsARun(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "please stop") })
	w.then(func() {
		require.Equal(t, []string{askStop + "\n[Stop]"}, w.told(alice))
		for _, m := range w.Posts() {
			if m.To == alice.ID {
				w.click(m, alice, "Stop")
			}
		}
	})
	w.then(func() {
		require.Equal(t, []string{"<@UALICE> asked me to stop, so I'm stopping. " + keepsOn}, w.shown())
		w.say(bob, "stop")
	})
	w.then(func() {
		require.Equal(t, []string{"<@UALICE> asked me to stop, so I'm stopping. " + keepsOn}, w.told(bob))
		run := w.Run(stubRun)
		run.Status, run.Close, run.Stopping = string(statusCanceled), new(w.env.Now()), false
		w.show(run)
	})
	w.lives()
	require.Equal(t, "I've stopped, as <@UALICE> asked.", w.shown()[1])
}

// TestAStopAfterTheRunIsRead has the thread hear of the stop before a read shows it.
func TestAStopAfterTheRunIsRead(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		e := w.Click(w.Posts()[0], alice, "Stop")
		run := w.Run(stubRun)
		run.Stopping = false
		w.SetRun(run)
		w.deliver(e)
	})
	w.then(func() { require.Contains(t, w.first(), "\nStopping.\n") })
	w.then(w.close)
	w.lives()
}

// TestTheRunShowsAClickFirst has the read of a run come before the click that it shows.
func TestTheRunShowsAClickFirst(t *testing.T) {
	asking := runs(issueToPR(), "approve_plan", clock(8, 0))
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	w := newWorld(t, asking)
	w.begins()
	w.then(func() {
		e := w.Click(w.post(taskKey+gateTask(1)), alice, "Reject")
		no := leaves(ends(asking, "approve_plan", engine.StatusRejected), new(w.env.Now()), statusCompleted, ir.Result{})
		no.Declined, no.Decisions = true, []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeRejected, Bridged: true}}
		w.show(no)
		w.env.RegisterDelayedCallback(func() { w.deliver(e) }, 4*time.Second)
	})
	w.lives()
	require.Equal(t, []string{"{b:Shall I go ahead?}\n~ <@UALICE> rejected.", "<@UALICE> said no to {b:Approve the plan}, so I've stopped."}, w.shown())
}

// TestALateClickNamesWhoDecided when the task's post already shows how it ended. The inbox took the click,
// so nobody hears that they were late, and only the first click counts.
func TestALateClickNamesWhoDecided(t *testing.T) {
	asking := runs(issueToPR(), "approve_plan", clock(8, 0))
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	w := newWorld(t, asking)
	w.begins()
	var first, again chat.Event
	w.then(func() {
		first, again = w.Click(w.post(taskKey+gateTask(1)), alice, "Approve"), w.Click(w.post(taskKey+gateTask(1)), bob, "Reject")
		approved := moves(asking, "approve_plan", "", "implement")
		approved.Tasks, approved.Decisions = nil, []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true}}
		w.show(approved)
	})
	w.then(func() {
		require.Contains(t, w.shown(), "{b:Shall I go ahead?}\n~ Approved.")
		w.deliver(first)
	})
	w.then(func() { w.deliver(first); w.deliver(again) })
	w.then(w.close)
	out := w.lives()
	require.Contains(t, w.shown(), "{b:Shall I go ahead?}\n~ <@UALICE> approved.")
	require.Empty(t, append(w.told(alice), w.told(bob)...))
	require.Len(t, out.Decided, 1)
}

// TestALateStop comes when the thread has told the end. It adds no post, and a status names who did it.
func TestALateStop(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	stop := w.Click(w.Posts()[0], alice, "Stop")
	w.SetRun(leaves(run, clock(8, 0), string(statusCanceled), ir.Result{}))
	w.after(0, func() { w.deliver(stop); w.say(bob, "status") })
	w.env.ExecuteWorkflow(Workflow, Input{Place: w.place, Carried: &State{Run: stubRun, First: w.place.Thread, Rooted: true, Closed: *clock(8, 0), Told: map[string]bool{firstKey: true, closedKey: true}}})
	require.NoError(t, w.env.GetWorkflowError())
	require.Empty(t, w.shown())
	require.Equal(t, []string{"I've stopped, as <@UALICE> asked."}, w.told(bob))
	require.Empty(t, w.told(alice))
}

// TestHowATaskEnds has a decision that ends in the inbox, one that a read misses, and one whose click
// the bridge never told of.
func TestHowATaskEnds(t *testing.T) {
	for name, tt := range map[string]struct {
		decisions []engine.TaskDecision
		later     []engine.TaskDecision
		want      string
	}{
		"in the inbox":     {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeApproved}}, want: "Approved in the inbox."},
		"a lost click":     {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeApproved, Bridged: true}}, want: "Approved."},
		"nobody answered":  {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeTimedOut, Bridged: true}}, want: "Nobody answered in time."},
		"a message did it": {decisions: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeReplied}}, want: "A message sent this back to the agent."},
		"one read missed":  {later: []engine.TaskDecision{{Task: "t", Outcome: engine.OutcomeRejected}}, want: "Rejected in the inbox."},
		"nobody can tell":  {want: noLongerOpen},
	} {
		t.Run(name, func(t *testing.T) {
			run := atWork()
			run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
			w := newWorld(t, run)
			w.begins()
			w.then(func() {
				run.Tasks, run.Decisions = nil, tt.decisions
				w.show(run)
			})
			w.after(2*time.Second, func() {
				run.Decisions = append(run.Decisions, tt.later...)
				w.SetRun(run)
			})
			w.then(w.close)
			w.lives()
			require.Equal(t, []string{"{b:Merge?}\n~ " + tt.want, "I'm done."}, w.shown())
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
	require.Equal(t, []string{"I'm done."}, w.shown())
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

// held is a thread whose decision is open, with an answer to a message that it kept back.
func held(t *testing.T, run inbox.RunDetail) (*world, *chat.Event) {
	w := newWorld(t, run)
	asked := new(chat.Event)
	w.begins()
	w.then(func() { *asked = w.say(alice, "is it safe?") })
	w.after(5*time.Second, func() { w.reply(1, "I can't see the plan itself.") })
	w.then(func() {
		require.Equal(t, []string{"I can't see the plan itself.\n~ " + keptBack + "\n[" + passOn + "]"}, w.shown())
	})
	return w, asked
}

func discussed() inbox.RunDetail {
	run := with(runs(issueToPR(), "approve_plan", clock(8, 0)), "approve_plan", func(s *engine.StepState) { s.DiscussWith = "plan" })
	run.Agent = "lead"
	return run
}

// TestAskingForChanges sends the message as its writer changed it, also when nobody told the thread.
func TestAskingForChanges(t *testing.T) {
	w, asked := held(t, discussed())
	w.then(func() {
		w.click(w.posts()[0], bob, passOn)
	})
	w.then(func() {
		require.Equal(t, []string{"Only <@UALICE> can pass that message on. Reply with your own."}, w.told(bob))
		require.Empty(t, w.Sent(stubRun))
		w.Edit(*asked, "is it safe? Add a test.")
	})
	w.after(time.Second, func() {
		w.click(w.posts()[0], alice, passOn)
		w.click(w.posts()[0], alice, passOn)
	})
	w.then(func() {
		require.Equal(t, []string{"is it safe? Add a test."}, w.Sent(stubRun))
		run := runs(discussed(), "plan", clock(8, 1))
		run.Messages = 1
		run = with(run, "plan", func(s *engine.StepState) { s.Back = &engine.Return{From: "approve_plan", Status: engine.StatusReplied} })
		w.show(run)
	})
	w.then(func() {
		require.Equal(t, []string{"I can't see the plan itself.\n~ The agent has your message. After that, I'll ask for the decision again."}, w.shown())
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, "I'm done.", w.shown()[1])
}

// TestAButtonIsForOneDecision takes the button away when its decision is over.
func TestAButtonIsForOneDecision(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*inbox.RunDetail)
		want   string
	}{
		"the run went on": {func(d *inbox.RunDetail) { *d = atWork() }, tooLate},
		"the next one":    {func(d *inbox.RunDetail) { d.Steps[1].Times = 2 }, tooLate},
		"the run is over": {func(d *inbox.RunDetail) { d.Status, d.Close = statusCompleted, clock(8, 5) }, "I kept your message back, and this is over now."},
		"a stop":          {func(d *inbox.RunDetail) { d.Stopping = true }, keptBack + " That decision is over now."},
	} {
		t.Run(name, func(t *testing.T) {
			w, _ := held(t, discussed())
			w.then(func() {
				run := discussed()
				tt.change(&run)
				w.show(run)
			})
			w.then(func() {
				require.Equal(t, "I can't see the plan itself.\n~ "+tt.want, w.shown()[0])
				if w.Run(stubRun).Close == nil {
					w.close()
				}
			})
			w.env.RegisterDelayedCallback(func() {}, w.now)
			w.lives()
		})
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
				require.Equal(t, replyRemoved+"\n~ "+passedOn, shown[0])
			case posted:
				require.Equal(t, "~ <@UALICE>"+editedAfter+"\nI got "+secret+"\n~ "+passedOn, shown[0])
			default:
				require.Equal(t, "<@UALICE>"+editedBefore+"\n~ "+passedOn, shown[0])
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
	require.Equal(t, "<@UBOB> asked me to stop, so I'm stopping. "+keepsOn+" I start no more agents, so none will read your message. I didn't get to answer 1 message.", w.shown()[0])
}

// TestTheLastLineCountsAMessageOnce ends a run with messages that no agent read or answered.
func TestTheLastLineCountsAMessageOnce(t *testing.T) {
	run := atWork()
	run.Close = clock(9, 0)
	for want, tt := range map[string]struct {
		unread, messages, kept int
		replies                []Reply
	}{
		"": {},
		"1 message still waited for an agent, and I didn't get to answer it.":                                                 {unread: 1, messages: 1, replies: []Reply{{Number: 1}}},
		"2 messages still waited for an agent, and I didn't get to answer 1 of them. I didn't get to answer 1 other message.": {unread: 1, messages: 2, kept: 1, replies: []Reply{{Number: 1}, {Number: 2}}},
		"I didn't get to answer 1 message.":    {messages: 1, replies: []Reply{{Number: 1}}},
		"1 message still waited for an agent.": {unread: 1, messages: 1, replies: []Reply{{Number: 1, words: "Yes."}}},
	} {
		run.Unread, run.Messages = tt.unread, tt.messages
		require.Equal(t, want, typed(lost(run, tt.kept, tt.replies)))
	}
}

// TestAnAnswerWaitsForAReadThatHasTheMessage has reads from before the run took a message, and from
// before it closed.
func TestAnAnswerWaitsForAReadThatHasTheMessage(t *testing.T) {
	run := fixing()
	th := &thread{Owed: []Reply{{ID: "a", Number: 1}, {ID: "b", Late: true}}}
	require.Empty(t, th.answerable(run))
	run.Messages = 1
	require.Len(t, th.answerable(run), 1)
	run.Close = clock(9, 0)
	require.Len(t, th.answerable(run), 2)
}
