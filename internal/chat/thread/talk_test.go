package thread

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// carol is somebody whom the bridge can't match.
var carol = chat.Person{ID: "UCAROL"}

// newTalk is a thread that alice begins with text in a channel where an agent answers.
func newTalk(t *testing.T, text string) (*world, chat.Event) {
	w, e := newAsk(t, text)
	w.AgentAnswers()
	return w, e
}

// answers has the channel's agent answer its turn n, and signal it.
func (w *world) answers(n int, text string) {
	w.Reply(w.place, "", n, text)
	w.env.SignalWorkflow(engine.TurnChangedSignal, nil)
}

// asked are the texts that the channel's agent got.
func (w *world) asked() []string {
	var out []string
	for _, a := range w.Asked() {
		out = append(out, a.Text)
	}
	return out
}

// TestATalkInAChannel goes on without a mention, also when the thread's workflow ended after an answer. Side
// talk makes no turn, and only the first answer says how to go on.
func TestATalkInAChannel(t *testing.T) {
	w, e := newTalk(t, bot+"why is it red?")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{"why is it red?"}, w.asked())
		require.Empty(t, w.posts(), "the turn still runs")
		w.say(bob, "@alice do you mean the budget one?")
		w.say(alice, "@bob right")
	})
	w.after(5*time.Second, func() { w.answers(1, " Which one? ") })
	w.again(w.lives(), time.Minute)
	w.after(0, func() { w.say(bob, "the budget one, "+bot+"@alice") })
	w.after(5*time.Second, func() { w.answers(2, "Done.") })
	w.lives()
	require.Equal(t, []string{"Which one?\n~ " + hintCalled, "Done."}, w.shown())
	asked := w.Asked()
	require.Len(t, asked, 2, "side talk makes no turn")
	require.Equal(t, []string{alice.ID, bob.ID}, []string{asked[0].Person, asked[1].Person})
	require.Equal(t, []string{"why is it red?", "@alice do you mean the budget one?", "@bob right"}, asked[1].Around)
	require.Equal(t, []string{"fix issue <issue>", "audit <repo>"}, asked[0].Requests)
	posts := w.posts()
	require.Equal(t, engine.KindAgent, posts[0].Post.Kind)
	require.Equal(t, []string{e.Message.ID}, posts[0].Answers)
	require.Empty(t, append(w.told(alice), w.told(bob)...))
}

// TestHowToGoOn has the hint under an answer, by how the conversation began and what the message may have
// meant.
func TestHowToGoOn(t *testing.T) {
	const near = "~ " + hintNear + "{c:fix issue <issue>}."
	for name, tt := range map[string]struct {
		root, text    string
		direct, alone bool
		want          string
	}{
		"a mention in the channel":             {root: bot + "why?", want: "~ " + hintCalled},
		"the same, for an agent that is alone": {root: bot + "why?", alone: true, want: "~ " + hintCalledAlone},
		"a direct message":                     {root: "why?", direct: true, want: "~ " + hintDirect},
		"partway":                              {root: "the build is red", text: bot + "why?", want: "~ " + hintPartway},
		"partway, alone":                       {root: "the build is red", text: bot + "why?", alone: true, want: "~ " + hintPartwayAlone},
		"almost a request":                     {root: bot + "fix issus 78", want: near + "\n~ " + hintGoOn},
		"almost a request, partway":            {root: "the build is red", text: bot + "fix issus 78", want: near + "\n~ " + hintGoOnPartway},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, tt.root)
			if tt.alone {
				w.AgentHearsOnly()
			}
			e.Direct = tt.direct
			w.after(0, func() {
				if tt.text == "" {
					w.deliver(e)
				} else {
					w.say(alice, tt.text)
				}
			})
			w.after(5*time.Second, func() { w.answers(1, "I started a run.") })
			w.lives()
			require.Equal(t, []string{"I started a run.\n" + tt.want}, w.shown())
		})
	}
}

// TestWhichMessagesTheAgentGets in the thread of a mention and in one of people among themselves.
func TestWhichMessagesTheAgentGets(t *testing.T) {
	for name, tt := range map[string]struct {
		root, text string
		who        chat.Person
		gets       bool
		note       string
	}{
		"a reply":                  {bot + "hi", "go on", bob, true, ""},
		"the bot and someone else": {bot + "hi", bot + "ask @alice", bob, true, ""},
		"someone else":             {bot + "hi", "right, @alice?", bob, false, ""},
		"a stranger":               {bot + "hi", "me too", carol, false, ""},
		"a stranger who mentions":  {bot + "hi", bot + "me too", carol, false, agentUnmapped},
		"only a file":              {bot + "hi", "", bob, false, agentNoText},
		"a thread of people":       {"lunch?", "yes", bob, false, ""},
		"people, and a mention":    {"lunch?", bot + "where?", bob, true, ""},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, tt.root)
			w.after(0, func() { w.deliver(e) })
			before := 0
			w.after(5*time.Second, func() { before = len(w.asked()); w.say(tt.who, tt.text) })
			w.after(5*time.Second, func() {
				require.Equal(t, tt.gets, len(w.asked()) > before)
				for n := range w.asked() {
					w.answers(n+1, "OK.")
				}
			})
			w.lives()
			var want []string
			if tt.note != "" {
				want = []string{tt.note}
			}
			require.Equal(t, want, w.told(tt.who))
		})
	}
}

// TestAChangedFirstMessage makes the thread the agent's, or takes it away. Neither the changed message nor
// what was said before the change is a request.
func TestAChangedFirstMessage(t *testing.T) {
	w, e := newTalk(t, "the build is red")
	var unheard chat.Event
	w.after(0, func() { w.deliver(e) })
	w.lives()
	require.Empty(t, w.asked())

	w, e = newTalk(t, "the build is red")
	w.after(0, func() { w.deliver(e); w.say(alice, bot+"why?") })
	w.after(20*time.Second, func() {
		// The read before the edit misses it.
		w.Lag(20 * time.Second)
		unheard = w.Say(w.place, bob, "it was fine yesterday")
	})
	w.after(10*time.Second, func() { w.deliver(w.Edit(e, bot+"the build is red")) })
	w.after(20*time.Second, func() { w.say(bob, "and now?") })
	w.after(20*time.Second, func() {
		require.Equal(t, []string{"why?", "and now?"}, w.asked())
		w.deliver(unheard)
		w.deliver(w.Edit(e, "the build is red"))
	})
	w.after(20*time.Second, func() { w.say(bob, "never mind") })
	w.after(20*time.Second, func() { w.say(bob, bot+"one more") })
	w.after(20*time.Second, func() {
		require.Equal(t, []string{"why?", "and now?", "one more"}, w.asked())
		w.answers(1, "A.")
		w.answers(2, "B.")
		w.answers(3, "C.")
	})
	w.lives()
	require.Equal(t, []string{"A.\n~ " + hintPartway, "B.", "C."}, w.shown())
}

// TestWhyTheAgentDidNotGetAMessage is for its writer alone.
func TestWhyTheAgentDidNotGetAMessage(t *testing.T) {
	for reason, want := range map[chat.Reason]string{
		chat.Unmapped:      agentUnmapped,
		chat.PersonRefused: maybeKept,
		chat.Forbidden:     "You don't have access to me here, so I didn't take your message. Ask an operator for access.",
		chat.Gone:          "I'm not set up for this conversation, or you don't have access to it. Ask an operator to check the bridge's settings for this channel.",
		chat.NoAgent:       "I'm not set up for this conversation, or you don't have access to it. Ask an operator to check the bridge's settings for this channel.",
		chat.TooLarge:      "Your message is over 4 KiB, so I didn't take it. Send it as shorter messages.",
		chat.Full:          "This conversation has too many messages waiting, so I didn't take yours. Send it again after my next reply.",
		chat.Invalid:       "I couldn't take your message. Tell an operator.",
	} {
		w, e := newTalk(t, bot+"hello")
		outcome := chat.Refused
		if reason == chat.Full {
			outcome = chat.Later
		}
		w.Always("MessageAgent", chattest.Fault{Result: chat.Result{Outcome: outcome, Reason: reason}})
		w.after(0, func() { w.deliver(e) })
		w.lives()
		require.Equal(t, []string{want}, w.told(alice), reason)
		require.Empty(t, w.posts())
		require.Equal(t, 1, w.Calls("MessageAgent"), reason)
	}
}

// TestTheAgentIsDown for an hour. Nobody has to write anything again, and the agent gets each message once and
// in order, though answers get lost.
func TestTheAgentIsDown(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{"it is down": chattest.Unreadable, "its answers get lost": {Lost: true}} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"one")
			w.Always("MessageAgent", fault)
			w.after(0, func() { w.deliver(e) })
			w.after(30*time.Second, func() { require.Empty(t, w.posts()); w.say(bob, "two") })
			w.after(time.Hour, func() {
				require.Equal(t, []string{"<@UALICE>" + late}, w.shown())
				w.Always("MessageAgent", chattest.Fault{})
			})
			w.after(5*time.Minute, func() {
				require.Equal(t, []string{"one", "two"}, w.asked())
				w.answers(1, "A.")
				w.answers(2, "B.")
			})
			w.lives()
			require.Equal(t, []string{"<@UALICE>" + late, "A.\n~ " + hintCalled, "B."}, w.shown())
			require.Empty(t, append(w.told(alice), w.told(bob)...))
		})
	}
}

// TestAMessageNobodyConfirmed for a day gets a note in place of more tries.
func TestAMessageNobodyConfirmed(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.Always("MessageAgent", chattest.Unreadable)
	w.after(0, func() { w.deliver(e) })
	w.lives()
	require.Equal(t, []string{"I don't know whether I got your message. If I don't reply, send it again later."}, w.told(alice))
}

// TestATurnWithoutAReply says why in words of the thread's own, which no agent reads later.
func TestATurnWithoutAReply(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*engine.Turn)
		want   string
	}{
		"it says nothing": {func(turn *engine.Turn) { turn.State = engine.TurnDone }, agentSilent},
		"it fails": {func(turn *engine.Turn) {
			turn.State, turn.Error, turn.ErrorType = engine.TurnFailed, "http://agent.internal", engine.ErrAgentFailed
		}, "Something went wrong before I could answer. Ask again, or tell an operator if it keeps happening."},
		"it fails in a way nobody knows": {func(turn *engine.Turn) { turn.State = engine.TurnFailed }, "I couldn't answer. Ask again, or tell an operator if it keeps happening."},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"one")
			w.after(0, func() { w.deliver(e) })
			w.then(func() { w.Turn(w.place, "", 1, tt.change); w.env.SignalWorkflow(engine.TurnChangedSignal, nil) })
			w.lives()
			require.Equal(t, []string{tt.want + "\n~ " + hintCalled}, w.shown())
			require.Empty(t, w.posts()[0].Post.Kind)
		})
	}
	for _, failure := range []string{engine.ErrTimedOut, engine.ErrHumanDeadline, engine.ErrSessionBusy, engine.ErrOutputTooLarge, engine.ErrNested, engine.ErrOpeningRefused} {
		require.NotEqual(t, turnFailure(""), turnFailure(failure))
	}
}

// TestTheAgentLostItsSession says so above the answer.
func TestTheAgentLostItsSession(t *testing.T) {
	for alone, note := range map[bool]string{false: noteReread, true: noteReset} {
		w, e := newTalk(t, bot+"one")
		if alone {
			w.AgentHearsOnly()
		}
		w.after(0, func() { w.deliver(e); w.say(alice, "two") })
		w.then(func() {
			w.answers(1, "A.")
			w.Turn(w.place, "", 2, func(turn *engine.Turn) { turn.NewSession = true })
			w.answers(2, "B.")
		})
		w.lives()
		require.Equal(t, "~ "+note+"\nB.", w.shown()[1])
	}
}

// TestALinkToAnotherChannel gets a note that only its writer sees.
func TestALinkToAnotherChannel(t *testing.T) {
	w, e := newTalk(t, bot+"see "+chattest.Elsewhere)
	w.after(0, func() { w.deliver(e) })
	w.then(func() { w.answers(1, "A.") })
	w.lives()
	require.Equal(t, []string{agentElsewhere}, w.told(alice))
}

// TestALongReply takes several messages. When an answer of the chat service gets lost, only what isn't there
// goes out again, and the next reply waits.
func TestALongReply(t *testing.T) {
	replied := map[string]string{"outcome": "replied"}
	before := metricstest.Value(t, "kw_chat_agent_replies_total", replied)
	defer func() {
		require.EqualValues(t, 2, metricstest.Value(t, "kw_chat_agent_replies_total", replied)-before, "one count for each turn that got a reply")
	}()
	w, e := newTalk(t, bot+"one")
	w.Split(1)
	w.after(0, func() { w.deliver(e); w.say(alice, "two") })
	w.then(func() {
		w.Fail("Post", chattest.Fault{}, chattest.Fault{Lost: true}, chattest.Limited(time.Second))
		w.Turn(w.place, "", 1, func(turn *engine.Turn) { turn.NewSession = true })
		w.answers(1, "A.")
		w.answers(2, "B.")
	})
	w.lives()
	require.Equal(t, []string{"~ " + noteReread, "A.", "~ " + hintCalled, "B."}, w.shown())
}

// TestALostSignalOfTheAgent delays an answer until the next slow read. While the agent works, the reads come
// less and less often.
func TestALostSignalOfTheAgent(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e) })
	w.after(3*time.Hour, func() {
		require.InDelta(t, 7, w.Calls("ReadTurns"), 1, "after 5, 15 and 35 minutes, and then each half an hour")
		w.Reply(w.place, "", 1, "A.")
	})
	w.after(slowestRead+time.Minute, func() { require.Len(t, w.posts(), 1) })
	w.lives()
}

// TestASignalBeforeTheAnswer to the message itself, from an agent that is fast.
func TestASignalBeforeTheAnswer(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.Fail("MessageAgent", chattest.Fault{Lost: true})
	w.after(0, func() { w.deliver(e) })
	w.after(900*time.Millisecond, func() {
		require.Equal(t, 1, w.Calls("MessageAgent"))
		w.answers(1, "A.")
	})
	w.after(2*time.Minute, func() { require.Len(t, w.posts(), 1) })
	w.lives()
}

// TestARunStartsInAConversation while the agent works on a reply. The reply still comes, without a hint that
// would deny the run or say that the agent still listens. Later messages go to the run.
func TestARunStartsInAConversation(t *testing.T) {
	w, e := newTalk(t, bot+"fix issus 78")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.say(alice, "fix issue 78") })
	w.after(5*time.Second, func() { require.Len(t, w.Started(), 1); w.say(bob, "use a channel") })
	w.after(5*time.Second, func() { w.say(bob, "status") })
	w.after(5*time.Second, func() {
		require.NotEmpty(t, w.told(bob), "the agent holds up nobody")
		w.answers(1, "Issue 78.")
	})
	w.then(w.endAsked)
	w.lives()
	require.Equal(t, []string{"fix issus 78"}, w.asked())
	require.Equal(t, []string{"use a channel"}, w.Sent(w.Started()[0]))
	require.Contains(t, w.shown(), "Issue 78.")
	require.Contains(t, w.shown(), joined)
}

// TestARequestInAConversation gets a card, and the agent doesn't get the message.
func TestARequestInAConversation(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.say(bob, "can you fix issue 78?") })
	w.after(5*time.Second, func() { require.Contains(t, w.shown()[0], "<@UBOB>, shall I start this?"); w.answers(1, "A.") })
	w.lives()
	require.Equal(t, []string{"one"}, w.asked())
}

// TestAThreadWhoseFirstMessageWent can have been a run's, unless the agent has answered in it.
func TestAThreadWhoseFirstMessageWent(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.answers(1, "A.") })
	w.lives()
	w.Delete(e.Place, e.Message.ID)
	w.starts(&testsuite.WorkflowTestSuite{}, w.env.Now().Add(time.Minute))
	w.after(0, func() { w.say(alice, bot+"two") })
	w.after(5*time.Second, func() { w.answers(2, "B.") })
	w.lives()
	require.Equal(t, []string{"one", "two"}, w.asked())
	require.Empty(t, w.told(alice))
}

// TestWhatWasSaidBeforeStaysOutOfTheHistory of the thread. The agent has it from the bridge.
func TestWhatWasSaidBeforeStaysOutOfTheHistory(t *testing.T) {
	w, _ := newTalk(t, "the build is red")
	w.Say(w.place, bob, "the password is hunter2")
	w.Say(w.place, carol, "me too")
	w.env.SetStartTime(w.env.Now().Add(time.Minute))
	var read []chat.Message
	w.env.SetOnActivityCompletedListener(func(info *activity.Info, result converter.EncodedValue, _ error) {
		if info.ActivityType.Name == "ReadThread" {
			var seen ThreadSeen
			require.NoError(t, result.Get(&seen))
			read = append(read, seen.New...)
		}
	})
	w.after(0, func() { w.say(alice, bot+"why?") })
	w.after(5*time.Second, func() { w.answers(1, "A.") })
	w.lives()
	require.Equal(t, []string{"the build is red", "the password is hunter2", "me too"}, w.Asked()[0].Around)
	require.Len(t, read, 3)
	require.False(t, slices.ContainsFunc(read, func(m chat.Message) bool { return strings.Contains(m.Text, "hunter2") }))
}

// TestAMentionThatNobodyDelivered before the first one that the thread hears of gets its answer, too.
func TestAMentionThatNobodyDelivered(t *testing.T) {
	w, _ := newTalk(t, "the build is red")
	w.Say(w.place, bob, bot+"since when?")
	w.env.SetStartTime(w.env.Now().Add(time.Minute))
	w.after(0, func() { w.say(alice, bot+"why?") })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{"since when?", "why?"}, w.asked())
		w.answers(1, "A.")
		w.answers(2, "B.")
	})
	w.lives()
	require.Empty(t, w.told(bob))
}

// TestALimitWithNoWait tries the post again after a pause, not at once.
func TestALimitWithNoWait(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e) })
	before, paused := 0, false
	w.then(func() {
		before = w.Calls("Post")
		w.Fail("Post", chattest.Limited(0))
		w.answers(1, "A.")
	})
	w.after(2*time.Second, func() {
		paused = true
		require.Equal(t, before+1, w.Calls("Post"), "no second try within 2 seconds")
	})
	w.lives()
	require.True(t, paused, "the thread was still waiting after 2 seconds")
	require.Equal(t, before+2, w.Calls("Post"))
	require.Len(t, w.shown(), 1)
}
