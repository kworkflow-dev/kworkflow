package thread

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

var carl = chat.Person{ID: "UCARL", User: "carl"}

var build = chat.Request{Namespace: "team-a", Workflow: "build", Version: "v1", Text: "build this", ThreadInput: "talk", Button: "Build this"}

// buttoned is a talk where the agent's first reply has a button for build, and the thread is between two executions.
func buttoned(t *testing.T, more ...chat.Request) (*world, chat.Event) {
	w, e := newTalk(t, bot+"we want a dark mode")
	w.Offer(append(append(offers, build), more...)...)
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.answers(1, "Sounds clear.") })
	w.again(w.lives(), time.Minute)
	return w, e
}

// newest is the newest reply of the agent.
func (w *world) newest() chattest.Message {
	var out chattest.Message
	for _, m := range w.posts() {
		if strings.HasPrefix(m.Key, replyKey) {
			out = m
		}
	}
	return out
}

// outcome is what a person gets of asking for a run: the runs, what the server was asked, and what they were told.
type outcome struct {
	Started int
	Calls   []string
	Told    []string
	Shown   bool
}

func outcomeOf(w *world, who chat.Person) outcome {
	var o outcome
	o.Started = len(w.Started())
	for _, c := range w.StartCalls() {
		o.Calls = append(o.Calls, fmt.Sprint(c.Person, c.Namespace, c.Workflow, c.Version, c.Input, c.ThreadInput))
	}
	o.Told = w.told(who)
	o.Shown = strings.Contains(strings.Join(w.shown(), "\n"), joined)
	return o
}

// TestAPressIsThePhrase has bob press the button and, in another thread, write its phrase, and expects the same
// answer in each case: the same runs, the same calls to the server and the same private notes.
func TestAPressIsThePhrase(t *testing.T) {
	other := build
	other.Workflow = "other"
	for name, tt := range map[string]struct {
		more    []chat.Request
		setup   func(w *world, e chat.Event)
		later   func(w *world)
		who     chat.Person
		started int
		told    string
	}{
		"right": {who: bob, started: 1},
		"refused": {who: bob, setup: func(w *world, _ chat.Event) {
			w.Fail("StartRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
		}, told: maybeKept},
		"ambiguous": {who: bob, more: []chat.Request{other}, told: "More than one workflow takes that"},
		"changed": {who: bob, setup: func(w *world, _ chat.Event) {
			w.Always("StartRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}, Why: "the workflow changed since then"})
		}, told: "I can't start that: the workflow changed since then."},
		"the asker's message is deleted":    {who: bob, started: 1, setup: func(w *world, e chat.Event) { w.Delete(w.place, e.Message.ID) }},
		"the server is down for two hours":  {who: bob, started: 1, setup: func(w *world, _ chat.Event) { w.Always("StartRun", chattest.Unreadable) }, later: mends},
		"the server loses its first answer": {who: bob, started: 1, setup: func(w *world, _ chat.Event) { w.Always("StartRun", chattest.Fault{Lost: true}) }, later: mends},
	} {
		t.Run(name, func(t *testing.T) {
			results := map[string]outcome{}
			for _, how := range []string{"typed", "pressed"} {
				w, e := buttoned(t, tt.more...)
				if tt.setup != nil {
					tt.setup(w, e)
				}
				w.after(0, func() {
					if how == "typed" {
						w.say(tt.who, "build this")
					} else {
						w.deliver(w.Click(w.newest(), tt.who, "Build this"))
					}
				})
				if tt.later != nil {
					tt.later(w)
				}
				w.after(3*time.Hour, func() {
					if len(w.Started()) > 0 {
						w.endAsked()
					}
				})
				w.lives()
				results[how] = outcomeOf(w, tt.who)
			}
			require.Equal(t, results["typed"], results["pressed"])
			require.Equal(t, tt.started, results["pressed"].Started)
			if tt.told == "" {
				require.Empty(t, results["pressed"].Told)
			} else {
				require.Len(t, results["pressed"].Told, 1)
				require.Contains(t, results["pressed"].Told[0], tt.told)
			}
		})
	}
}

// mends has the server work again after two hours, so that the thread has said that it keeps trying.
func mends(w *world) { w.after(2*time.Hour, func() { w.Always("StartRun", chattest.Fault{}) }) }

// TestAStrangerWhoPressesIsTold answers a person whom the bridge can't match, where their phrase would get no answer
// in a thread that nobody called me in.
func TestAStrangerWhoPressesIsTold(t *testing.T) {
	w, _ := buttoned(t)
	w.after(0, func() { w.deliver(w.Click(w.newest(), carol, "Build this")) })
	w.lives()
	require.Empty(t, w.StartCalls())
	require.Len(t, w.told(carol), 1)
}

// TestAPressStartsOneRunAndTakesTheButtonAway has a second press on the reply, and a press on a reply that a newer
// one replaced, start nothing, whoever presses.
func TestAPressStartsOneRunAndTakesTheButtonAway(t *testing.T) {
	w, _ := buttoned(t)
	first := w.newest()
	var pressed chat.Event
	w.after(0, func() { pressed = w.Click(first, bob, "Build this"); w.deliver(pressed) })
	w.then(func() { w.deliver(w.Click(first, carl, "Build this")) })
	w.then(func() { w.deliver(w.Click(first, bob, "Build this")) })
	w.then(w.endAsked)
	w.lives()
	require.Len(t, w.Started(), 1)
	calls := w.StartCalls()
	require.Len(t, calls, 1)
	require.Equal(t, first.ID, calls[0].Message, "the key is my reply")
	require.Equal(t, bob.ID, calls[0].Person)
	require.WithinDuration(t, pressed.Click.At, calls[0].Until, 0, "what the run reads ends at the press")
	require.Empty(t, w.newest().Post.Buttons)
	require.Equal(t, []string{askOver}, w.told(carl), "the joined post is newer than my reply")
}

// TestAPressInAThreadThatARunTookOver starts nothing when the run came another way and no post moved the button.
func TestAPressInAThreadThatARunTookOver(t *testing.T) {
	w, _ := buttoned(t)
	reply := w.newest()
	w.begins()
	w.then(func() { w.deliver(w.Click(reply, bob, "Build this")) })
	w.then(w.close)
	w.lives()
	require.Empty(t, w.StartCalls())
	require.Equal(t, []string{askTaken}, w.told(bob))
}

// TestAReplyAfterARunStartedHasNoButton has somebody write the phrase while the agent still answers.
func TestAReplyAfterARunStartedHasNoButton(t *testing.T) {
	w, e := newTalk(t, bot+"we want a dark mode")
	w.Offer(append(offers, build)...)
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.say(bob, "build this") })
	w.after(5*time.Second, func() { require.Len(t, w.Started(), 1); w.answers(1, "Sounds clear.") })
	w.after(5*time.Second, func() {
		require.Contains(t, w.shown(), "Sounds clear.")
		require.Empty(t, w.newest().Post.Buttons)
	})
	w.then(w.endAsked)
	w.lives()
}

// TestTheRunStartedByAPressTakesTheButtonAway does it also when the thread shows no post that moves the button.
func TestTheRunStartedByAPressTakesTheButtonAway(t *testing.T) {
	w, _ := buttoned(t)
	w.after(0, func() { w.deliver(w.Click(w.newest(), bob, "Build this")) })
	w.then(w.endAsked)
	w.lives()
	require.Empty(t, w.newest().Post.Buttons)
}

// TestAnOldReplyHasNoButton answers a press on a reply that a newer one replaced in private, and starts nothing.
func TestAnOldReplyHasNoButton(t *testing.T) {
	w, _ := buttoned(t)
	first := w.newest()
	w.after(0, func() { w.say(alice, bot+"and it should follow the system setting") })
	w.after(5*time.Second, func() { w.answers(2, "Noted.") })
	w.again(w.lives(), time.Minute)
	w.after(0, func() {
		require.Empty(t, w.post(first.Key).Post.Buttons)
		require.Len(t, w.newest().Post.Buttons, 1)
		w.deliver(w.Click(first, bob, "Build this"))
	})
	w.lives()
	require.Empty(t, w.StartCalls())
	require.Equal(t, []string{askOver}, w.told(bob))
}

// TestAPressIsOldOnlyWhenTheThreadKnowsANewerMessage marks a press when it arrives. A thread that lost the answer to a
// post, or its state, doesn't know the message, and the press counts.
func TestAPressIsOldOnlyWhenTheThreadKnowsANewerMessage(t *testing.T) {
	press := func(id string) Queued {
		return Queued{Kind: chat.Clicked, Message: chat.Message{ID: id}, Click: &chat.Click{Action: chat.Begin, Person: bob, At: time.Unix(10, 0), Value: "build this"}}
	}
	for name, tt := range map[string]struct {
		going *Going
		id    string
		old   bool
	}{"no message of mine": {id: "m5"}, "a newer message": {going: &Going{Message: "m6"}, id: "m5", old: true}, "the newest": {going: &Going{Message: "m5"}, id: "m5"}, "an older newest": {going: &Going{Message: "m4"}, id: "m5"}} {
		t.Run(name, func(t *testing.T) {
			th := &thread{Going: tt.going}
			require.True(t, th.hear(press(tt.id)))
			require.Equal(t, tt.old, th.Queue[0].Old)
		})
	}
}

// TestAPressOnAReplyTheThreadNeverSawStartsTheRun has the chat show a reply whose post the thread lost the answer to,
// and a thread that forgot its state, and expects the run in both.
func TestAPressOnAReplyTheThreadNeverSawStartsTheRun(t *testing.T) {
	w, e := newTalk(t, bot+"we want a dark mode")
	w.Offer(append(offers, build)...)
	w.Fail("Post", chattest.Fault{Lost: true})
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.answers(1, "Sounds clear.") })
	w.after(10*time.Second, func() { w.deliver(w.Click(w.newest(), bob, "Build this")) })
	w.then(w.endAsked)
	w.lives()
	require.Len(t, w.Started(), 1)
	require.Empty(t, w.told(bob))

	w, _ = buttoned(t)
	w.again(State{}, 30*24*time.Hour)
	w.after(0, func() { w.deliver(w.Click(w.newest(), bob, "Build this")) })
	w.then(w.endAsked)
	w.lives()
	require.Len(t, w.Started(), 1)
}

// TestAPressThatIsNoLongerOfferedIsNotTalk tells the presser privately, and leaves the button, and the agent, alone,
// when the phrase is gone or its presser may not start it, also on a second press.
func TestAPressThatIsNoLongerOfferedIsNotTalk(t *testing.T) {
	for _, second := range []chat.Person{bob, carl} {
		t.Run(second.User, func(t *testing.T) {
			w, _ := buttoned(t)
			reply := w.newest()
			w.Offer(offers...)
			w.after(0, func() { w.deliver(w.Click(reply, bob, "Build this")) })
			w.then(func() { w.deliver(w.Click(reply, second, "Build this")) })
			w.lives()
			require.Len(t, w.Asked(), 1, "no press is a message to the agent")
			require.Equal(t, []string{pressGone}, w.told(bob))
			require.Len(t, w.newest().Post.Buttons, 1)
			require.Contains(t, strings.Join(w.shown(), "\n"), "Sounds clear.")
		})
	}
}

// TestAForgedPhraseIsOnlyAPhrase asks for what bob could write, and for nothing else.
func TestAForgedPhraseIsOnlyAPhrase(t *testing.T) {
	w, _ := buttoned(t)
	w.after(0, func() {
		reply := w.newest()
		reply.Post.Buttons = []chat.Button{{Action: chat.Begin, Label: "Forged", Value: "fix issue seven"}}
		w.deliver(w.Click(reply, bob, "Forged"))
	})
	w.lives()
	require.Empty(t, w.StartCalls())
	require.Equal(t, []string{pressGone}, w.told(bob))
}

// TestAnAnswerThatWaitsForTheRunOfAPress has the opener tell the thread of the run while the answer to the start is lost.
func TestAnAnswerThatWaitsForTheRunOfAPress(t *testing.T) {
	w, _ := buttoned(t)
	w.Always("StartRun", chattest.Fault{Lost: true})
	w.after(0, func() { w.deliver(w.Click(w.newest(), bob, "Build this")) })
	w.after(2*time.Hour, func() { w.opened(Shows{Run: w.Started()[0]}) })
	w.after(30*time.Minute, w.endAsked)
	out := w.lives()
	require.Empty(t, w.told(bob))
	require.Nil(t, out.Starting)
}

// TestTheButtonsAreAtMostThree keeps the first three and leaves the phrases as they are.
func TestTheButtonsAreAtMostThree(t *testing.T) {
	var more []chat.Request
	for _, name := range []string{"b", "c", "d"} {
		more = append(more, chat.Request{Namespace: "team-a", Workflow: name, Text: "do " + name, Button: "Do " + name})
	}
	w, _ := buttoned(t, more...)
	var values []string
	for _, b := range w.newest().Post.Buttons {
		values = append(values, b.Label+"="+b.Value)
	}
	require.Equal(t, []string{"Build this=build this", "Do b=do b", "Do c=do c"}, values)
}

// TestOnlyAReplyGetsAButton gives none to a reply that says the agent failed or said nothing, nor to one of an agent
// whose requests have no button.
func TestOnlyAReplyGetsAButton(t *testing.T) {
	w, e := newTalk(t, bot+"hello")
	w.Offer(append(offers, build)...)
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.answers(1, " ") })
	w.lives()
	require.Empty(t, w.newest().Post.Buttons)

	w, e = newTalk(t, bot+"hello")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { w.answers(1, "Hi.") })
	w.lives()
	require.Empty(t, w.newest().Post.Buttons)
}

// TestAThreadWithManyWaitingRepliesStaysSmall keeps the buttons of 200 waiting messages under Temporal's limit.
func TestAThreadWithManyWaitingRepliesStaysSmall(t *testing.T) {
	var s State
	for i := range 200 {
		a := Ask{ID: fmt.Sprint(i)}
		for range maxButtons {
			a.Buttons = append(a.Buttons, chat.Button{Action: chat.Begin, Label: strings.Repeat("l", 75), Value: strings.Repeat("v", 200)})
		}
		s.Asked = append(s.Asked, a)
	}
	th := &thread{State: s}
	th.fill()
	th.trim()
	require.LessOrEqual(t, sizeOf(th.State), 2<<20)
}

// TestAConcurrencyKeyAnswersAPress gives a press for work that is under way the same private answer as the phrase.
func TestAConcurrencyKeyAnswersAPress(t *testing.T) {
	w, _ := buttoned(t)
	w.OneAtATime()
	w.after(0, func() {
		w.StartRun(t.Context(), chat.StartCall{Place: w.place, Person: alice.ID, Message: "other", Namespace: "team-a", Workflow: "build"})
	})
	w.after(0, func() { w.deliver(w.Click(w.newest(), bob, "Build this")) })
	w.then(w.close)
	w.lives()
	require.Len(t, w.told(bob), 1)
	require.Contains(t, w.told(bob)[0], "already under way")
	require.Empty(t, w.newest().Post.Buttons)
}

// TestAPressOnANewerMessageDoesNotRewriteItWithAnOlderReply has a press come on a reply that the thread doesn't know,
// while it knows an older one. The start changes the older reply and the run's own message, and doesn't write the older
// reply over the unknown one.
func TestAPressOnANewerMessageDoesNotRewriteItWithAnOlderReply(t *testing.T) {
	w, _ := buttoned(t)
	changes := 0
	w.after(0, func() {
		ev := w.Click(w.newest(), bob, "Build this")
		ev.Message.ID = "m9999"
		changes = w.Calls("Change")
		w.deliver(ev)
	})
	w.then(w.endAsked)
	w.lives()
	require.Len(t, w.Started(), 1)
	require.LessOrEqual(t, w.Calls("Change")-changes, 2, "the press adds a change of the unknown message")
}
