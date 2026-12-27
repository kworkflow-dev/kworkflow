package thread

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// forgets has the thread continue as new with none of its texts, as one that grew too large does.
func (w *world) forgets() {
	w.t.Helper()
	w.after(time.Second, func() { w.env.SetCurrentHistoryLength(continueAfter) })
	th := &thread{State: *w.continues()}
	th.shorten(0)
	w.again(th.State, time.Second)
}

// TestAHeldMessageThatTheThreadForgot has its writer send it by the button of the agent's answer. An edit brings its
// text back.
func TestAHeldMessageThatTheThreadForgot(t *testing.T) {
	w, asked := held(t, discussed())
	w.forgets()
	press := func() { w.click(w.posts()[0], alice, passOn) }
	w.after(time.Second, press)
	w.then(func() {
		require.Equal(t, []string{messageForgotten}, w.told(alice))
		require.Empty(t, w.Sent(stubRun))
		w.deliver(w.Edit(*asked, "is it safe? Add a test."))
	})
	w.then(press)
	w.then(func() { require.Equal(t, []string{"is it safe? Add a test."}, w.Sent(stubRun)) })
	w.then(w.close)
	w.lives()
	require.Contains(t, w.shown()[0], "I can't see the plan itself.", "the agent's answer stays")
}

// TestAnAnswerThatTheThreadForgot goes when its question does, and its button does nothing after the decision.
func TestAnAnswerThatTheThreadForgot(t *testing.T) {
	w, asked := held(t, discussed())
	w.forgets()
	w.after(time.Second, func() { w.show(atWork()) })
	w.then(func() { w.click(w.posts()[0], alice, passOn) })
	w.then(func() {
		require.Equal(t, []string{decisionIsOver}, w.told(alice))
		require.Contains(t, w.shown()[0], "I can't see the plan itself.")
		w.deliver(w.Delete(w.place, asked.Message.ID))
	})
	w.then(w.close)
	w.lives()
	require.Empty(t, w.Sent(stubRun))
	require.Contains(t, w.shown()[0], replyRemoved)
	require.NotContains(t, w.shown()[0], "the plan itself")
}

// TestAQuoteThatTheThreadForgot has two people wait for the agent, so that each answer says whom it is for.
func TestAQuoteThatTheThreadForgot(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() { w.say(alice, "why?\nand how?"); w.say(bob, "since when?") })
	w.forgets()
	w.after(time.Second, func() { w.reply(1, "Because."); w.reply(2, "Since May.") })
	w.then(w.close)
	w.lives()
	shown := strings.Join(w.shown(), "\n")
	for _, want := range []string{`<@UBOB>: "since when?"`, "Because.", "Since May."} {
		require.Contains(t, shown, want)
	}
}

// TestACardThatTheThreadForgot has its asker press Start.
func TestACardThatTheThreadForgot(t *testing.T) {
	w, e := newAsk(t, bot+"can you fix issue 78?")
	w.after(0, func() { w.deliver(e) })
	next := w.lives()
	require.Len(t, next.Cards, 1)
	th := &thread{State: next}
	th.shorten(0)
	w.again(th.State, time.Second)
	w.after(0, func() { w.click(w.posts()[0], alice, "Start") })
	w.lives()
	require.Empty(t, w.Started())
	require.Equal(t, []string{askOver}, w.told(alice))
}

// TestWhatALargeThreadStillChanges keeps the change that says how a decision ended, whose report is a quote as well.
func TestWhatALargeThreadStillChanges(t *testing.T) {
	report := chat.Part{Markdown: "I'll use a channel.", Quote: true}
	decided := Sending{Message: "m2", Post: chat.Post{Kind: engine.KindDecision, Parts: []chat.Part{{Line: words("Shall I go ahead?")}, report}, Note: words("alice approved.")}}
	th := &thread{Changes: []Sending{{Message: "m1", Post: chat.Post{Kind: engine.KindAgent, Parts: []chat.Part{{Line: words(passedOn)}, report}}}, decided}}
	th.shorten(0)
	require.Len(t, th.Changes, 1)
	require.Equal(t, words("alice approved."), th.Changes[0].Post.Note)
}

// TestAnUnplacedMessageThatTheThreadForgot came before the thread knew its run and while nobody could read it.
func TestAnUnplacedMessageThatTheThreadForgot(t *testing.T) {
	w := newWorld(t, fixing())
	w.after(0, func() { w.Always("ReadThread", chattest.Unreadable); w.say(alice, "use a channel") })
	next := w.lives()
	require.Len(t, next.Unplaced, 1)
	th := &thread{State: next}
	th.shorten(0)
	require.Empty(t, th.Unplaced)
	w.again(th.State, time.Second)
	w.begins()
	w.then(func() { w.Always("ReadThread", chattest.Fault{}) })
	w.after(slowestRead, w.close)
	w.lives()
	require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
}

// TestAnswersInAPostingOutage are as long as an agent's can be in Temporal.
func TestAnswersInAPostingOutage(t *testing.T) {
	const asked = maxOwed - 1
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		for i := range asked {
			w.say(alice, fmt.Sprint("question ", i))
		}
	})
	w.then(func() {
		require.Len(t, w.Sent(stubRun), asked)
		w.Always("Post", chattest.Unreadable)
		for i := range asked {
			w.Reply(w.place, stubRun, i+1, strings.Repeat("<", maxAnswer))
		}
	})
	for range 40 {
		w.after(time.Second, func() { w.env.SignalWorkflow(engine.TurnChangedSignal, nil) })
	}
	w.then(func() { w.env.SetCurrentHistoryLength(continueAfter) })
	next := w.continues()
	require.Less(t, sizeOf(Input{Carried: next}), temporalTakes)
	w.again(*next, time.Second)
	w.after(time.Second, func() { w.Always("Post", chattest.Fault{}) })
	w.after(2*time.Hour, w.close)
	w.lives()
	answered := map[string]int{}
	for _, m := range w.posts() {
		for _, id := range m.Answers {
			answered[id]++
		}
	}
	require.Len(t, answered, asked)
	for id, n := range answered {
		require.Equal(t, 1, n, id)
	}
}
