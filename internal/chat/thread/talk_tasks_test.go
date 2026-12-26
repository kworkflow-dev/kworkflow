package thread

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// asks has the agent ask the sender of its turn n for a yes or no, and signal it.
func (w *world) asks(n int) string {
	id := w.AskPerson(w.place, n, inbox.TaskItem{Kind: engine.KindToolApproval, Title: "Delete the branch?", Tools: []kagent.Tool{{Name: "git", Args: map[string]any{"branch": "old"}}}})
	w.env.SignalWorkflow(TurnChangedSignal, nil)
	return id
}

// deleting is how the thread shows what asks asks alice.
const deleting = "{b:Delete the branch?}\nTool {c:git} with {c:{\"branch\":\"old\"}}"

const forAlice = "\n~ Only <@UALICE> can answer this.\n[Approve]\n[Reject]"

// TestTheAgentAsksAPerson has the thread say who can answer, and then who did, once however often a read
// lists the task. The reply comes after it.
func TestTheAgentAsksAPerson(t *testing.T) {
	w, e := newTalk(t, bot+"clean up")
	var id string
	w.after(0, func() { w.deliver(e); w.say(bob, "and then?") })
	w.after(5*time.Second, func() { id = w.asks(1) })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{deleting + forAlice}, w.shown())
		w.env.SignalWorkflow(TurnChangedSignal, nil)
	})
	w.then(func() { require.Len(t, w.posts(), 1); w.click(w.post(taskKey+id), alice, "Reject") })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{deleting + "\n~ <@UALICE> rejected."}, w.shown())
		w.answers(1, "I left it.")
		w.answers(2, "Nothing.")
	})
	w.lives()
	require.Equal(t, []string{deleting + "\n~ <@UALICE> rejected.", "I left it.\n~ " + hintCalled, "Nothing."}, w.shown())
}

// TestATaskAnsweredElsewhere loses its buttons, whether the agent goes on or has ended its turn.
func TestATaskAnsweredElsewhere(t *testing.T) {
	for name, ends := range map[string]bool{"the agent works on": false, "the turn is over": true} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"clean up")
			var id string
			w.after(0, func() { w.deliver(e) })
			w.after(5*time.Second, func() { id = w.asks(1) })
			w.then(func() {
				if ends {
					w.answers(1, "Done.")
				} else {
					w.Answered(w.place, id)
					w.env.SignalWorkflow(TurnChangedSignal, nil)
				}
			})
			w.then(func() {
				require.Equal(t, deleting+"\n~ "+noLongerOpen, w.shown()[0])
				if !ends {
					w.answers(1, "Done.")
				}
			})
			w.lives()
			require.Len(t, w.shown(), 2)
		})
	}
}

// TestATaskThatAReadLeavesOut can still be open, when the inbox lists only a part or another person read.
func TestATaskThatAReadLeavesOut(t *testing.T) {
	for name, hides := range map[string]func(*world){
		"a part":         func(w *world) { w.HideTasks() },
		"another person": func(w *world) { w.MayNotRead(alice.ID) },
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"clean up")
			w.after(0, func() { w.deliver(e); w.say(bob, "and then?") })
			w.after(5*time.Second, func() { w.asks(1) })
			w.then(func() { hides(w); w.env.SignalWorkflow(TurnChangedSignal, nil) })
			w.then(func() {
				require.Equal(t, []string{deleting + forAlice}, w.shown())
				w.answers(1, "Done.")
				w.answers(2, "Nothing.")
			})
			w.lives()
			require.Equal(t, deleting+"\n~ "+noLongerOpen, w.shown()[0])
		})
	}
}

// TestAClickAfterTheTurnEnded still names who decided.
func TestAClickAfterTheTurnEnded(t *testing.T) {
	w, e := newTalk(t, bot+"clean up")
	var id string
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { id = w.asks(1) })
	w.then(func() {
		click := w.Click(w.post(taskKey+id), alice, "Approve")
		w.answers(1, "Done.")
		w.env.RegisterDelayedCallback(func() { w.deliver(click) }, 5*time.Second)
	})
	w.lives()
	require.Contains(t, w.shown(), deleting+"\n~ <@UALICE> approved.")
}

// TestATaskOfAnotherTurn that is over can still be on the inbox's list. Nobody has to answer it.
func TestATaskOfAnotherTurn(t *testing.T) {
	w, e := newTalk(t, bot+"clean up")
	w.after(0, func() { w.deliver(e); w.say(alice, "and then?") })
	w.after(5*time.Second, func() { w.AskPerson(w.place, 1, approval("", "Go on?")); w.answers(1, "A.") })
	w.then(func() { w.answers(2, "B.") })
	w.lives()
	require.Equal(t, []string{"A.\n~ " + hintCalled, "B."}, w.shown())
}

// TestAClickWhileAMessageWaits for an agent that is down shows at once.
func TestAClickWhileAMessageWaits(t *testing.T) {
	w, e := newTalk(t, bot+"clean up")
	var id string
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { id = w.asks(1) })
	w.after(5*time.Second, func() { w.Always("MessageAgent", chattest.Unreadable); w.say(bob, "and then?") })
	w.after(5*time.Second, func() { w.click(w.post(taskKey+id), alice, "Approve") })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{deleting + "\n~ <@UALICE> approved."}, w.shown())
		w.Always("MessageAgent", chattest.Fault{})
	})
	w.then(func() { w.answers(1, "A."); w.answers(2, "B.") })
	w.lives()
}

// TestATaskThatTheInboxListsLate after the agent's signal shows within seconds.
func TestATaskThatTheInboxListsLate(t *testing.T) {
	w, e := newTalk(t, bot+"clean up")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() {
		w.env.SignalWorkflow(TurnChangedSignal, nil)
		w.env.RegisterDelayedCallback(func() { w.AskPerson(w.place, 1, approval("", "Go on?")) }, 3*time.Second)
	})
	w.after(20*time.Second, func() { require.Len(t, w.posts(), 1); w.answers(1, "Done.") })
	w.lives()
}

// TestATaskWhileARunHasTheThread stays when the run's tasks end. The run started in the conversation.
func TestATaskWhileARunHasTheThread(t *testing.T) {
	w, e := newTalk(t, bot+"clean up")
	var id string
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, func() { id = w.asks(1) })
	w.after(5*time.Second, func() { w.say(bob, "fix issue 78") })
	w.then(func() {
		run := w.Run(w.Started()[0])
		run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
		w.show(run)
	})
	w.then(func() {
		run := w.Run(w.Started()[0])
		run.Tasks = nil
		w.show(run)
	})
	w.then(func() {
		require.Equal(t, deleting+forAlice, drawn(w.post(taskKey+id).Post))
		w.click(w.post(taskKey+id), alice, "Approve")
	})
	w.then(func() {
		require.Equal(t, deleting+"\n~ <@UALICE> approved.", drawn(w.post(taskKey+id).Post))
		w.answers(1, "Done.")
	})
	w.then(w.endAsked)
	w.lives()
	require.Contains(t, w.shown(), "Done.")
}
