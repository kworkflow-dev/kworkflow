package thread

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const interruptNow = "\n[Interrupt now]"

// takesMessages is a run whose agent gets a message when its turn ends.
func takesMessages() inbox.RunDetail {
	run := atWork()
	run.Current().TakesMessages = true
	return run
}

// cutIn presses the button that who got last.
func (w *world) cutIn(who chat.Person) {
	w.t.Helper()
	var on *chattest.Message
	for _, m := range w.Posts() {
		if m.To == who.ID && len(m.Post.Buttons) > 0 {
			on = &m
		}
	}
	require.NotNil(w.t, on, "%s got no button", who.User)
	w.click(*on, who, "Interrupt now")
}

// TestAPersonInterruptsTheAgent has two people write, and one who doesn't wait.
func TestAPersonInterruptsTheAgent(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.say(alice, "use a channel"); w.say(bob, "and a test") })
	w.then(func() {
		require.Equal(t, []string{canInterrupt + interruptNow}, w.told(alice))
		require.Equal(t, []string{canInterrupt + interruptNow}, w.told(bob))
		w.cutIn(alice)
	})
	w.then(func() {
		require.Equal(t, []string{canInterrupt + interruptNow, interrupting}, w.told(alice))
		require.Empty(t, w.Run(stubRun).Waiting)
		w.cutIn(bob)
	})
	w.then(func() {
		require.Equal(t, []string{canInterrupt + interruptNow, "The agent has your message."}, w.told(bob))
		w.close()
	})
	w.lives()
	require.Equal(t, 2, w.Calls("InterruptRun"))
}

// TestOnlyAMessageForTheTurnsEndGetsTheButton leaves out those that reach an agent another way.
func TestOnlyAMessageForTheTurnsEndGetsTheButton(t *testing.T) {
	for name, run := range map[string]inbox.RunDetail{"the next agent": atWork(), "an approval": discussed()} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, run)
			w.begins()
			w.then(func() { w.say(alice, "use a channel") })
			w.then(w.close)
			w.lives()
			require.Empty(t, w.told(alice))
		})
	}
}

// TestAMessageAfterTheAgentFinished gets no button, although the thread's last read has the agent at work.
func TestAMessageAfterTheAgentFinished(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() {
		w.SetRun(atWork())
		w.say(alice, "use a channel")
	})
	w.then(w.close)
	w.lives()
	require.Empty(t, w.told(alice))
}

// TestAPressThatInterruptsNothing says why, and where the message goes instead.
func TestAPressThatInterruptsNothing(t *testing.T) {
	refused := func(why chat.Reason) chattest.Fault {
		return chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: why}}
	}
	for name, tt := range map[string]struct {
		fault chattest.Fault
		run   func(*inbox.RunDetail)
		want  string
	}{
		"the agent finished":    {run: func(d *inbox.RunDetail) { d.Waiting = nil }, want: "The agent has your message."},
		"no agent takes it now": {run: func(d *inbox.RunDetail) { d.Current().TakesMessages = false }, want: notInterrupted + " " + passedOn},
		"the run stops":         {run: func(d *inbox.RunDetail) { d.Stopping = true }, want: notInterrupted + " I start no more agents, so none will read your message."},
		"not allowed":           {fault: refused(chat.Forbidden), want: mayNotCutIn},
		"no account":            {fault: refused(chat.Unmapped), want: unmapped},
		"the inbox is down":     {fault: chattest.Unreadable, want: cantInterrupt},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, takesMessages())
			w.begins()
			w.then(func() { w.say(alice, "use a channel") })
			w.then(func() {
				if tt.run != nil {
					// Nobody signals the thread, so it learns of this from the refusal.
					run := w.Run(stubRun)
					tt.run(&run)
					w.SetRun(run)
				}
				w.Always("InterruptRun", tt.fault)
				w.cutIn(alice)
			})
			w.after(2*time.Minute, func() { require.Equal(t, tt.want, w.told(alice)[1]) })
			w.then(w.close)
			w.lives()
		})
	}
}

// TestAnInterruptDoesNotWait works behind a message that is stuck, and comes again after a lost answer.
func TestAnInterruptDoesNotWait(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.say(alice, "use a channel") })
	w.then(func() {
		w.Always("MessageRun", chattest.Unreadable)
		w.say(bob, "and a test")
	})
	w.then(func() {
		w.Fail("InterruptRun", chattest.Fault{Lost: true})
		w.cutIn(alice)
	})
	w.then(func() {
		require.Equal(t, "The agent has your message.", w.told(alice)[1])
		w.Always("MessageRun", chattest.Fault{})
	})
	w.after(3*time.Minute, w.close)
	w.lives()
}
