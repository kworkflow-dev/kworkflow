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
)

const (
	interruptNow = "\n[Interrupt now]"
	turnsEnd     = "I'll read your message when I finish what I'm doing, if there's time."
)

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
		require.Equal(t, []string{canInterrupt + interruptNow, alreadyHas}, w.told(bob))
		w.close()
	})
	w.lives()
	require.Equal(t, 2, w.Calls("InterruptRun"))
}

// TestAnInterruptedAgentHasTheMessage has the writer press while the agent that answers people is at work. What
// that one says later is about the time before, so it doesn't show. Otherwise an answer stays.
func TestAnInterruptedAgentHasTheMessage(t *testing.T) {
	const has = "Got your message."
	taken := func(w *world) {
		run := w.Run(stubRun)
		run.Waiting = nil
		w.show(run)
	}
	for name, tt := range map[string]struct {
		during func(*world)
		want   string
	}{
		"the writer interrupts":                   {func(w *world) { w.cutIn(alice) }, has},
		"the agent finishes before the interrupt": {func(w *world) { taken(w); w.cutIn(alice) }, has + "\n> CI is green."},
		"the agent finishes":                      {taken, has + "\n> CI is green."},
		"the interrupt is refused":                {func(w *world) { w.Always("InterruptRun", chattest.Refused); w.cutIn(alice) }, turnsEnd + "\n> CI is green."},
	} {
		t.Run(name, func(t *testing.T) {
			run := takesMessages()
			run.Agent = "lead"
			w := newWorld(t, run)
			w.begins()
			w.then(func() { w.say(alice, "is CI green?") })
			w.after(10*time.Second, func() { require.Empty(t, w.shown()); tt.during(w) })
			w.after(10*time.Second, func() { w.reply(1, "CI is green.") })
			w.after(10*time.Second, func() { require.Equal(t, []string{tt.want}, w.shown()) })
			w.then(func() { w.say(alice, "and lint?") })
			w.after(10*time.Second, func() { w.reply(2, "Lint too.") })
			w.after(10*time.Second, func() { require.Equal(t, turnsEnd+"\n> Lint too.", w.shown()[1]) })
			w.then(w.close)
			w.lives()
		})
	}
}

// TestAnAgentThatDoesNotStop goes on after the run took the press. The answer waits for a minute, and then the
// thread says what is so.
func TestAnAgentThatDoesNotStop(t *testing.T) {
	for name, tt := range map[string]struct {
		then func(*inbox.RunDetail)
		want string
		told []string
	}{
		"it works on":           {func(*inbox.RunDetail) {}, turnsEnd + "\n> CI is green.", []string{interrupting, stillWorks}},
		"it stops in time":      {func(d *inbox.RunDetail) { d.Waiting = nil }, "Got your message.", []string{interrupting}},
		"its step ends instead": {func(d *inbox.RunDetail) { d.Current().TakesMessages = false }, passedOn + "\n> CI is green.", []string{interrupting}},
	} {
		t.Run(name, func(t *testing.T) {
			run := takesMessages()
			run.Agent = "lead"
			w := newWorld(t, run)
			w.begins()
			w.then(func() { w.say(alice, "is CI green?") })
			w.after(10*time.Second, func() {
				w.Always("InterruptRun", chattest.Fault{Result: chat.Result{Outcome: chat.Done}})
				w.cutIn(alice)
			})
			w.after(10*time.Second, func() { w.reply(1, "CI is green.") })
			w.after(10*time.Second, func() {
				require.Empty(t, w.shown())
				run := w.Run(stubRun)
				tt.then(&run)
				w.show(run)
			})
			w.then(func() {
				require.Equal(t, []string{tt.want}, w.shown())
				require.Equal(t, tt.told, w.told(alice)[1:])
			})
			w.then(w.close)
			w.lives()
		})
	}
}

// TestTwoPressesAreOne has the writer press again while the agent goes on, and once more after hearing so.
func TestTwoPressesAreOne(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.say(alice, "use a channel") })
	w.then(func() {
		w.Always("InterruptRun", chattest.Fault{Result: chat.Result{Outcome: chat.Done}})
		w.cutIn(alice)
	})
	w.after(40*time.Second, func() { w.cutIn(alice) })
	w.after(30*time.Second, func() {
		require.Equal(t, []string{interrupting, interrupting, stillWorks}, w.told(alice)[1:])
	})
	w.after(time.Minute, func() {
		require.Len(t, w.told(alice), 4)
		w.cutIn(alice)
	})
	w.after(2*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{interrupting, stillWorks}, w.told(alice)[4:])
}

// TestAPressWhenNobodyCanReadTheRun says nothing of whether the agent stopped, because the thread can't tell.
func TestAPressWhenNobodyCanReadTheRun(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.say(alice, "use a channel") })
	w.then(func() {
		w.Always("InterruptRun", chattest.Fault{Result: chat.Result{Outcome: chat.Done}})
		w.Always("ReadRun", chattest.Unreadable)
		w.cutIn(alice)
	})
	w.after(5*time.Minute, func() {
		require.Equal(t, []string{interrupting}, w.told(alice)[1:])
		w.Always("ReadRun", chattest.Fault{})
		w.close()
	})
	w.lives()
}

// TestAnEndAfterAPress counts only a message that got no answer and that no agent has.
func TestAnEndAfterAPress(t *testing.T) {
	const missed = "I didn't get to answer"
	stops := func(d *inbox.RunDetail) { d.Stopping = true }
	ends := func(d *inbox.RunDetail) { d.Status, d.Close = statusCompleted, clock(9, 0) }
	taken := func(end func(*inbox.RunDetail)) func(*inbox.RunDetail) {
		return func(d *inbox.RunDetail) { d.Waiting = nil; end(d) }
	}
	for name, tt := range map[string]struct {
		reply  string
		then   func(*inbox.RunDetail)
		counts bool
	}{
		"the agent has it, and the run stops":    {"", taken(stops), false},
		"the agent has it, and the run ends":     {"", taken(ends), false},
		"it asked nothing, and the run stops":    {engine.NothingToSay, stops, false},
		"it asked nothing, and the run ends":     {engine.NothingToSay, ends, false},
		"nobody answered, and the run stops":     {"", stops, true},
		"nobody answered, and the run ends":      {"", ends, true},
		"nobody saw the answer, and it stops":    {"CI is green.", stops, true},
		"nobody saw the answer, and the run end": {"CI is green.", ends, true},
	} {
		t.Run(name, func(t *testing.T) {
			run := takesMessages()
			run.Agent = "lead"
			w := newWorld(t, run)
			w.begins()
			w.then(func() { w.say(alice, "is CI green?") })
			w.after(10*time.Second, func() {
				w.Always("InterruptRun", chattest.Fault{Result: chat.Result{Outcome: chat.Done}})
				w.cutIn(alice)
			})
			w.after(10*time.Second, func() {
				if tt.reply != "" {
					w.reply(1, tt.reply)
				}
			})
			w.after(10*time.Second, func() {
				run := w.Run(stubRun)
				tt.then(&run)
				w.show(run)
			})
			w.after(10*time.Second, func() {
				require.Equal(t, tt.counts, strings.Contains(strings.Join(w.shown(), "\n"), missed), "%q", w.shown())
				if w.Run(stubRun).Close == nil {
					w.close()
				}
			})
			w.lives()
		})
	}
}

// TestOnlyAMessageForTheTurnsEndGetsTheButton leaves out those that reach an agent another way.
func TestOnlyAMessageForTheTurnsEndGetsTheButton(t *testing.T) {
	for name, run := range map[string]inbox.RunDetail{"the next agent": atWork(), "an approval": deciding("lead")} {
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

// TestTheButtonGoesByAReadThatHasTheMessage has the run move on right before the message, and nobody signals.
func TestTheButtonGoesByAReadThatHasTheMessage(t *testing.T) {
	for name, tt := range map[string]struct {
		read, now inbox.RunDetail
		want      int
	}{
		"the agent finished": {takesMessages(), atWork(), 0},
		"the agent began":    {atWork(), takesMessages(), 1},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, tt.read)
			w.begins()
			w.then(func() {
				w.SetRun(tt.now)
				w.say(alice, "use a channel")
			})
			w.then(w.close)
			w.lives()
			require.Len(t, w.told(alice), tt.want)
		})
	}
}

// TestTheAgentGetsTheMessageDuringTheNote has the turn end while the chat service refuses the note.
func TestTheAgentGetsTheMessageDuringTheNote(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.Always("Tell", chattest.Unreadable); w.say(alice, "use a channel") })
	w.after(5*time.Second, func() {
		run := w.Run(stubRun)
		run.Waiting = nil
		w.show(run)
	})
	w.after(5*time.Second, func() { w.Always("Tell", chattest.Fault{}) })
	w.then(w.close)
	require.Empty(t, w.lives().Offers)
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
		"the agent finished":    {run: func(d *inbox.RunDetail) { d.Waiting = nil }, want: alreadyHas},
		"no agent takes it now": {run: func(d *inbox.RunDetail) { d.Current().TakesMessages = false }, want: notInterrupted + " " + passedOn},
		"the run stops":         {run: func(d *inbox.RunDetail) { d.Stopping = true }, want: notInterrupted + " I'm stopping, so I won't read your message."},
		"not allowed":           {fault: refused(chat.Forbidden), want: mayNotCutIn},
		"no such run":           {fault: refused(chat.Gone), want: nobodyToCutIn},
		"no login":              {fault: refused(chat.Access), want: wontInterrupt},
		"no account":            {fault: refused(chat.Unmapped), want: unmapped},
		"the record refuses":    {fault: refused(chat.PersonRefused), want: personRefused},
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
		require.Equal(t, alreadyHas, w.told(alice)[1])
		w.Always("MessageRun", chattest.Fault{})
	})
	w.after(3*time.Minute, w.close)
	w.lives()
}

// TestAButtonOutlivesAnOutage has the chat service fail for longer than one note is tried. With an agent that
// answers people the reply stays open meanwhile, and without one a post answers it.
func TestAButtonOutlivesAnOutage(t *testing.T) {
	for name, agent := range map[string]string{"an agent answers": "lead", "a post answers": ""} {
		t.Run(name, func(t *testing.T) {
			run := takesMessages()
			run.Agent = agent
			w := newWorld(t, run)
			w.begins()
			w.then(func() { w.Always("Tell", chattest.Unreadable); w.say(alice, "use a channel") })
			w.after(3*time.Minute, func() {
				require.Empty(t, w.told(alice))
				w.Always("Tell", chattest.Fault{})
				w.show(w.Run(stubRun))
			})
			w.then(func() { w.show(w.Run(stubRun)) })
			w.then(w.close)
			w.lives()
			require.Equal(t, []string{canInterrupt + interruptNow}, w.told(alice))
		})
	}
}

// TestARefusedButtonIsNotSentAgain has the run change ten times after the chat service refused the note for good.
func TestARefusedButtonIsNotSentAgain(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.Always("Tell", chattest.Refused); w.say(alice, "use a channel") })
	for range 10 {
		w.then(func() { w.show(w.Run(stubRun)) })
	}
	w.then(func() { require.Equal(t, 1, w.Calls("Tell")); w.close() })
	require.Empty(t, w.lives().Offers)
}

// TestAThreadContinuesAfterTheButtonIsSent is about to continue as new while the note is on its way.
func TestAThreadContinuesAfterTheButtonIsSent(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.Always("Tell", chattest.Unreadable); w.say(alice, "use a channel") })
	w.after(5*time.Second, func() { w.env.SetCurrentHistoryLength(continueAfter) })
	w.after(10*time.Second, func() { w.Always("Tell", chattest.Fault{}) })
	next := w.continues()
	require.Len(t, w.told(alice), 1)
	require.Empty(t, next.Offers)
}
