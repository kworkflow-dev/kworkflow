package thread

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// carded is a thread that posted a card for alice and ended, d before the next event.
func carded(t *testing.T, d time.Duration) (*world, chattest.Message) {
	w, e := newAsk(t, bot+"can you fix issue 78?")
	w.after(0, func() { w.deliver(e) })
	w.again(w.lives(), d)
	return w, w.post(cardKey + e.Message.ID)
}

// TestARunThatShowsWhileItsStartWaits is the one that alice asked for, though the answer to its start got
// lost, for one activity or for longer. She isn't told that nothing started, and the thread is the run's from
// her message or click on.
func TestARunThatShowsWhileItsStartWaits(t *testing.T) {
	for name, shows := range map[string]time.Duration{
		"in the first tries": 10 * time.Second, "after them": 45 * time.Second, "in later tries": 90 * time.Second, "after those": 4 * time.Minute,
	} {
		told := 0
		if shows > lateAfter {
			told = 1
		}
		later := func(w *world) {
			w.after(shows, func() {
				require.Len(t, w.Started(), 1)
				run := w.Run(w.Started()[0])
				run.Title = "The build is red"
				w.SetRun(run)
				w.opened(Shows{Run: run.ID})
				w.Always("StartRun", chattest.Refused)
				w.say(bob, "fix issue 78 with a channel")
			})
			w.after(30*time.Minute, w.endAsked)
		}
		t.Run("a message, "+name, func(t *testing.T) {
			w, e := newAsk(t, bot+"fix issue 78")
			w.after(0, func() { w.Always("StartRun", chattest.Fault{Lost: true}); w.deliver(e) })
			later(w)
			out := w.lives()
			require.Len(t, w.Started(), 1)
			require.Empty(t, append(w.told(alice), w.told(bob)...))
			require.Equal(t, []string{"fix issue 78 with a channel"}, w.Sent(w.Started()[0]), "bob says it of the run's own work")
			require.True(t, out.Since.Equal(e.Message.At))
			require.Nil(t, out.Starting)
			require.Equal(t, told, strings.Count(strings.Join(w.shown(), "\n"), late))
		})
		t.Run("a click, "+name, func(t *testing.T) {
			w, card := carded(t, time.Minute)
			w.after(0, func() { w.Always("StartRun", chattest.Fault{Lost: true}); w.click(card, alice, "Start") })
			later(w)
			w.lives()
			require.Len(t, w.Started(), 1)
			require.Empty(t, append(w.told(alice), w.told(bob)...))
			require.Contains(t, w.shown()[0], "\n~ <@UALICE> started this.")
			require.Equal(t, told, strings.Count(strings.Join(w.shown(), "\n"), lateClick))
		})
	}
}

// TestAStartThatNobodyConfirms for a day stops, and alice hears that nobody knows. A card stays, so that she
// can press it again.
func TestAStartThatNobodyConfirms(t *testing.T) {
	w, e := newAsk(t, bot+"fix issue 78")
	w.after(0, func() { w.Always("StartRun", chattest.Unreadable); w.deliver(e) })
	w.after(keepFor-time.Hour, func() { require.Empty(t, w.told(alice)) })
	w.lives()
	require.Equal(t, []string{askUnsure}, w.told(alice))

	w, card := carded(t, time.Minute)
	w.after(0, func() { w.Always("StartRun", chattest.Unreadable); w.click(card, alice, "Start") })
	w.lives()
	require.Equal(t, []string{askUnsure}, w.told(alice))
	require.Contains(t, w.shown()[0], "[Start]")
	require.Equal(t, "<@UALICE>"+lateClick, w.shown()[1])
}

// TestAClickOnStart gives the inbox the message that asked, so that both start one run, and the thread is the
// run's from the click on.
func TestAClickOnStart(t *testing.T) {
	w, card := carded(t, time.Minute)
	w.Lag(20 * time.Second)
	w.Say(w.place, bob, "is that the budget one?")
	w.env.SetStartTime(w.env.Now().Add(5 * time.Second))
	w.after(0, func() { w.click(card, alice, "Start") })
	w.then(func() {
		again := w.StartRun(t.Context(), chat.StartCall{Place: w.place, Person: alice.ID, Message: w.place.Thread, Namespace: "team-a", Workflow: "fix"})
		require.Equal(t, w.Started(), []string{again.Run.ID})
		w.say(bob, "use a channel")
	})
	w.then(w.endAsked)
	w.lives()
	require.Equal(t, []string{"use a channel"}, w.Sent(w.Started()[0]))
}

// TestAnOldCard starts what its message asks for, though the thread last read long after that. When the message
// is gone it starts nothing, though nobody told the thread.
func TestAnOldCard(t *testing.T) {
	for name, isGone := range map[string]bool{"its message is gone": true, "its message is there": false} {
		t.Run(name, func(t *testing.T) {
			w, _ := newAsk(t, "the build is red")
			w.after(0, func() { w.say(alice, bot+"can you fix issue 78?") })
			w.again(w.lives(), time.Hour)
			w.after(0, func() { w.say(bob, "it is still red") })
			card := w.Posts()[0]
			w.again(w.lives(), time.Hour)
			w.after(0, func() {
				if isGone {
					w.Delete(w.place, card.Post.Buttons[0].Value)
				}
				w.click(card, alice, "Start")
			})
			if isGone {
				w.lives()
				require.Equal(t, []string{cardGone}, w.told(alice))
				require.Empty(t, w.Started())
				return
			}
			w.then(w.endAsked)
			w.lives()
			require.Empty(t, w.told(alice))
			require.Len(t, w.Started(), 1)
		})
	}
}

// TestBobsClickWhileAlicesWaits gets its own answer.
func TestBobsClickWhileAlicesWaits(t *testing.T) {
	w, card := carded(t, time.Minute)
	w.after(0, func() { w.Always("StartRun", chattest.Unreadable); w.click(card, alice, "Start") })
	w.after(5*time.Second, func() { w.click(card, bob, "Cancel") })
	w.after(5*time.Minute, func() { w.Always("StartRun", chattest.Fault{}) })
	w.after(5*time.Minute, w.endAsked)
	w.lives()
	require.Len(t, w.told(bob), 1)
}

// TestAThreadThatStaysUnread keeps each message until the opener tells its run, and starts no run, because it
// can be a run's thread.
func TestAThreadThatStaysUnread(t *testing.T) {
	w := newWorld(t, fixing())
	w.Offer(offers...)
	w.Always("ReadThread", chattest.Refused)
	w.after(0, func() { w.say(alice, "yes, go on"); w.say(alice, "and add a test") })
	for range 2 {
		w.again(w.lives(), time.Minute)
		w.after(0, func() { w.say(bob, bot+"fix issue 78") })
	}
	w.again(w.lives(), time.Minute)
	require.Equal(t, []string{askNoThread, askNoThread}, w.told(bob))
	require.Empty(t, w.Started())
	w.begins()
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"yes, go on", "and add a test"}, w.Sent(stubRun))
}

// TestAThreadThatStaysUnreadForLong keeps only as much as Temporal takes in a workflow's result.
func TestAThreadThatStaysUnreadForLong(t *testing.T) {
	th := &thread{}
	for range 20 {
		th.Unplaced = append(th.Unplaced, Queued{Message: chat.Message{Text: string(make([]byte, 40<<10))}})
	}
	th.trim()
	require.LessOrEqual(t, sizeOf(th.Unplaced), maxQueued)
	require.NotEmpty(t, th.Unplaced)
}

// TestAMessageThatGoesWhileItWaits leaves no line that says so, also when another one waits behind it.
func TestAMessageThatGoesWhileItWaits(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Always("MessageRun", chattest.Unreadable)
		e := w.say(alice, "never mind")
		w.env.RegisterDelayedCallback(func() { w.say(bob, "use a channel") }, 20*time.Second)
		w.env.RegisterDelayedCallback(func() { w.deliver(w.Delete(w.place, e.Message.ID)) }, 30*time.Second)
	})
	w.after(5*time.Minute, func() { w.Always("MessageRun", chattest.Fault{}) })
	w.after(5*time.Minute, w.close)
	w.lives()
	require.NotContains(t, w.shown(), "<@UALICE>"+late)
}

// TestTwoPhrasesOfOneWorkflow that both fit start one run, and nobody has to choose.
func TestTwoPhrasesOfOneWorkflow(t *testing.T) {
	w, e := newAsk(t, bot+"fix issue 78")
	either := offers[0]
	either.Text = "fix issue <name>"
	w.Offer(offers[0], either)
	w.after(0, func() { w.deliver(e) })
	w.then(w.endAsked)
	w.lives()
	require.Len(t, w.Started(), 1)
	require.Empty(t, w.told(alice))
}
