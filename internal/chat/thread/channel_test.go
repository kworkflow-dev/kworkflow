package thread

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// choosing runs an opener for run, asked for in the thread of w, until run is over after 5 hours. It returns the
// threads that the opener told, in order, and those that it signaled.
func (w *world) choosing(run inbox.RunDetail) (told []Call[Shows], signaled []string) {
	return w.choosingWith(run, func(string) error { return nil })
}

// choosingWith is choosing, with fails saying what the signal to each thread ID gets.
func (w *world) choosingWith(run inbox.RunDetail, fails func(id string) error) (told []Call[Shows], signaled []string) {
	// The two signals at the run's end go out together.
	var mu sync.Mutex
	w.t.Helper()
	w.SetRun(run)
	w.after(5*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	w.env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.RunChangedSignal, mock.Anything).Return(func(_, id, _, _ string, _ any) error {
		mu.Lock()
		defer mu.Unlock()
		signaled = append(signaled, id)
		return fails(id)
	})
	w.env.OnActivity(w.activities.ShowRun, mock.Anything, mock.Anything).Return(func(_ context.Context, c Call[Shows]) error {
		told = append(told, c)
		return nil
	})
	w.env.ExecuteWorkflow(Open, Opening{Run: stubRun, Place: w.place})
	require.NoError(w.t, w.env.GetWorkflowError())
	return told, signaled
}

// wantsAChannel is a run that somebody asked for in a thread and whose Workflow wants a channel.
func wantsAChannel() inbox.RunDetail {
	run := fixing()
	run.Place, run.Thread = ir.PlaceChannel, "C1:17.1:17.1:about"
	return run
}

// TestWhereTheOpenerPutsARun opens a channel for a run that wants one and that somebody asked for, and keeps it in
// its thread otherwise. It tells the channel before the thread where somebody asked, and passes the run's signals to
// both.
func TestWhereTheOpenerPutsARun(t *testing.T) {
	later := chattest.Fault{Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}}
	for name, tt := range map[string]struct {
		change  func(*inbox.RunDetail)
		faults  []chattest.Fault
		channel bool
		opens   int
	}{
		"a channel":                  {channel: true, opens: 1},
		"a channel, the answer lost": {faults: []chattest.Fault{{Lost: true}}, channel: true, opens: 2},
		"a channel, a bit later":     {faults: []chattest.Fault{later, later}, channel: true, opens: 3},
		"refused":                    {faults: []chattest.Fault{chattest.Refused}, opens: 1},
		"no wish":                    {change: func(r *inbox.RunDetail) { r.Place = "" }},
		"nobody asked":               {change: func(r *inbox.RunDetail) { r.Thread = "" }},
		"over":                       {change: func(r *inbox.RunDetail) { r.Close, r.Status = clock(8, 30), statusCompleted }},
	} {
		t.Run(name, func(t *testing.T) {
			run := wantsAChannel()
			if tt.change != nil {
				tt.change(&run)
			}
			w := newWorld(t, run)
			w.Fail("OpenChannel", tt.faults...)
			told, signaled := w.choosing(run)
			require.Equal(t, tt.opens, w.Calls("OpenChannel"))
			if !tt.channel {
				require.Equal(t, []Call[Shows]{{Place: w.place, Call: Shows{Run: stubRun, At: w.place}}}, told)
				return
			}
			at := chat.Place{Service: "fake", Workspace: "T1", Channel: "C" + stubRun, Thread: "C" + stubRun, Home: chat.Home{Channel: "C1", Message: w.place.Thread}}
			require.Equal(t, []Call[Shows]{{Place: at, Call: Shows{Run: stubRun, At: at}}, {Place: w.place, Call: Shows{Run: stubRun, At: at}}}, told)
			require.ElementsMatch(t, []string{at.ThreadID(), w.place.ThreadID()}, signaled[len(signaled)-2:], "both hear how the run ended, in any order")
		})
	}
}

// TestAChannelThatNeverOpens keeps the run in its thread once the bridge couldn't open a channel for chooseFor.
func TestAChannelThatNeverOpens(t *testing.T) {
	run := wantsAChannel()
	w := newWorld(t, run)
	w.Always("OpenChannel", chattest.Fault{Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}})
	told, _ := w.choosing(run)
	require.Equal(t, []Call[Shows]{{Place: w.place, Call: Shows{Run: stubRun, At: w.place}}}, told)
	// After 10, 20 and 40 seconds, and then each minute.
	require.Equal(t, 8, w.Calls("OpenChannel"))
}

// channelIn is the channel C9 of a run that somebody asked for in the thread of w.
func (w *world) channelIn() chat.Place {
	return chat.Place{Service: "fake", Workspace: "T1", Channel: "C9", Thread: "C9", Home: chat.Home{Channel: w.place.Channel, Message: w.place.Thread}}
}

// shownRuns notes each ShowRun of the thread.
func (w *world) shownRuns() *[]Call[Shows] {
	var told []Call[Shows]
	w.env.OnActivity(w.activities.ShowRun, mock.Anything, mock.Anything).Return(func(_ context.Context, c Call[Shows]) error {
		told = append(told, c)
		return nil
	})
	return &told
}

// TestAChannelThatIsGone has the thread where somebody asked say once that the bot can't write in the run's channel,
// and point there no more, also when it hears of that before the opener's At. Once it told how the run ended, it says
// nothing of that.
func TestAChannelThatIsGone(t *testing.T) {
	for name, ended := range map[string]bool{"while the run works": false, "after the ending": true, "before At": false} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, wantsAChannel())
			at := w.channelIn()
			switch {
			case ended:
				// The thread told how the run ended, and still has a read of the thread to come.
				w.SetRun(leaves(w.Run(stubRun), new(w.env.Now()), statusCompleted, ir.Result{}))
				done := State{Run: stubRun, At: at, Told: map[string]bool{closedKey: true}, Missed: w.env.Now().Add(time.Hour), Read: w.env.Now()}
				w.env.OnActivity(w.activities.LoadThread, mock.Anything, mock.Anything, mock.Anything).Return(done, nil)
			case name == "before At":
				// The opener never tells, and the channel does.
				w.env.OnActivity(w.activities.Chosen, mock.Anything, mock.Anything).Return(Choice{}, nil)
				w.after(0, func() { w.opened(Shows{Run: stubRun, Gone: at}) })
			default:
				w.after(0, func() { w.opened(Shows{Run: stubRun, At: at}) })
			}
			w.then(func() { w.opened(Shows{Run: stubRun, Gone: at}) })
			w.then(func() { w.say(bob, "still there?") })
			w.then(func() { w.opened(Shows{Run: stubRun, Gone: at}) })
			w.then(w.close)
			w.lives()
			shown := w.shown()
			if ended {
				require.NotContains(t, strings.Join(shown, "\n"), "can't write", "nothing of the channel after the ending")
				return
			}
			require.Equal(t, "I'm working on this in <#C9>.", shown[0])
			require.Len(t, shown, 3)
			require.Equal(t, "I can't write in <#C9> any more. Answer in the inbox.", shown[1])
			require.Contains(t, shown[2], "I'm done")
			require.Equal(t, []string{"I'm working on this in <#C9>. Answer in the inbox."}, w.told(bob))
			require.Empty(t, w.Sent(stubRun))
		})
	}
}

// TestAnOpenerThatEndsBeforeItTells has the thread where somebody asked look at the opener, which ended after it
// chose, or before. The thread then tells the channel itself, or keeps the run.
func TestAnOpenerThatEndsBeforeItTells(t *testing.T) {
	for name, tt := range map[string]struct {
		choice Choice
		moved  bool
	}{
		"after it chose a channel": {choice: Choice{At: chat.Place{Service: "fake", Workspace: "T1", Channel: "C9", Thread: "C9"}, Closed: true}, moved: true},
		"before it chose":          {choice: Choice{Closed: true}},
		"while it still chooses":   {},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, wantsAChannel())
			// Somebody asked for the run in the thread.
			w.env.OnActivity(w.activities.LoadThread, mock.Anything, mock.Anything, mock.Anything).Return(State{About: "fix it", Read: w.env.Now()}, nil)
			told := w.shownRuns()
			choice := tt.choice
			w.env.OnActivity(w.activities.Chosen, mock.Anything, mock.Anything).Return(func(context.Context, string) (Choice, error) { return choice, nil })
			w.after(0, func() { w.opened(Shows{Run: stubRun}) })
			w.then(func() { w.say(bob, "how far?") })
			if !tt.moved && !tt.choice.Closed {
				w.then(func() { require.Empty(t, w.Sent(stubRun), "nobody knows yet where the run shows") })
				// An opener ends with its run, whatever it chose.
				w.then(func() { choice.Closed = true })
			}
			w.then(w.close)
			w.lives()
			switch {
			case tt.moved:
				require.Equal(t, []Call[Shows]{{Place: tt.choice.At, Call: Shows{Run: stubRun, At: tt.choice.At}}}, *told)
				require.Equal(t, []string{"I'm working on this in <#C9>. Write to me there."}, w.told(bob))
				require.Empty(t, w.Sent(stubRun))
			case tt.choice.Closed:
				require.Empty(t, *told)
				require.Equal(t, []string{"how far?"}, w.Sent(stubRun))
				require.Contains(t, w.shown()[0], "~ "+fellBack)
			default:
				require.Empty(t, *told)
				require.Contains(t, w.shown()[0], "~ "+fellBack)
			}
		})
	}
}

// TestAChannelThatRefusesAPost tells the thread where somebody asked, once, that the bot can't write in the channel.
func TestAChannelThatRefusesAPost(t *testing.T) {
	w := newWorld(t, wantsAChannel())
	at := w.channelIn()
	w.place = at
	told := w.shownRuns()
	w.Always("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Access}})
	w.after(0, func() { w.opened(Shows{Run: stubRun, At: at}) })
	w.then(func() {
		run := w.Run(stubRun)
		run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
		w.show(run)
	})
	w.after(time.Hour, w.close)
	w.lives()
	require.Equal(t, []Call[Shows]{{Place: homeOf(at), Call: Shows{Run: stubRun, Gone: at}}}, *told)
}

// TestAChannelsFirstMessage has somebody write in a new channel before its thread began, where nobody delivered it.
// The thread reads the channel at its start and once more after rereadAfter, also when the run ended before that.
func TestAChannelsFirstMessage(t *testing.T) {
	for name, early := range map[string]bool{"while the run works": false, "after the run ended": true} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, wantsAChannel())
			at := w.channelIn()
			w.place = at
			w.after(0, func() { w.opened(Shows{Run: stubRun, At: at}) })
			if early {
				w.after(2*time.Second, w.close)
			}
			w.after(5*time.Second, func() { w.Say(at, bob, "is it done?") })
			if !early {
				w.after(time.Minute, w.close)
			}
			began := w.env.Now()
			w.lives()
			require.GreaterOrEqual(t, w.env.Now().Sub(began), rereadAfter)
			require.GreaterOrEqual(t, w.Calls("ReadThread"), 2)
			if !early {
				require.Equal(t, []string{"is it done?"}, w.Sent(stubRun))
			}
		})
	}
}

// askedAndLoading is a thread in which somebody asked for a run that hasn't loaded its Workflow.
func askedAndLoading(t *testing.T) *world {
	run := fixing()
	run.Steps, run.Start, run.Workflow = nil, time.Date(2030, 1, 2, 8, 0, 0, 0, time.UTC), ""
	w := newWorld(t, run)
	w.env.OnActivity(w.activities.LoadThread, mock.Anything, mock.Anything, mock.Anything).Return(State{About: "fix it", Read: w.env.Now()}, nil)
	w.env.OnActivity(w.activities.Chosen, mock.Anything, mock.Anything).Return(Choice{}, nil)
	w.after(0, func() { w.opened(Shows{Run: stubRun}) })
	return w
}

// TestARunThatDoesntLoad has bob write where somebody asked for a run that hasn't loaded its Workflow, which says
// where the run shows. His message waits for the opener, which keeps the run in the thread once loadFor is over. A run
// that ends first answers as any run that ended. Nobody waits for ever.
func TestARunThatDoesntLoad(t *testing.T) {
	for name, ends := range map[string]bool{"never": false, "it ends first": true} {
		t.Run(name, func(t *testing.T) {
			w := askedAndLoading(t)
			w.after(10*time.Second, func() { w.say(bob, "how far?") })
			if ends {
				w.after(10*time.Second, w.close)
			} else {
				w.after(loadFor, func() {
					require.Empty(t, w.Sent(stubRun), "the opener hasn't chosen")
					w.opened(Shows{Run: stubRun, At: w.place})
				})
				w.after(time.Minute, func() { require.Equal(t, []string{"how far?"}, w.Sent(stubRun)) })
				w.after(time.Hour, w.close)
			}
			w.lives()
			if ends {
				require.Empty(t, w.Sent(stubRun))
				require.NotEmpty(t, append(w.told(bob), w.shown()...), "bob hears something")
			}
		})
	}
}

// TestAWorkflowThatLoadsLate loads a Workflow that wants a channel after loadFor. The opener read the run before it
// loaded and kept it in the thread, or after and opened a channel. The thread where somebody asked follows the opener
// either way, whatever its own clock says, so that the run shows in one place.
func TestAWorkflowThatLoadsLate(t *testing.T) {
	for name, moved := range map[string]bool{"the opener read first": false, "the thread read first": true} {
		t.Run(name, func(t *testing.T) {
			w := askedAndLoading(t)
			at := w.place
			if moved {
				at = w.channelIn()
			}
			// The thread reads the run once its own clock says loadFor is over.
			w.after(loadFor+time.Second, func() { w.env.SignalWorkflow(engine.RunChangedSignal, nil) })
			w.after(2*time.Second, func() {
				run := w.Run(stubRun)
				run.Steps, run.Workflow, run.Place, run.Thread = fixing().Steps, fixing().Workflow, ir.PlaceChannel, "asked"
				w.show(run)
			})
			w.after(time.Second, func() { w.opened(Shows{Run: stubRun, At: at}) })
			w.after(2*time.Second, func() { w.say(bob, "how far?") })
			w.after(time.Hour, w.close)
			w.lives()
			if moved {
				require.Equal(t, []string{"I'm working on this in <#C9>. Write to me there."}, w.told(bob))
				require.Empty(t, w.Sent(stubRun))
				return
			}
			require.Equal(t, []string{"how far?"}, w.Sent(stubRun))
		})
	}
}

// TestAnArchivedChannel has somebody archive the run's channel. Its thread tells the thread where somebody asked, once.
// After the run's ending it tells nothing, as when the bot archives the channel itself.
func TestAnArchivedChannel(t *testing.T) {
	for name, ended := range map[string]bool{"while the run works": false, "after the ending": true, "before the ending is posted": true} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, wantsAChannel())
			at := w.channelIn()
			w.place = at
			told := w.shownRuns()
			archived := chat.Event{Kind: chat.Closed, Place: at, Message: chat.Message{ID: "1798736139.767139", At: w.env.Now()}}
			if ended {
				// The thread knows that the run ended, has told that or not yet, and still has a read of the channel to
				// come.
				done := State{Run: stubRun, At: at, Closed: w.env.Now(), Missed: w.env.Now().Add(time.Hour), Read: w.env.Now()}
				if name == "after the ending" {
					done.Told = map[string]bool{closedKey: true}
				}
				w.env.OnActivity(w.activities.LoadThread, mock.Anything, mock.Anything, mock.Anything).Return(done, nil)
			} else {
				// A message that the run can't take yet waits before the archive, which doesn't wait for it.
				w.Fail("MessageRun", slices.Repeat([]chattest.Fault{{Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}}}, 20)...)
				w.after(0, func() { w.opened(Shows{Run: stubRun, At: at}) })
				w.then(func() { w.deliver(w.Say(at, bob, "is it done?")) })
			}
			w.then(func() { w.deliver(archived) })
			w.then(func() {
				if !ended {
					require.Len(t, *told, 1, "the archive came before the message that waits")
				}
				w.deliver(archived)
			})
			w.after(time.Hour, w.close)
			w.lives()
			if ended {
				require.Empty(t, *told)
				return
			}
			require.Equal(t, []Call[Shows]{{Place: homeOf(at), Call: Shows{Run: stubRun, Gone: at}}}, *told)
		})
	}
}

// TestTheEndReachesTheChannel signals the run's end to its channel also when the thread where somebody asked ended
// already and its signal fails.
func TestTheEndReachesTheChannel(t *testing.T) {
	run := wantsAChannel()
	w := newWorld(t, run)
	home := w.place.ThreadID()
	var ended bool
	var atEnd []string
	w.after(5*time.Hour+time.Second, func() { ended = true })
	w.choosingWith(run, func(id string) error {
		if !ended {
			return nil
		}
		atEnd = append(atEnd, id)
		if id == home {
			return errors.New("the thread ended")
		}
		return nil
	})
	at := chat.Place{Service: "fake", Workspace: "T1", Channel: "C" + stubRun, Thread: "C" + stubRun}
	require.Contains(t, atEnd, at.ThreadID(), "the channel hears of the end")
}

// TestAnOpenerThatCantReadItsRun keeps the run in the thread where somebody asked once it couldn't read the run for
// chooseFor, so that messages held there go on.
func TestAnOpenerThatCantReadItsRun(t *testing.T) {
	run := wantsAChannel()
	w := newWorld(t, run)
	w.Fail("ReadRun", slices.Repeat([]chattest.Fault{{Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}}}, 100)...)
	told, _ := w.choosing(run)
	require.Equal(t, []Call[Shows]{{Place: w.place, Call: Shows{Run: stubRun, At: w.place}}}, told[:1])
	require.Zero(t, w.Calls("OpenChannel"))
}

// TestARunWithoutAChannelIsCounted once by its kind alone, when the bridge refuses the channel, and not when it opens
// one.
func TestARunWithoutAChannelIsCounted(t *testing.T) {
	for name, refused := range map[string]bool{"opened": false, "refused": true} {
		t.Run(name, func(t *testing.T) {
			count := func() float64 {
				return metricstest.Value(t, "kw_chat_gave_up_total", map[string]string{"kind": lostChannel})
			}
			before := count()
			run := wantsAChannel()
			w := newWorld(t, run)
			if refused {
				w.Fail("OpenChannel", chattest.Refused)
			}
			w.choosing(run)
			want := 0.0
			if refused {
				want = 1
			}
			require.InDelta(t, want, count()-before, 0)
		})
	}
}
