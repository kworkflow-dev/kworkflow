package thread

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// The comments in this file name the runs of the TLA+ model that each test is the counterexample of.

func fixing() inbox.RunDetail { return runs(issueToPR(), "implement", clock(8, 0)) }

// TestAMessageComesTwice has a delivery come again, and a read of the thread find a message whose
// delivery comes after it. Model: no-msgKey.
func TestAMessageComesTwice(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	var first, second chat.Event
	w.then(func() { first = w.say(alice, "first"); w.deliver(first) })
	w.then(func() { w.deliver(first); second = w.Say(w.place, bob, "second") })
	w.then(func() { w.say(alice, "third") })
	w.then(func() { w.deliver(second); w.deliver(w.Edit(first, "first!")) })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"first", "second", "third"}, w.Sent(stubRun))
	require.Len(t, w.refused, 3)
}

// TestAReplyThatNobodyDelivered comes before one that somebody did, while reads fail. Model: design-order.
func TestAReplyThatNobodyDelivered(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Fail("ReadThread", chattest.Unreadable, chattest.Limited(20*time.Second))
		w.Say(w.place, alice, "use a channel")
	})
	w.after(time.Second, func() { w.say(alice, "no, a mutex") })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"use a channel", "no, a mutex"}, w.Sent(stubRun))
}

// TestAThreadThatNobodyCanRead holds a new message for holdFor, and then the run gets it.
func TestAThreadThatNobodyCanRead(t *testing.T) {
	before := metricstest.Value(t, "kw_chat_gave_up_total", map[string]string{"kind": unordered})
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() { w.Always("ReadThread", chattest.Unreadable); w.say(alice, "use a channel") })
	w.after(holdFor/2, func() { require.Empty(t, w.Sent(stubRun)) })
	w.after(holdFor/2, func() { require.Equal(t, []string{"use a channel"}, w.Sent(stubRun)) })
	w.then(w.close)
	w.lives()
	require.EqualValues(t, 1, metricstest.Value(t, "kw_chat_gave_up_total", map[string]string{"kind": unordered})-before)
}

// TestAThreadWhoseRecordIsGone takes what came since Temporal's retention, and nothing older. Model:
// no-cut and cut-at-event.
func TestAThreadWhoseRecordIsGone(t *testing.T) {
	w := newWorld(t, fixing())
	w.activities.Retention = time.Hour
	w.Say(w.place, alice, "long ago")
	w.env.SetStartTime(w.env.Now().Add(2 * time.Hour))
	w.Say(w.place, alice, "nobody told of this")
	w.env.SetStartTime(w.env.Now().Add(10 * time.Minute))
	w.after(0, func() { w.say(bob, "hello") })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"nobody told of this", "hello"}, w.Sent(stubRun))
}

// TestALostAnswerToAPost has the post show up late, and the thread's history later still. Model:
// wait-short, lag-longer and no-waitUnread.
func TestALostAnswerToAPost(t *testing.T) {
	for name, fault := range map[string]func(w *world){
		"lost": func(w *world) { w.Fail("Post", chattest.Fault{Lost: true}) },
		"late": func(w *world) { w.Fail("Post", chattest.Fault{Late: sendFor + 10*time.Second}) },
		"unreadable": func(w *world) {
			w.Fail("Post", chattest.Fault{Lost: true})
			w.Fail("ReadThread", chattest.Unreadable, chattest.Unreadable)
		},
		"the worker dies": func(w *world) {
			died := false
			w.env.OnActivity(w.activities.PostMessage, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[chat.PostCall]) (chat.Posted, error) {
				out, err := w.activities.PostMessage(ctx, c)
				if !died {
					died = true
					return chat.Posted{}, errors.New("the worker died")
				}
				return out, err
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			w.Lag(15 * time.Second)
			fault(w)
			w.begins()
			w.then(func() { w.show(moves(fixing(), "implement", "", "review")) })
			w.after(10*time.Minute, w.close)
			w.lives()
			require.Equal(t, []string{"{b:Write the fix} is done. I'm on to the next step: {b:Review the fix}.", "I'm done."}, w.shown())
		})
	}
}

// TestTheNewestTextWins has an older change arrive after its answer was lost. Model: changes/no-wait.
func TestTheNewestTextWins(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Fail("Change", chattest.Fault{Late: sendFor + 10*time.Second})
		w.show(moves(fixing(), "implement", "", "review"))
	})
	w.after(5*time.Second, w.close)
	w.lives()
	require.Contains(t, w.first(), "\nDone, ")
}

// TestALostSignal has a run change with no signal at all. Model: no-slowRead of the run signals.
func TestALostSignal(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() { w.SetRun(moves(fixing(), "implement", "", "review")) })
	w.after(slowRead, func() { require.Len(t, w.shown(), 1) })
	w.then(func() {
		w.SetRun(leaves(w.Run(stubRun), new(w.env.Now()), statusCompleted, ir.Result{}))
	})
	w.lives()
	require.Equal(t, "I'm done.", w.shown()[1])
}

// TestASignalDuringARead makes another read, because the first may have missed what it was for. Model:
// no-lastRead.
func TestASignalDuringARead(t *testing.T) {
	w := newWorld(t, fixing())
	calls := 0
	w.env.OnActivity(w.activities.ReadRun, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[RunCall]) (RunSeen, error) {
		out, err := w.activities.ReadRun(ctx, c)
		if calls++; calls == 2 {
			w.show(moves(fixing(), "implement", "", "review"))
		}
		return out, err
	})
	w.begins()
	w.then(func() { w.show(w.Run(stubRun)) })
	w.after(10*time.Second, func() { require.Len(t, w.shown(), 1) })
	w.then(w.close)
	w.lives()
}

// TestTheEndWaitsForARefusedPost gets through once an operator let the bot in again. Model: no-paid.
func TestTheEndWaitsForARefusedPost(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() { w.Always("Post", chattest.Refused); w.close() })
	w.after(10*time.Hour, func() { require.Empty(t, w.posts()); w.Always("Post", chattest.Fault{}) })
	w.lives()
	require.Equal(t, []string{"I'm done."}, w.shown())
}

// TestAThreadGivesUp a day after the run's end, and at once on a post that no retry helps.
func TestAThreadGivesUp(t *testing.T) {
	kind := map[string]string{"kind": lostPost}
	before := metricstest.Value(t, "kw_chat_gave_up_total", kind)
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Fail("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Content}})
		w.show(moves(fixing(), "implement", "", "review"))
	})
	w.then(func() { w.Always("Post", chattest.Refused); w.close() })
	began := w.env.Now()
	w.lives()
	require.Empty(t, w.shown())
	require.EqualValues(t, 2, metricstest.Value(t, "kw_chat_gave_up_total", kind)-before)
	require.InDelta(t, 24, w.env.Now().Sub(began).Hours(), 0.5)
}

// TestARunThatNobodyMayRead lets the thread end.
func TestARunThatNobodyMayRead(t *testing.T) {
	kind := map[string]string{"kind": lostRun}
	before := metricstest.Value(t, "kw_chat_gave_up_total", kind)
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Gone}})
	})
	out := w.lives()
	require.False(t, out.Closed.IsZero())
	require.EqualValues(t, 1, metricstest.Value(t, "kw_chat_gave_up_total", kind)-before)
}

// TestAReplyComesBeforeTheOpener starts the thread, which finds its run by the first message, also while
// reads don't show that yet, or hears of it from the opener. Model: no-readRoot-stray, no-readRoot-two
// and no-tellRun.
func TestAReplyComesBeforeTheOpener(t *testing.T) {
	for name, tt := range map[string]func(w *world){
		"it reads":         func(*world) {},
		"it reads twice":   func(w *world) { w.Lag(25 * time.Second) },
		"the opener tells": func(w *world) { w.Lag(time.Hour); w.now = 30 * time.Second; w.begins(); w.now = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			tt(w)
			w.after(0, func() {
				w.say(alice, "use a channel")
			})
			w.after(3*time.Minute, w.close)
			w.lives()
			require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
			require.Equal(t, "I'm done. 1 message still waited for an agent.", w.shown()[1])
		})
	}
}

// TestAThreadWithoutARun says nothing.
func TestAThreadWithoutARun(t *testing.T) {
	w := newWorld(t, fixing())
	w.place = w.Say(channel, alice, "lunch?").Place
	w.after(0, func() { w.say(bob, "yes") })
	w.lives()
	require.Len(t, w.Posts(), 1)
}

// TestAReplyAfterTheEnd starts a thread again that knows it told the end, also when the inbox no longer
// lists the run.
func TestAReplyAfterTheEnd(t *testing.T) {
	for _, name := range []string{"listed", "not listed", "the inbox is down"} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, leaves(fixing(), clock(8, 0), statusCompleted, ir.Result{}))
			why, gone := chat.Over, name == "not listed"
			if name == "the inbox is down" {
				w.Always("ReadRun", chattest.Unreadable)
				w.after(20*time.Minute, func() { w.Always("ReadRun", chattest.Fault{}) })
				w.now = 0
			}
			if gone {
				why = chat.Gone
				w.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Gone}})
			}
			w.Always("MessageRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: why}})
			w.after(0, func() { w.say(alice, "thanks!") })
			w.env.ExecuteWorkflow(Workflow, Input{Place: w.place, Carried: &State{Run: stubRun, Rooted: true, Closed: *clock(8, 0), Told: map[string]bool{closedKey: true}}})
			require.NoError(t, w.env.GetWorkflowError())
			want := "This is over. " + noMore
			if gone {
				want = "This is over. <@UALICE>, I couldn't take your message: this is long over, or you don't have access to it."
			}
			require.Equal(t, []string{want}, w.shown())
		})
	}
}

// TestWhenARunGetsAThread has each of the places that a Workflow can ask for.
func TestWhenARunGetsAThread(t *testing.T) {
	at := *clock(9, 0)
	run := func(place ir.Place, change func(*inbox.RunDetail)) inbox.RunDetail {
		d := fixing()
		d.Place, d.Start = place, at
		change(&d)
		return d
	}
	nothing := func(*inbox.RunDetail) {}
	loading := func(d *inbox.RunDetail) { d.Steps = nil }
	for name, tt := range map[string]struct {
		run          inbox.RunDetail
		opens, never bool
	}{
		"always":                          {run("", nothing), true, false},
		"never":                           {run(ir.PlaceNone, nothing), false, true},
		"still loading":                   {run("", loading), false, false},
		"when needed, and nobody is":      {run(ir.PlaceWhenNeeded, nothing), false, false},
		"when needed, and somebody is":    {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Elsewhere = true }), true, false},
		"when needed, and it ended well":  {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Status, d.Close = statusCompleted, &at }), false, true},
		"when needed, and it went wrong":  {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Status, d.Close = statusFailed, &at }), true, false},
		"when needed, but it is stopping": {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Elsewhere, d.Stopping = true, true }), false, false},
	} {
		opens, never := wants(tt.run, at.Add(time.Second))
		require.Equal(t, [2]bool{tt.opens, tt.never}, [2]bool{opens, never}, name)
	}
	opens, _ := wants(run("", loading), at.Add(loadFor))
	require.True(t, opens, "a run that never loads still gets a thread")
}

// opens runs an opener for run, and returns the threads that it told.
func (w *world) opens() []Call[Shows] {
	w.t.Helper()
	var told []Call[Shows]
	w.env.OnActivity(w.activities.ShowRun, mock.Anything, mock.Anything).Return(func(_ context.Context, c Call[Shows]) error {
		told = append(told, c)
		return nil
	})
	w.env.ExecuteWorkflow(Open, Opening{Run: stubRun, Place: channel})
	require.NoError(w.t, w.env.GetWorkflowError())
	return told
}

// TestAnOpenerStaysUntilTheRunIsOver posts once through each fault, and gives the thread its run. Model:
// no-stays, and design-twice for a post that begins a thread.
func TestAnOpenerStaysUntilTheRunIsOver(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	w.Delete(w.place, w.place.Thread)
	w.Fail("Post", chattest.Refused, chattest.Fault{Late: 20 * time.Second}, chattest.Fault{Lost: true})
	began := w.env.Now()
	w.after(5*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	told := w.opens()
	require.Len(t, w.Posts(), 1)
	require.Equal(t, []Call[Shows]{{Place: w.Posts()[0].Place, Call: Shows{Run: stubRun}}}, told)
	require.GreaterOrEqual(t, w.env.Now().Sub(began), 5*time.Hour)
}

// TestARunThatNeedsNobody gets a thread once it waits for a person.
func TestARunThatNeedsNobody(t *testing.T) {
	run := fixing()
	run.Place = ir.PlaceWhenNeeded
	w := newWorld(t, run)
	w.Delete(w.place, w.place.Thread)
	w.then(func() {
		require.Empty(t, w.Posts())
		run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
		w.show(run)
	})
	w.then(func() { require.Len(t, w.Posts(), 1); w.close() })
	require.Equal(t, digestOf(firstMessage(run, nil)), w.opens()[0].Call.Digest)
}

// TestAFailedRunHidesItsError keeps what the run's failure says out of the thread.
func TestAFailedRunHidesItsError(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	w.begins()
	w.then(func() {
		run = leaves(run, new(w.env.Now()), statusFailed, ir.Result{})
		run.FailureType, run.FailedStep, run.Failure = engine.ErrTimedOut, "implement", "http://agent.internal: xoxb-SECRET"
		w.show(run)
	})
	w.lives()
	require.NotContains(t, strings.Join(append(w.shown(), w.first()), "\n"), "SECRET")
	require.Contains(t, w.shown()[0], "I couldn't finish {b:Write the fix}: ")
}

// TestAnAnswerIsInTheTraceOfItsMessage also has the link to the thread's own span, and no span or log has
// what somebody wrote.
func TestAnAnswerIsInTheTraceOfItsMessage(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	var suite testsuite.WorkflowTestSuite
	var logs strings.Builder
	suite.SetLogger(log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))))
	w := newWorldIn(t, &suite, atWork())
	w.begins()
	const cause = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	w.then(func() {
		w.env.UpdateWorkflow(eventUpdate, "", &testsuite.TestUpdateCallback{OnAccept: func() {}, OnReject: func(err error) { t.Error(err) }, OnComplete: func(any, error) {}},
			Delivered{Event: w.Say(w.place, alice, "xoxb-SECRET"), Cause: cause})
	})
	w.after(5*time.Second, func() { w.Fail("Post", chattest.Refused); w.reply(1, "xoxb-SECRET too") })
	w.after(20*time.Minute, w.close)
	w.lives()
	require.Contains(t, w.shown()[0], "SECRET")
	names := map[string]int{}
	for _, span := range rec.Ended() {
		if span.SpanContext().TraceID() == spanContext(cause).TraceID() {
			names[span.Name()]++
		}
		require.NotContains(t, fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Status()), "SECRET")
	}
	require.Equal(t, 2, names["chat thread post"], "the refused try and the one that worked")
	require.Equal(t, 1, names["chat thread message run"])
	require.Contains(t, logs.String(), "trace_id="+spanContext(cause).TraceID().String())
	require.NotContains(t, logs.String(), "SECRET")
}

// TestAMessageWhoseHandlingFailed stays owed while the inbox is down, and those after it wait for it. A
// read of the thread meanwhile doesn't make it an old one.
func TestAMessageWhoseHandlingFailed(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() { w.Always("MessageRun", chattest.Unreadable); w.deliver(w.say(alice, "first")) })
	w.after(20*time.Minute, func() {
		require.Empty(t, w.Sent(stubRun))
		w.say(alice, "second")
		w.deliver(w.Edit(w.say(alice, "4th"), "third"))
		e := w.say(alice, "never mind")
		w.deliver(w.Delete(w.place, e.Message.ID))
	})
	w.after(20*time.Minute, func() {
		require.Empty(t, w.posts(), "nobody hears that it is lost, because it isn't")
		w.Always("MessageRun", chattest.Fault{})
	})
	w.after(10*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{"first", "second", "third"}, w.Sent(stubRun))
}

// TestANoteWhoseAnswerIsLost doesn't go out again, to its person or to everyone.
func TestANoteWhoseAnswerIsLost(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Fail("Tell", chattest.Limited(5*time.Second), chattest.Fault{Lost: true})
		w.say(alice, "status")
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"I'm on {b:Write the fix}."}, w.told(alice))
	require.Equal(t, []string{"I'm done."}, w.shown())
}

// TestASlowReadHoldsUpNobody has the slow read of the run wait out a rate limit while somebody writes, and
// a reread by the bridge tell of messages that the thread has.
func TestASlowReadHoldsUpNobody(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	var old []chat.Event
	w.then(func() {
		for range 20 {
			old = append(old, w.say(alice, "hello"))
		}
	})
	w.then(func() {
		w.Fail("ReadRun", chattest.Limited(4*time.Minute))
		w.env.SignalWorkflow(RunChangedSignal, nil)
	})
	reads := 0
	w.after(10*time.Second, func() {
		reads = w.Calls("ReadThread")
		for _, e := range old {
			w.deliver(e)
		}
		w.say(bob, "status")
		w.say(bob, "use a channel")
	})
	w.after(10*time.Second, func() {
		require.Equal(t, []string{"I'm on {b:Write the fix}."}, w.told(bob))
		require.Len(t, w.Sent(stubRun), 21)
		require.Less(t, w.Calls("ReadThread")-reads, 40, "a read takes 9 pages, and one for each old message would be over 180")
	})
	w.then(w.close)
	w.lives()
}

// TestARateLimitCostsNoContext holds the read before a message, and the message still asks the bridge for
// what is around it.
func TestARateLimitCostsNoContext(t *testing.T) {
	w := newWorld(t, atWork())
	var sent []chat.RunMessageCall
	w.env.OnActivity(w.activities.MessageRun, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[chat.RunMessageCall]) (chat.RunMessaged, error) {
		sent = append(sent, c.Call)
		return w.activities.MessageRun(ctx, c)
	})
	w.begins()
	w.then(func() {
		w.Fail("ReadThread", chattest.Limited(40*time.Second))
		w.Fail("MessageRun", chattest.Limited(20*time.Second))
		w.say(alice, "why?")
	})
	w.after(2*time.Minute, func() { w.reply(1, "Because.") })
	w.then(w.close)
	w.lives()
	require.Len(t, sent, 2)
	for _, call := range sent {
		require.True(t, call.Context)
	}
	require.Equal(t, []string{"why?"}, w.Sent(stubRun))
}

// TestAStrangerWhoWroteUnheard gets the note that one who writes live does, and once.
func TestAStrangerWhoWroteUnheard(t *testing.T) {
	carol, dave := chat.Person{ID: "UCAROL"}, chat.Person{ID: "UDAVE"}
	w := newWorld(t, fixing())
	w.begins()
	var unheard chat.Event
	w.then(func() { unheard = w.Say(w.place, carol, "me too") })
	w.then(func() { w.say(dave, "and me") })
	w.then(func() {
		require.Equal(t, []string{unmapped}, w.told(carol))
		w.deliver(unheard)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{unmapped}, w.told(carol))
	require.Equal(t, []string{unmapped}, w.told(dave))
	require.Empty(t, w.Sent(stubRun))
}

// TestAMessageChangedWhileItWaits goes to the run as its writer left it, or not at all.
func TestAMessageChangedWhileItWaits(t *testing.T) {
	written := func(id, text string) Queued {
		return Queued{Kind: chat.Written, Message: chat.Message{ID: id, Text: text}}
	}
	later := func(kind chat.Kind, text string) Queued {
		q := written("a", text)
		q.Kind = kind
		return q
	}
	th := &thread{Queue: []Queued{written("b", "other"), later(chat.Edited, "new")}}
	th.takeBack(written("a", "old"))
	require.Equal(t, []Queued{written("a", "new"), written("b", "other")}, th.Queue)
	th = &thread{Queue: []Queued{later(chat.Edited, "new"), written("b", "other"), later(chat.Deleted, "")}}
	th.takeBack(written("a", "old"))
	require.Equal(t, []Queued{written("b", "other")}, th.Queue)
}
