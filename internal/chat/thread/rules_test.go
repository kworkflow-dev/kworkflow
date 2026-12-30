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
			w.then(func() { w.show(moves(fixing(), "implement", fixed, "review")) })
			w.after(10*time.Minute, w.close)
			w.lives()
			require.Equal(t, []string{"> " + fixed + "\nI'm on to the next step: {b:Review the fix}.", "✓ I'm done."}, w.shown())
		})
	}
}

// TestTheNewestTextWins has an older change arrive after its answer was lost. Model: changes/no-wait.
func TestTheNewestTextWins(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Fail("Change", chattest.Fault{Late: sendFor + 10*time.Second})
		w.show(moves(fixing(), "implement", fixed, "review"))
	})
	w.after(5*time.Second, w.close)
	w.lives()
	require.Contains(t, w.first(), "\nDone, ")
}

// TestALostSignal has a run change with no signal at all. Model: no-slowRead of the run signals.
func TestALostSignal(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() { w.SetRun(moves(fixing(), "implement", fixed, "review")) })
	w.after(5*time.Minute, func() { require.Len(t, w.shown(), 1) })
	w.then(func() {
		w.SetRun(leaves(w.Run(stubRun), new(w.env.Now()), statusCompleted, ir.Result{}))
	})
	w.lives()
	require.Equal(t, "✓ I'm done.", w.shown()[1])
}

// TestASignalDuringARead makes another read, because the first may have missed what it was for. Model:
// no-lastRead.
func TestASignalDuringARead(t *testing.T) {
	w := newWorld(t, fixing())
	calls := 0
	w.env.OnActivity(w.activities.ReadRun, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[RunCall]) (RunSeen, error) {
		out, err := w.activities.ReadRun(ctx, c)
		if calls++; calls == 2 {
			w.show(moves(fixing(), "implement", fixed, "review"))
		}
		return out, err
	})
	w.begins()
	w.then(func() { w.show(w.Run(stubRun)) })
	w.after(10*time.Second, func() { require.Len(t, w.shown(), 1) })
	w.then(w.close)
	w.lives()
}

// TestTheEndWaitsForARefusedPost gets through once an operator let the bot in again, or the service stops limiting it. Model: no-paid.
func TestTheEndWaitsForARefusedPost(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{"refused": chattest.Refused, "limited": chattest.Limited(time.Minute)} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			w.begins()
			w.then(func() { w.Always("Post", fault); w.close() })
			w.after(10*time.Hour, func() { require.Empty(t, w.posts()); w.Always("Post", chattest.Fault{}) })
			w.lives()
			require.Equal(t, []string{"✓ I'm done."}, w.shown())
		})
	}
}

// TestAThreadGivesUp a day after the run's end, and at once on a post that no retry helps.
func TestAThreadGivesUp(t *testing.T) {
	kind := map[string]string{"kind": lostPost}
	before := metricstest.Value(t, "kw_chat_gave_up_total", kind)
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Fail("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Content}})
		w.show(moves(fixing(), "implement", fixed, "review"))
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
			require.Equal(t, "✓ I'm done. 1 message still waited for me.", w.shown()[1])
		})
	}
}

// TestAMentionInAnOldRunsThread brings the thread back, though the run began before Temporal kept threads and
// so has no opener that signals.
func TestAMentionInAnOldRunsThread(t *testing.T) {
	w := newWorld(t, fixing())
	w.after(0, func() { w.say(alice, bot+"use a channel") })
	w.after(10*time.Minute, func() {
		run := fixing()
		run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
		w.SetRun(run)
	})
	w.after(slowestRead, func() { w.post(taskKey + "t") })
	w.then(func() {
		w.SetRun(leaves(fixing(), new(w.env.Now()), statusCompleted, ir.Result{}))
	})
	w.after(slowestRead, func() { require.Contains(t, w.shown()[len(w.shown())-1], "✓ I'm done.") })
	w.lives()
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
			w.env.ExecuteWorkflow(Workflow, Input{Place: w.place, Carried: &State{Run: stubRun, First: w.place.Thread, Rooted: true, Closed: *clock(8, 0), Told: map[string]bool{firstKey: true, closedKey: true}}})
			require.NoError(t, w.env.GetWorkflowError())
			want := "This is over. " + noReader
			if gone {
				want = "This is over. <@UALICE>, I couldn't take your message: this is long over, or you don't have access to it."
			}
			require.Equal(t, []string{want}, w.shown())
		})
	}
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
		w.env.SignalWorkflow(eventSignal, Delivered{Event: w.Say(w.place, alice, "xoxb-SECRET"), Cause: cause})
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
	require.Contains(t, logs.String(), "TraceID="+spanContext(cause).TraceID().String())
	require.NotContains(t, logs.String(), "SECRET")
}

// TestNothingIsLeftWhenAThreadEnds has messages come so close together that one meets each moment in which the
// thread could end. Whatever it took, it answered.
func TestNothingIsLeftWhenAThreadEnds(t *testing.T) {
	w, _ := newTalk(t, "the build is red")
	for range 400 {
		w.after(200*time.Microsecond, func() { w.say(bob, "ok") })
	}
	require.Empty(t, w.lives().Queue)
}

// TestAnOlderReadComesLast and changes nothing, because a status read the run after it began.
func TestAnOlderReadComesLast(t *testing.T) {
	w := newWorld(t, fixing())
	run := fixing()
	w.env.OnActivity(w.activities.ReadRun, mock.Anything, mock.Anything).Return(RunSeen{Outcome: chat.Done, Run: &run, Digest: digestOf(run)}, nil).After(20 * time.Second).Once()
	w.env.OnActivity(w.activities.ReadRun, mock.Anything, mock.Anything).Return(w.activities.ReadRun)
	w.begins()
	w.after(5*time.Second, func() { w.SetRun(moves(fixing(), "implement", fixed, "review")); w.say(bob, "status") })
	newest := func() { require.Equal(t, drawn(firstMessage(w.Run(stubRun), nil, time.Time{})), w.first()) }
	w.after(5*time.Second, newest)
	w.after(20*time.Second, newest)
	w.then(w.close)
	w.lives()
}

// TestWhatTheInboxShowsLate, some seconds after the run's signal, doesn't wait for the slow read.
func TestWhatTheInboxShowsLate(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	asking := moves(fixing(), "implement", fixed, "approve_plan")
	w.then(func() { w.show(asking) })
	w.after(3*time.Second, func() {
		asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Go on?")}
		w.SetRun(asking)
	})
	w.after(10*time.Second, func() { w.post(taskKey + gateTask(1)) })
	var signaled time.Time
	w.then(func() { signaled = w.env.Now(); w.env.SignalWorkflow(engine.RunChangedSignal, nil) })
	w.after(3*time.Second, func() { w.SetRun(leaves(asking, new(w.env.Now()), statusCompleted, ir.Result{})) })
	w.lives()
	require.Less(t, w.env.Now().Sub(signaled), time.Minute, "the thread has told the end")
}
