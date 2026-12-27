package thread

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"

	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// showsStatus wants the thread to show text now.
func (w *world) showsStatus(text string) func() {
	return func() { w.t.Helper(); require.Equal(w.t, text, w.StatusOf(w.place)) }
}

// TestWhatTheStatusSays follows a run's agent from its work over a reply and a gate to the end.
func TestWhatTheStatusSays(t *testing.T) {
	const fix = statusWorking + "Write the fix"
	w := newWorld(t, atWork())
	w.begins()
	w.then(w.showsStatus(fix))
	w.then(func() { w.say(alice, "use a channel") })
	w.after(10*time.Second, w.showsStatus(statusReply))
	w.then(func() { w.reply(1, "Done.") })
	// The post of the answer takes the text away, and the agent works on.
	w.after(5*time.Second, func() { require.Len(t, w.posts(), 1); w.showsStatus(fix)() })
	w.then(func() { w.show(runs(ends(atWork(), "implement", engine.StatusSucceeded), "ci", clock(9, 0))) })
	w.after(time.Second, w.showsStatus(""))
	w.then(func() { w.show(runs(issueToPR(), "review", clock(10, 0))) })
	w.after(time.Second, w.showsStatus(statusWorking+"Review the fix"))
	w.then(w.close)
	w.lives()
	w.showsStatus("")()
}

// TestTheStatusAfterAnInterrupt no longer speaks of a reply once the thread drops the answer that the interrupt
// overtook. A reply that no event brought gets the same words as any other, and a hidden wait shows no status.
func TestTheStatusAfterAnInterrupt(t *testing.T) {
	run := pushing()
	run.Steps[2].Unlisted = true
	run = runs(run, "implement", clock(8, 0))
	run.Current().TakesMessages = true
	run.Agent = "lead"
	const fix = statusWorking + "Write the fix"
	w := newWorld(t, run)
	w.begins()
	w.then(func() { w.say(alice, "is CI green?") })
	w.after(10*time.Second, func() { w.showsStatus(statusReply)(); w.cutIn(alice) })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{"The agent has your message."}, w.shown())
		w.showsStatus(fix)()
	})
	w.then(func() { w.Say(w.place, alice, "and lint?"); w.env.SignalWorkflow(missedSignal, nil) })
	w.after(5*time.Second, func() { w.showsStatus(statusReply)(); w.reply(2, "Lint too.") })
	w.after(5*time.Second, func() {
		require.Equal(t, turnsEnd+"\n> Lint too.", w.shown()[1])
		w.showsStatus(fix)()
		now := w.env.Now()
		waits := runs(ends(w.Run(stubRun), "implement", engine.StatusSucceeded), "pushed", &now)
		waits.Current().Until = new(now.Add(3 * time.Hour))
		w.show(waits)
	})
	w.after(2*time.Minute, func() {
		require.Equal(t, "I'm on to the next step: {b:Wait for the new commit}. I'll wait at most 3 hours.", w.shown()[2])
		w.showsStatus("")()
	})
	w.then(w.close)
	w.lives()
}

// TestTheStatusOfATalk is there from a message to its answer, but not while the agent waits for a person.
func TestTheStatusOfATalk(t *testing.T) {
	w, e := newTalk(t, bot+"why is it red?")
	w.after(0, func() { w.deliver(e) })
	w.after(5*time.Second, w.showsStatus(statusReply))
	var task string
	w.then(func() { task = w.asks(1) })
	w.after(5*time.Second, w.showsStatus(""))
	w.then(func() { w.click(w.Posts()[0], alice, "Approve"); w.env.SignalWorkflow(engine.TurnChangedSignal, nil) })
	w.after(15*time.Second, w.showsStatus(statusReply))
	w.then(func() { w.answers(1, "A test fails.") })
	w.lives()
	require.NotEmpty(t, task)
	w.showsStatus("")()
}

// TestNoStatusWithoutARead takes the status away about a minute after the reads began to fail, and shows it again once
// one works. An outage that is shorter changes nothing.
func TestNoStatusWithoutARead(t *testing.T) {
	run := newWorld(t, fixing())
	run.begins()
	talk, e := newTalk(t, bot+"why is it red?")
	talk.after(0, func() { talk.deliver(e) })
	for _, tt := range []struct {
		w                    *world
		read, signal, status string
		end                  func()
	}{
		{run, "ReadRun", engine.RunChangedSignal, statusWorking + "Write the fix", run.close},
		{talk, "ReadTurns", engine.TurnChangedSignal, statusReply, func() { talk.answers(1, "A test fails.") }},
	} {
		w := tt.w
		reads := func(fault chattest.Fault) func() {
			return func() { w.Always(tt.read, fault); w.env.SignalWorkflow(tt.signal, "") }
		}
		w.after(10*time.Second, w.showsStatus(tt.status))
		w.then(reads(chattest.Unreadable))
		w.after(50*time.Second, w.showsStatus(tt.status))
		w.then(reads(chattest.Fault{}))
		w.after(2*time.Minute, w.showsStatus(tt.status))
		w.then(reads(chattest.Unreadable))
		var before []string
		w.after(70*time.Second, func() { w.showsStatus("")(); before = w.Statuses() })
		w.after(3*time.Hour, func() {
			require.Equal(t, before, w.Statuses(), "it stays away")
			w.Always(tt.read, chattest.Fault{})
		})
		w.after(slowRead+time.Minute, w.showsStatus(tt.status))
		w.then(tt.end)
		w.lives()
	}
}

// TestARefusedRead takes the status away at once, and the thread then reads as seldom as one where nothing happens.
func TestARefusedRead(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	reads := 0
	w.then(func() { w.Always("ReadRun", chattest.Refused); w.env.SignalWorkflow(engine.RunChangedSignal, "") })
	w.after(30*time.Second, func() { w.showsStatus("")(); reads = w.Calls("ReadRun") })
	w.after(24*time.Hour, func() {
		require.InDelta(t, 24*time.Hour/slowestRead, w.Calls("ReadRun")-reads, 5)
		w.Always("ReadRun", chattest.Fault{})
	})
	w.after(slowestRead+time.Minute, w.showsStatus(statusWorking+"Write the fix"))
	w.then(w.close)
	w.lives()
}

// TestTheStatusStays is set again every minute, because the chat service takes it away after two, and after a call
// that failed.
func TestTheStatusStays(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.after(10*time.Minute, func() {
		require.InDelta(t, 10, w.Calls("Status"), 2)
		w.Fail("Status", chattest.Unreadable, chattest.Limited(3*time.Minute))
	})
	w.after(10*time.Minute, func() { require.InDelta(t, 18, w.Calls("Status"), 2) })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{statusWorking + "Write the fix", ""}, w.Statuses())
}

// TestARefusedStatus isn't sent again until the text changes.
func TestARefusedStatus(t *testing.T) {
	w := newWorld(t, fixing())
	w.Always("Status", chattest.Refused)
	w.begins()
	w.after(time.Hour, func() {
		require.Equal(t, 1, w.Calls("Status"))
		w.Always("Status", chattest.Fault{})
		w.show(runs(issueToPR(), "review", clock(10, 0)))
	})
	w.after(time.Second, w.showsStatus(statusWorking+"Review the fix"))
	w.then(w.close)
	w.lives()
}

// TestTheStatusGoesWithoutAPost, which would take it away too.
func TestTheStatusGoesWithoutAPost(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		w.showsStatus(statusWorking + "Write the fix")()
		w.Always("Post", chattest.Refused)
		w.show(runs(ends(atWork(), "implement", engine.StatusSucceeded), "ci", clock(9, 0)))
	})
	w.after(time.Second, w.showsStatus(""))
	w.then(func() { w.Always("Post", chattest.Fault{}); w.close() })
	w.lives()
}

// TestAStuckStatus holds up no message, no answer and no end of the run. The thread takes the text away only after the
// stuck call, which would show it again.
func TestAStuckStatus(t *testing.T) {
	s := newService(t, 0)
	stuck := make(chan struct{})
	release := sync.OnceFunc(func() { close(stuck) })
	t.Cleanup(release)
	s.Always("Status", chattest.Fault{Hold: stuck})
	place := s.begin(fixing())
	s.eventually(func() bool { return s.Calls("Status") == 1 })
	s.say(place, "use a channel")
	s.eventually(func() bool { return len(s.Sent(s.id)) == 1 })
	s.close(place)
	s.eventually(func() bool { return strings.Contains(strings.Join(s.shown(place), "\n"), "I'm done.") })
	var open []*workflowpb.PendingActivityInfo
	s.eventually(func() bool {
		d, err := s.Client.DescribeWorkflow(t.Context(), place.ThreadID(), "")
		require.NoError(t, err)
		open = slices.DeleteFunc(d.RawResponse.PendingActivities, func(a *workflowpb.PendingActivityInfo) bool { return a.ActivityType.Name != "ShowStatus" })
		return slices.ContainsFunc(open, func(a *workflowpb.PendingActivityInfo) bool {
			return a.State == enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
		})
	})
	require.Len(t, open, 1)
	release()
	s.ends(place)
	require.Empty(t, s.StatusOf(place))
}

// TestAStatusLeavesOneTrace has spans of the first call and of the one that fails, and of none that only says the same
// again.
func TestAStatusLeavesOneTrace(t *testing.T) {
	rec, before := tracetest.NewSpanRecorder(), otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	const cause = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	w := newWorld(t, fixing())
	w.after(0, func() { w.env.SignalWorkflow(engine.RunChangedSignal, cause); w.hearsOfItsRun() })
	calls := func() (all []codes.Code) {
		for _, span := range rec.Ended() {
			if span.Name() == "chat thread status" {
				require.Equal(t, spanContext(cause).TraceID(), span.SpanContext().TraceID())
				all = append(all, span.Status().Code)
			}
		}
		return all
	}
	w.after(10*time.Minute, func() { require.Equal(t, []codes.Code{codes.Unset}, calls()); w.Fail("Status", chattest.Unreadable) })
	w.then(func() { require.Equal(t, []codes.Code{codes.Unset, codes.Error}, calls()) })
	w.then(w.close)
	w.lives()
}
