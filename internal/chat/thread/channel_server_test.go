package thread

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// asksForAChannel has alice ask for a run whose Workflow wants a channel of its own, and returns where she asked and
// the channel that the fake bridge opens for the run.
func (s *service) asksForAChannel() (home, at chat.Place, run string) {
	s.t.Helper()
	s.Starts = func(r *inbox.RunDetail) { r.Place, r.Thread = ir.PlaceChannel, "asked" }
	e := s.write(s.channel, alice, bot+"Please fix issue #78.")
	s.eventually(func() bool { return len(s.Started()) == 1 })
	run = s.Started()[0]
	at = chat.Place{Service: e.Place.Service, Workspace: e.Place.Workspace, Channel: "C" + run, Thread: "C" + run, Home: chat.Home{Channel: e.Place.Channel, Message: e.Place.Thread}}
	s.t.Cleanup(func() { _ = s.Client.TerminateWorkflow(context.Background(), at.ThreadID(), "", "the test is over") })
	return e.Place, at, run
}

// TestARunInAChannelOfItsOwn shows the run in its channel. The thread where alice asked links there, points whoever
// writes there to it, and tells how the run ended. The channel's question mentions alice. Two workers share the work,
// and each post goes out once.
func TestARunInAChannelOfItsOwn(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	t.Cleanup(s.work())
	home, at, run := s.asksForAChannel()
	link := "I'm working on this in <#" + at.Channel + ">."
	s.eventually(func() bool { return slices.Equal(s.shown(home), []string{link}) })
	s.eventually(func() bool { return len(s.shown(at)) == 1 })
	require.Contains(t, s.shown(at)[0], "Run ID: {c:"+run+"}", "the channel shows the run")

	s.write(home, bob, "how far is it?")
	s.eventually(func() bool { return len(s.told(bob)) == 1 })
	require.Equal(t, []string{link + " Write to me there."}, s.told(bob))

	r := s.Run(run)
	r.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
	s.SetRun(r)
	require.NoError(t, s.Client.SignalWorkflow(t.Context(), engine.OpenerID(run), "", engine.RunChangedSignal, nil))
	s.eventually(func() bool { return len(s.shown(at)) == 2 })
	require.True(t, strings.HasPrefix(s.shown(at)[1], "<@UALICE>\n"), s.shown(at)[1])

	s.stop(home, run)
	s.ends(at)
	shown := s.shown(home)
	require.Len(t, shown, 2)
	require.Equal(t, link, shown[0])
	require.Contains(t, shown[1], "I'm done")
	require.Empty(t, s.Sent(run), "bob wrote where the run doesn't show")
	require.Equal(t, 1, s.Calls("OpenChannel"))
	s.record(home.ThreadID(), "chat_channel_home_v1")
	s.record(at.ThreadID(), "chat_channel_thread_v1")
	s.record(engine.OpenerID(run), "chat_channel_opener_v1")
}

// TestAMessageWhileTheChannelOpens has bob write where alice asked while the bridge opens the channel. After the
// move he hears where to write, and after the fallback his message reaches the run.
func TestAMessageWhileTheChannelOpens(t *testing.T) {
	t.Parallel()
	for name, refused := range map[string]bool{"opened": false, "refused": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newAskService(t)
			hold := make(chan struct{})
			fault := chattest.Fault{Hold: hold}
			if refused {
				fault.Result = chat.Result{Outcome: chat.Refused, Reason: chat.Access}
			}
			s.Fail("OpenChannel", fault)
			home, at, run := s.asksForAChannel()
			s.eventually(func() bool { return slices.Equal(s.shown(home), []string{opening}) })
			s.write(home, bob, "how far is it?")
			require.Never(t, func() bool { return len(s.Sent(run)) > 0 }, time.Second, 20*time.Millisecond, "nobody knows yet where the run shows")
			close(hold)
			if refused {
				s.eventually(func() bool { return len(s.Sent(run)) == 1 })
				require.Contains(t, s.shown(home)[0], "~ "+fellBack)
				require.Empty(t, s.shown(at))
				return
			}
			s.eventually(func() bool { return len(s.told(bob)) == 1 })
			require.Equal(t, []string{"I'm working on this in <#" + at.Channel + ">. Write to me there."}, s.told(bob))
			require.Empty(t, s.Sent(run))
		})
	}
}

// TestAMessageBeforeTheWorkflowLoads has bob write where alice asked while the run hasn't loaded its Workflow, which
// says where the run shows. The message waits for that, and for no more than the opener's next read after it.
func TestAMessageBeforeTheWorkflowLoads(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	s.Starts = func(r *inbox.RunDetail) { r.Start, r.Thread, r.Workflow = time.Now(), "asked", "" }
	e := s.write(s.channel, alice, bot+"Please fix issue #78.")
	s.eventually(func() bool { return len(s.Started()) == 1 })
	run := s.Started()[0]
	s.write(e.Place, bob, "how far is it?")
	require.Never(t, func() bool { return len(s.Sent(run)) > 0 }, time.Second, 20*time.Millisecond, "the run may still want a channel")
	r := s.Run(run)
	r.Steps, r.Workflow = fixing().Steps, "fix"
	s.SetRun(r)
	loaded := time.Now()
	s.eventually(func() bool { return len(s.Sent(run)) == 1 })
	t.Logf("the message waited %v after the run loaded, without a signal", time.Since(loaded))
	require.Less(t, time.Since(loaded), testutil.Scale(10*time.Second))
}

// TestACardStartsARunInAChannel has alice start the run with a card's button. The thread holds bob's message while
// the channel opens, as it does after a mention.
func TestACardStartsARunInAChannel(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	hold := make(chan struct{})
	s.Fail("OpenChannel", chattest.Fault{Hold: hold})
	s.Starts = func(r *inbox.RunDetail) { r.Place, r.Thread = ir.PlaceChannel, "asked" }
	e := s.write(s.channel, alice, bot+"can you fix issue 78?")
	s.press(s.card(e.Place), alice, "Start")
	s.eventually(func() bool { return len(s.Started()) == 1 })
	run := s.Started()[0]
	at := "C" + run
	s.t.Cleanup(func() {
		_ = s.Client.TerminateWorkflow(context.Background(), "chat/"+e.Place.Service+"/"+e.Place.Workspace+"/"+at+"/"+at, "", "the test is over")
	})
	s.write(e.Place, bob, "how far is it?")
	require.Never(t, func() bool { return len(s.Sent(run)) > 0 }, time.Second, 20*time.Millisecond, "nobody knows yet where the run shows")
	close(hold)
	s.eventually(func() bool { return len(s.told(bob)) == 1 })
	require.Equal(t, []string{"I'm working on this in <#" + at + ">. Write to me there."}, s.told(bob))
}

// TestTheFirstMessageWhileReadsFail has the inbox fail the first reads of an asked run. The thread says that the run
// started once a read works, whatever the opener does meanwhile.
func TestTheFirstMessageWhileReadsFail(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	later := chattest.Fault{Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}}
	s.Fail("ReadRun", later, later, later)
	began := time.Now()
	e := s.write(s.channel, alice, bot+"Please fix issue #78.")
	s.eventually(func() bool { return len(s.shown(e.Place)) == 1 })
	t.Logf("the first message came %v after the ask", time.Since(began))
	require.Less(t, time.Since(began), testutil.Scale(10*time.Second), "main took 3.1 s")
}

// TestTheFirstMessageAtOnce measures how soon the thread says that an asked run started.
func TestTheFirstMessageAtOnce(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	began := time.Now()
	e := s.write(s.channel, alice, bot+"Please fix issue #78.")
	s.eventually(func() bool { return len(s.shown(e.Place)) == 1 })
	t.Logf("the first message came %v after the ask", time.Since(began))
	require.Less(t, time.Since(began), testutil.Scale(2*time.Second), "main took 0.1 s")
}

// TestAnArchiveStartsNoThread: an archive of a channel whose thread isn't there, or ended, starts no thread.
func TestAnArchiveStartsNoThread(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	at := chat.Place{Service: "fake", Workspace: "T1", Channel: "C" + s.Queue, Thread: "C" + s.Queue, Home: chat.Home{Channel: "C1", Message: "1.1"}}
	archive := func(p chat.Place) {
		require.NoError(t, s.Deliver(t.Context(), chat.Event{Kind: chat.Closed, Place: p, Message: chat.Message{ID: "1798736139.767139", At: time.Now()}}))
	}
	archive(at)
	_, err := s.Client.DescribeWorkflow(t.Context(), at.ThreadID(), "")
	require.ErrorContains(t, err, "not found")

	ended := s.begin(fixing())
	s.close(ended)
	s.ends(ended)
	before, err := s.Client.DescribeWorkflow(t.Context(), ended.ThreadID(), "")
	require.NoError(t, err)
	archive(ended)
	after, err := s.Client.DescribeWorkflow(t.Context(), ended.ThreadID(), "")
	require.NoError(t, err)
	require.Equal(t, before.WorkflowExecution.RunID, after.WorkflowExecution.RunID, "no new execution")
}
