package thread

import (
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestTheOpenerRepeatsTheRunOnTheDevServer to a thread that has heard of it, which reads the run again. An
// opener that continued as new does so, because the signals of that moment are lost.
func TestTheOpenerRepeatsTheRunOnTheDevServer(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(fixing())
	s.eventually(func() bool { return s.Calls("ReadRun") >= 3 })
	run := moves(fixing(), "implement", fixed, "review")
	run.ID = s.id
	s.SetRun(run)
	// The first ID is taken, and nobody waits a day for that opener to continue.
	again, err := s.Client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.OpenerID(s.id) + "-again", TaskQueue: s.Queue}, OpenerName, Opening{Run: s.id, Place: place})
	require.NoError(t, err)
	s.eventually(func() bool { return len(s.Posts()) == 2 })
	s.close(place)
	s.ends(place)
	// The opener may have seen the end of the run by now, and ended too.
	_ = s.Client.TerminateWorkflow(t.Context(), again.GetID(), "", "the test is over")
}

// TestAStopWhileTheThreadContinues gets its question at once, though a message to the run hangs and the thread
// waits for that before it continues as new. A status whose read of the run hangs doesn't hold it up either.
func TestAStopWhileTheThreadContinues(t *testing.T) {
	t.Parallel()
	s := newService(t, 40)
	place := s.begin(fixing())
	s.eventually(func() bool { return s.Calls("ReadRun") >= 2 })
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	s.Fail("MessageRun", chattest.Fault{Hold: hold})
	s.say(place, "use a channel")
	s.eventually(func() bool { return s.Calls("MessageRun") == 1 })
	s.Fail("ReadRun", chattest.Fault{Hold: hold})
	reads := s.Calls("ReadRun")
	s.say(place, "status")
	s.eventually(func() bool { return s.Calls("ReadRun") == reads+1 })
	s.say(place, "stop")
	s.eventually(func() bool { return slices.Contains(s.told(alice), askStop+"\n[Stop]") })
	require.Len(t, s.told(alice), 1, "the status waits for its read")
	release()
	s.eventually(func() bool { return len(s.told(alice)) == 2 && s.answered() == 1 })
	s.close(place)
	s.ends(place)
}

// TestAStartThatWaitsOnTheDevServer records what no other history has: a start that is tried again, the line
// that says so, a status, a stop, and a thread that continues as new. It takes over two minutes, so it runs
// only when KW_E2E_RECORD_DIR is set.
func TestAStartThatWaitsOnTheDevServer(t *testing.T) {
	t.Parallel()
	if os.Getenv("KW_E2E_RECORD_DIR") == "" {
		t.Skip("it takes over two minutes, and only its history is of use")
	}
	s := newIdleService(t, 115)
	s.Offer(offers...)
	t.Cleanup(s.work())
	// An activity doesn't wait for longer than it may take, so each try ends at once.
	s.Always("StartRun", chattest.Limited(10*time.Minute))
	e := s.write(s.channel, alice, bot+"fix issue 78")
	first := s.runID(e.Place)
	waits := func(what string, is func() bool) {
		t.Helper()
		require.Eventually(t, is, 5*time.Minute, 50*time.Millisecond, what)
	}
	waits("the line", func() bool { return len(s.shown(e.Place)) == 1 && s.Calls("StartRun") == 2 })
	s.Always("StartRun", chattest.Fault{})
	waits("the start", func() bool { return len(s.Started()) == 1 && len(s.shown(e.Place)) == 2 })
	run := s.Started()[0]
	s.write(e.Place, bob, "status")
	waits("the status", func() bool { return len(s.told(bob)) == 1 })
	s.write(e.Place, bob, "stop")
	waits("the question", func() bool { return len(s.told(bob)) == 2 })
	s.write(e.Place, bob, "use a channel")
	waits("the next execution", func() bool { return s.runID(e.Place) != first && len(s.Sent(run)) == 1 })
	s.stop(e.Place, run)
	require.Equal(t, 1, strings.Count(strings.Join(s.shown(e.Place), "\n"), late))
	s.recordRun(e.Place.ThreadID(), first, "chat_waiting_thread_v1")
}
