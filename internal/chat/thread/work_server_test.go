package thread

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// fullRun is run with the thread showing the work.
func fullRun(run inbox.RunDetail) inbox.RunDetail {
	run.Detail = ir.DetailFull
	return run
}

var workPace = Pace{Read: 50 * time.Millisecond, Change: 50 * time.Millisecond, Post: 200 * time.Millisecond}

// workService is a thread on the dev server whose agent is ag.
func workService(t *testing.T, ag *agent) *service {
	t.Helper()
	s := newIdleService(t, 0)
	s.tasks, s.readTask, s.pace = ag.tasks, ag.read, workPace
	t.Cleanup(s.work())
	return s
}

func (s *service) works() (out []chattest.Message) {
	for _, m := range s.Posts() {
		if strings.HasPrefix(m.Key, workKey) {
			out = append(out, m)
		}
	}
	return out
}

// TestAThreadShowsTheWorkOfAFullRun shows each stretch of work in a post, takes the status text away that each post
// would take, and puts the work that comes after a person's message below it, but for a call that runs through the
// message, which ends in its own post. Its history has no words of the agent. It records the history that
// TestReplayRecordedThreads replays when KW_E2E_RECORD_DIR is set.
func TestAThreadShowsTheWorkOfAFullRun(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	run := fullRun(atWork())
	place := s.begin(run)
	ag.add(taskWorking, says("I'll start with the SECRETWORDS."), call("c1", "Read", "a.go"), result("c1", false), call("c2", "Bash", "go test"))
	s.show(place, run)
	s.eventually(func() bool { return len(s.works()) == 1 })
	require.Zero(t, s.Calls("Status"), "the work shows what the agent does, so no status line comes")
	e := s.say(place, "use a channel")
	time.Sleep(300 * time.Millisecond)
	ag.add(taskWorking, result("c2", false), says("Now the fix."), call("c3", "Edit", "m.go"))
	s.eventually(func() bool {
		all := s.works()
		return len(all) == 2 && toolsOf(all[0])[1].Mark == chat.Did
	})
	all := s.works()
	require.Equal(t, "work/t1/0", all[0].Key)
	require.Less(t, all[0].ID, e.Message.ID, "the call that ran through the message ends above it")
	require.Greater(t, all[1].ID, e.Message.ID, "what comes after a person's message goes below it")
	s.close(place)
	s.ends(place)
	s.record(place.ThreadID(), "chat_work_thread_v1")
	iter := s.Client.GetWorkflowHistory(t.Context(), place.ThreadID(), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	events := 0
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(t, err)
		raw, _ := json.Marshal(event)
		require.NotContains(t, string(raw), "SECRETWORDS")
		events++
	}
	require.Less(t, events, 200)
}

// TestAShortRunShowsNoWork reads no agent and posts nothing about its work.
func TestAShortRunShowsNoWork(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	run := atWork()
	run.Detail = ""
	place := s.begin(run)
	ag.add(taskWorking, says("Words."), call("c1", "Read", "a.go"))
	s.show(place, run)
	time.Sleep(2 * time.Second)
	require.Empty(t, s.works())
	require.Zero(t, ag.reads.Load())
}

// TestAWorkerThatStopsDuringTheWork has a new worker take over, which goes on with the posts that the first made and
// posts none twice.
func TestAWorkerThatStopsDuringTheWork(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := newIdleService(t, 0)
	s.tasks, s.readTask, s.pace = ag.tasks, ag.read, workPace
	stop := s.work()
	run := fullRun(atWork())
	place := s.begin(run)
	ag.add(taskWorking, says("First."), call("c1", "Read", "a.go"), result("c1", false), call("c2", "Read", "b.go"))
	s.show(place, run)
	s.eventually(func() bool { return len(s.works()) == 1 })
	stop()
	t.Cleanup(s.work())
	time.Sleep(300 * time.Millisecond)
	ag.add(taskWorking, result("c2", false), call("c3", "Read", "c.go"), result("c3", false))
	s.eventually(func() bool {
		all := s.works()
		last := toolsOf(all[len(all)-1])
		return last[len(last)-1].Mark == chat.Did && last[len(last)-1].Input == "c.go"
	})
	seen := map[string]bool{}
	for _, m := range s.works() {
		require.False(t, seen[m.Key], "no post twice: %s", m.Key)
		seen[m.Key] = true
	}
	s.close(place)
	s.ends(place)
}

// asksWhileLooking has the agent of a step end while a look at its task hangs until release, and the step after it ask
// for an approval, and says how long that approval waited.
func asksWhileLooking(t *testing.T, options worker.Options, release func(ag *agent, hold chan struct{})) time.Duration {
	t.Helper()
	ag := &agent{state: taskWorking, step: "plan"}
	s := newIdleService(t, 0)
	s.tasks, s.readTask, s.pace = ag.tasks, ag.read, workPace
	t.Cleanup(s.workWith(options))
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskWorking, says("Thinking."), call("c1", "Read", "a.go"), result("c1", false), call("c2", "Read", "b.go"))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 1 })
	hold := make(chan struct{})
	ag.mu.Lock()
	ag.hold = hold
	ag.mu.Unlock()
	time.Sleep(200 * time.Millisecond)
	asked := moves(planning, "plan", planned, "approve_plan")
	asked.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	s.show(place, asked)
	began := time.Now()
	go release(ag, hold)
	s.eventually(func() bool {
		return slices.ContainsFunc(s.Posts(), func(m chattest.Message) bool { return m.Key == taskKey+gateTask(1) })
	})
	return time.Since(began)
}

// TestAnApprovalIsNotHeldUp has the agent of a step end while kagent hangs on a read, on a worker with one slot for
// activities. The approval that follows comes after the hung look gives up and the posts stop waiting for it, and not
// much later.
func TestAnApprovalIsNotHeldUp(t *testing.T) {
	t.Parallel()
	waited := asksWhileLooking(t, worker.Options{MaxConcurrentActivityExecutionSize: 1}, func(*agent, chan struct{}) {})
	require.Less(t, waited, lookFor+lastLookFor/2)
}

// TestThePostsWaitForTheLastLook has the last look at an agent's work in flight when the run asks for an approval, and
// the post wait for it.
func TestThePostsWaitForTheLastLook(t *testing.T) {
	t.Parallel()
	waited := asksWhileLooking(t, worker.Options{}, func(ag *agent, hold chan struct{}) {
		time.Sleep(2 * time.Second)
		ag.add(taskDone, result("c2", false))
		close(hold)
	})
	require.GreaterOrEqual(t, waited, time.Second, "the approval waited for the look")
	require.Less(t, waited, lastLookFor)
}

// TestAStoppingWorkerEndsAtOnce stops a worker that shows an agent's work, with the stop timeout of the product.
func TestAStoppingWorkerEndsAtOnce(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := newIdleService(t, 0)
	s.tasks, s.readTask, s.pace = ag.tasks, ag.read, workPace
	w := testutil.Worker(s.Client, s.Queue, worker.Options{WorkerStopTimeout: engine.WorkerStopTimeout})
	Register(w, &Activities{Bridges: map[string]*chat.Client{"fake": s.Serve(s.t)}, Threads: s.Threads, Tasks: s.tasks, ReadTask: s.readTask, Pace: s.pace, Retention: s.retention})
	require.NoError(t, w.Start())
	run := fullRun(atWork())
	place := s.begin(run)
	ag.add(taskWorking, says("First."), call("c1", "Read", "a.go"))
	s.show(place, run)
	s.eventually(func() bool { return len(s.works()) == 1 })
	began := time.Now()
	w.Stop()
	require.Less(t, time.Since(began), 5*time.Second)
}
