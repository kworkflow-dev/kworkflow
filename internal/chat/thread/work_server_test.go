package thread

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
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

func (s *service) workWords() (out []string) {
	for _, m := range s.works() {
		out = append(out, wordsOf(m))
	}
	return out
}

func (s *service) works() (out []chattest.Message) {
	for _, m := range s.Posts() {
		if strings.HasPrefix(m.Key, workKey) {
			out = append(out, m)
		}
	}
	return out
}

// TestAThreadShowsTheWorkOfAFullRun shows each stretch of work in a post, and puts the work that comes after a person's message below it, but for a call that runs through the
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
	e := s.say(place, "use a channel")
	time.Sleep(300 * time.Millisecond)
	ag.add(taskWorking, result("c2", false), says("Now the fix."), call("c3", "Edit", "m.go"))
	s.eventually(func() bool {
		all := s.works()
		return len(all) == 2 && toolsOf(all[0])[1].Mark == chat.Did
	})
	all := s.works()
	require.Equal(t, "work/ns/a/t1/0", all[0].Key)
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

// TestAStatusComesBackAfterAPost has the thread say what an agent does from the start, and again after each post of its
// work, which takes the text away. The status of a thread says it again only every minute, so the work does it.
func TestAStatusComesBackAfterAPost(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("posts: %q", s.workWords())
		}
	})
	run := fullRun(atWork())
	place := s.begin(run)
	s.show(place, run)
	s.eventually(func() bool { return s.StatusOf(place) != "" })
	for i := range 2 {
		ag.add(taskWorking, says(fmt.Sprint("Stretch ", i, ".")), call(fmt.Sprint("c", i), "Read", "a.go"), result(fmt.Sprint("c", i), false))
		word := fmt.Sprint("Stretch ", i, ".")
		require.Eventually(t, func() bool {
			return slices.ContainsFunc(s.works(), func(m chattest.Message) bool { return strings.Contains(wordsOf(m), word) })
		}, testutil.Scale(30*time.Second), 50*time.Millisecond)
		s.eventually(func() bool { return s.StatusOf(place) != "" })
	}
	require.Equal(t, "is working: Write the fix", s.StatusOf(place))
}

// TestAFinishedTaskIsNotShownAgain has the run read again after its agent ended and all its work shows. The next
// ShowWork knows how much of the task shows, so it changes no post.
func TestAFinishedTaskIsNotShownAgain(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	run := fullRun(atWork())
	place := s.begin(run)
	ag.add(taskDone, says("One."), call("c1", "Read", "a.go"), result("c1", false))
	s.show(place, run)
	s.eventually(func() bool { return len(s.works()) == 1 && toolsOf(s.works()[0])[0].Mark == chat.Did })
	time.Sleep(2 * time.Second)
	changes := s.Calls("Change")
	s.show(place, run)
	time.Sleep(3 * time.Second)
	require.Equal(t, changes, s.Calls("Change"))
	require.Len(t, s.works(), 1)
}

// TestShowWorkKeepsItsStateBetweenLooks has an agent work for a few seconds, with a look every 50 ms. Each look reads
// the thread only when it follows one that died, and none does.
func TestShowWorkKeepsItsStateBetweenLooks(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	run := fullRun(atWork())
	place := s.begin(run)
	ag.add(taskWorking, says("One."), call("c1", "Read", "a.go"))
	s.show(place, run)
	s.eventually(func() bool { return len(s.works()) == 1 })
	reads := s.Calls("ReadThread")
	time.Sleep(3 * time.Second)
	require.Equal(t, reads, s.Calls("ReadThread"))
}

// TestTheNextStepsWorkDoesNotWaitForTheLastLook has the chat service limit every change while a step ends. The last look
// of that step goes on, and the work of the next step shows at once, not after the look gives up.
func TestTheNextStepsWorkDoesNotWaitForTheLastLook(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking, step: "plan"}
	s := workService(t, ag)
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskWorking, says("Plan."), call("c1", "Read", "a"))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 1 })
	s.Always("Change", chattest.Limited(time.Minute))
	ag.add(taskDone, result("c1", false))
	asked := moves(planning, "plan", planned, "approve_plan")
	asked.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	s.show(place, asked)
	s.eventually(func() bool {
		return slices.ContainsFunc(s.Posts(), func(m chattest.Message) bool { return m.Key == taskKey+gateTask(1) })
	})
	ag.mu.Lock()
	ag.step, ag.ids, ag.state, ag.items = "implement", []string{"t2"}, taskWorking, []item{says("Coding."), call("d1", "Edit", "b")}
	ag.mu.Unlock()
	s.show(place, fullRun(atWork()))
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(s.works(), func(m chattest.Message) bool { return m.Key == "work/ns/a/t2/0" })
	}, testutil.Scale(20*time.Second), 100*time.Millisecond)
}

// TestAThreadThatContinuesAsNewPostsNoWorkAgain has a thread continue as new after three posts about an agent's work,
// which leaves its next ShowWork knowing nothing of them. It goes on with the newest post, and the next stretch gets the
// post after it.
func TestAThreadThatContinuesAsNewPostsNoWorkAgain(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := newIdleService(t, 80)
	s.tasks, s.readTask, s.pace = ag.tasks, ag.read, Pace{Read: time.Second, Change: 50 * time.Millisecond, Post: 100 * time.Millisecond}
	t.Cleanup(s.work())
	run := fullRun(atWork())
	place := s.begin(run)
	first := s.runID(place)
	stretch := func(i int) {
		ag.add(taskWorking, says(fmt.Sprint("Stretch ", i, ".")), call(fmt.Sprint("c", i), "Read", "a.go"), result(fmt.Sprint("c", i), false))
	}
	for i := range 3 {
		stretch(i)
		if i == 0 {
			s.show(place, run)
		}
		s.eventually(func() bool { return len(s.works()) == i+1 })
	}
	for i := 0; i < 100 && s.runID(place) == first; i++ {
		s.show(place, run)
		time.Sleep(130 * time.Millisecond)
	}
	require.NotEqual(t, first, s.runID(place), "the thread continued as new")
	stretch(3)
	s.eventually(func() bool { return len(s.works()) == 4 })
	time.Sleep(5 * time.Second)
	var keys []string
	for _, m := range s.works() {
		keys = append(keys, m.Key)
	}
	require.Equal(t, []string{"work/ns/a/t1/0", "work/ns/a/t1/2", "work/ns/a/t1/4", "work/ns/a/t1/6"}, keys)
}

// asking is run at its approval.
func asking(run inbox.RunDetail) inbox.RunDetail {
	next := moves(run, "plan", planned, "approve_plan")
	next.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	return next
}

func (s *service) asked() bool {
	return slices.ContainsFunc(s.Posts(), func(m chattest.Message) bool { return m.Key == taskKey+gateTask(1) })
}

// TestTheQuestionComesAfterTheLastWork has the last stretch of an agent and the run's question come together. The
// stretch comes first.
func TestTheQuestionComesAfterTheLastWork(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking, step: "plan"}
	s := workService(t, ag)
	s.pace = Pace{Read: 5 * time.Second, Change: time.Second, Post: 2 * time.Second}
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskWorking, says("First."), call("c1", "Read", "a"), result("c1", false))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 1 })
	time.Sleep(3 * time.Second)
	ag.add(taskDone, says("Last stretch."), call("c2", "Edit", "b"), result("c2", false), says("answer"))
	s.show(place, asking(planning))
	s.eventually(func() bool { return s.asked() && len(s.works()) == 2 })
	works := s.works()
	var question string
	for _, m := range s.Posts() {
		if m.Key == taskKey+gateTask(1) {
			question = m.ID
		}
	}
	require.Less(t, works[1].ID, question, "the last work comes above the question")
}

// TestAStatusIsTakenAwayAfterTheLastLook has a post of the work reach the chat service after the run asked its question.
// It says that the agent works, and the thread says that it doesn't.
func TestAStatusIsTakenAwayAfterTheLastLook(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking, step: "plan"}
	s := workService(t, ag)
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	hold := make(chan struct{})
	s.Fail("Post", chattest.Fault{Hold: hold})
	ag.add(taskWorking, says("Plan."), call("c1", "Read", "a"))
	s.show(place, planning)
	time.Sleep(time.Second)
	s.show(place, asking(planning))
	s.eventually(s.asked)
	ag.add(taskDone, result("c1", false))
	close(hold)
	s.eventually(func() bool { return len(s.works()) == 1 })
	require.Eventually(t, func() bool { return len(s.Statuses()) > 2 && s.StatusOf(place) == "" }, testutil.Scale(20*time.Second), 50*time.Millisecond, "%q", s.Statuses())
	time.Sleep(time.Second)
	require.Empty(t, s.StatusOf(place))
}

// TestAgentsThatEndTogetherShowAll has three agents end together with a last stretch each while the next step begins. All
// three stretches show, and the next step's work shows at once.
func TestAgentsThatEndTogetherShowAll(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking, step: "plan", ids: []string{"t1", "t2", "t3"}}
	next := &agent{state: taskWorking, items: []item{says("Coding."), call("d1", "Edit", "b")}}
	s := newIdleService(t, 0)
	s.pace, s.tasks = workPace, ag.tasks
	s.readTask = func(ctx context.Context, task engine.AgentTask) (*kagent.Task, error) {
		if task.ID == "n1" {
			return next.read(ctx, task)
		}
		return ag.read(ctx, task)
	}
	t.Cleanup(s.work())
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskWorking, says("First."), call("c1", "Read", "a"), result("c1", false))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 3 })
	time.Sleep(workPace.Post + 100*time.Millisecond)
	ag.add(taskDone, says("Last."), call("c2", "Edit", "b"), result("c2", false), says("answer"))
	ag.mu.Lock()
	ag.step, ag.ids = "implement", []string{"n1"}
	ag.mu.Unlock()
	s.show(place, fullRun(atWork()))
	s.eventually(func() bool {
		last := 0
		for _, m := range s.works() {
			if strings.Contains(wordsOf(m), "Last.") {
				last++
			}
		}
		return last == 3 && slices.ContainsFunc(s.works(), func(m chattest.Message) bool { return m.Key == "work/ns/a/n1/0" })
	})
}

// TestAnAgentStillShowsAfterTheHold has the step end while the agent still works. The posts wait for its last look no
// longer than the hold, and its later work still shows, below the question.
func TestAnAgentStillShowsAfterTheHold(t *testing.T) {
	if testing.Short() {
		t.Skip("waits past the hold of the posts")
	}
	t.Parallel()
	ag := &agent{state: taskWorking, step: "plan"}
	s := workService(t, ag)
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskWorking, says("First."), call("c1", "Read", "a"), result("c1", false))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 1 })
	s.show(place, asking(planning))
	s.eventually(s.asked)
	time.Sleep(lastLookFor + 2*time.Second)
	ag.add(taskWorking, says("Late."), call("c2", "Read", "b"), result("c2", false))
	s.eventually(func() bool {
		return slices.ContainsFunc(s.works(), func(m chattest.Message) bool { return strings.Contains(wordsOf(m), "Late.") })
	})
}

// TestAShownRunIsNotReadAgain has an agent end and its work show. The thread then reads nothing more of it while the run
// stays in the same step.
func TestAShownRunIsNotReadAgain(t *testing.T) {
	if testing.Short() {
		t.Skip("waits to see that nothing more happens")
	}
	t.Parallel()
	ag := &agent{state: taskDone, step: "plan"}
	s := workService(t, ag)
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskDone, says("All."), call("c1", "Read", "a"), result("c1", false), says("answer"))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 1 })
	time.Sleep(2 * time.Second)
	reads := ag.reads.Load()
	time.Sleep(4 * time.Second)
	require.Equal(t, reads, ag.reads.Load())
}
