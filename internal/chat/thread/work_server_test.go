package thread

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// fullRun is run with the thread showing the work, while the agent of its current step works on the task t1.
func fullRun(run inbox.RunDetail) inbox.RunDetail {
	run.Detail = ir.DetailFull
	if now := run.Current(); now != nil && now.Agents > 0 {
		run.Steps = slices.Clone(run.Steps)
		for i := range run.Steps {
			if run.Steps[i].Name == now.Name {
				run.Steps[i].ToolCalls = &engine.ToolCalls{Count: 1, Tasks: []engine.AgentTask{{Namespace: "n", Agent: "a", ID: "t1"}}}
			}
		}
	}
	return run
}

// workService is a thread on the dev server whose agent is ag.
func workService(t *testing.T, ag *agent) *service {
	t.Helper()
	s := newIdleService(t, 0)
	s.readTask, s.pace = ag.read, Pace{Read: 50 * time.Millisecond, Change: 50 * time.Millisecond, Post: 200 * time.Millisecond}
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
// would take, and puts the work that comes after a person's message below it. Its history has no words of the agent. A
// run without conversation.detail full shows none of it and doesn't read the agent.
func TestAThreadShowsTheWorkOfAFullRun(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	run := fullRun(atWork())
	place := s.begin(run)
	ag.add(taskWorking, says("I'll start with the SECRETWORDS."), call("c1", "Read", "a.go"), result("c1", false), call("c2", "Bash", "go test"))
	s.show(place, run)
	s.eventually(func() bool { return len(s.works()) == 1 })
	require.Equal(t, "", s.StatusOf(place), "the work shows what the agent does")
	e := s.say(place, "use a channel")
	ag.add(taskWorking, result("c2", false), says("Now the fix."), call("c3", "Edit", "m.go"))
	s.eventually(func() bool { return len(s.works()) >= 2 })
	all := s.works()
	require.Equal(t, "work/t1/0", all[0].Key)
	require.Less(t, all[0].ID, e.Message.ID, "the first post stays above the message")
	for _, m := range all[1:] {
		require.Greater(t, m.ID, e.Message.ID, "what comes after a person's message goes below it: %s", m.Key)
	}
	s.close(place)
	s.ends(place)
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
	s.readTask, s.pace = ag.read, Pace{Read: 50 * time.Millisecond, Change: 50 * time.Millisecond, Post: 200 * time.Millisecond}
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
		return len(all) > 0 && toolsOf(all[len(all)-1])[len(toolsOf(all[len(all)-1]))-1].Mark == chat.Did && toolsOf(all[len(all)-1])[len(toolsOf(all[len(all)-1]))-1].Input == "c.go"
	})
	seen := map[string]bool{}
	for _, m := range s.works() {
		require.False(t, seen[m.Key], "no post twice: %s", m.Key)
		seen[m.Key] = true
	}
	s.close(place)
	s.ends(place)
}

// TestAnApprovalIsNotHeldUp has the agent of a step end while kagent hangs on a read. The approval that follows is posted
// soon after the last look of the work, which a hung read can delay by stopBy only.
func TestAnApprovalIsNotHeldUp(t *testing.T) {
	t.Parallel()
	ag := &agent{state: taskWorking}
	s := workService(t, ag)
	planning := fullRun(runs(pushing(), "plan", clock(9, 0)))
	place := s.begin(planning)
	ag.add(taskWorking, says("Thinking."), call("c1", "Read", "a.go"), result("c1", false), call("c2", "Read", "b.go"))
	s.show(place, planning)
	s.eventually(func() bool { return len(s.works()) == 1 })
	ag.mu.Lock()
	ag.hold = make(chan struct{})
	ag.mu.Unlock()
	asked := moves(planning, "plan", planned, "approve_plan")
	asked.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	s.show(place, asked)
	began := time.Now()
	s.eventually(func() bool {
		return slices.ContainsFunc(s.Posts(), func(m chattest.Message) bool { return m.Key == taskKey+gateTask(1) })
	})
	require.Less(t, time.Since(began), stopBy+heartbeatFor+3*time.Second)
}
