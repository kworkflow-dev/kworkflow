package engine_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// listens is an opener or a thread that only takes signals.
func listens(ctx workflow.Context, _ any) error { return workflow.Sleep(ctx, time.Hour) }

func (c liveTemporal) terminates(id string) {
	c.t.Cleanup(func() { _ = c.TerminateWorkflow(context.Background(), id, "", "the test is over") })
}

// signals are the arguments of the signals called name that id got.
func (c liveTemporal) signals(id, name string) []string {
	c.t.Helper()
	var out []string
	for _, e := range c.history(id).Events {
		if s := e.GetWorkflowExecutionSignaledEventAttributes(); s.GetSignalName() == name {
			var arg string
			require.NoError(c.t, engine.DataConverter().FromPayloads(s.Input, &arg))
			out = append(out, arg)
		}
	}
	return out
}

func (c liveTemporal) eventsOf(id string, kind enumspb.EventType) int {
	n := 0
	for _, e := range c.history(id).Events {
		if e.EventType == kind {
			n++
		}
	}
	return n
}

// chatLab is a lab with chat threads, whose agent works until ready says so.
func chatLab(t *testing.T, ready *atomic.Bool, defs ...ir.Definition) *callLab {
	l := newCallLab(t, until(ready), defs...)
	l.chat, l.opener = true, listens
	return l
}

// TestARunTellsItsThreadThatItEnded has the last signal at Temporal before the run closes, however it ends.
func TestARunTellsItsThreadThatItEnded(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		stages []fakea2a.Stage
		cancel bool
		want   enumspb.WorkflowExecutionStatus
	}{
		"done":      {stages: succeeds(0), want: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED},
		"failed":    {stages: []fakea2a.Stage{{State: failed}}, want: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED},
		"cancelled": {stages: hangs(0), cancel: true, want: enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED},
	} {
		t.Run(name, func(t *testing.T) {
			l := newCallLab(t, always(tt.stages...))
			l.chat, l.opener = true, listens
			l.worker()
			run := l.start(definition(agentStep("work", "PR 1")), nil)
			l.terminates(engine.OpenerID(run.GetID()))
			if tt.cancel {
				eventually(t, "the agent's work", func() bool { return len(l.fake.Opens()) == 1 })
				l.cancel(run.GetID())
			}
			_ = run.Get(t.Context(), nil)
			require.Equal(t, tt.want, l.status(run.GetID()))
			l.replay(run.GetID())
			events := l.history(run.GetID()).Events
			told, work := 0, 0
			for i, e := range events {
				switch e.EventType {
				case enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED:
					told = i
				case enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED:
					work = i
				}
			}
			require.Greater(t, told, work, "nothing told the thread of the end")
			require.True(t, l.running(engine.OpenerID(run.GetID())), "the opener outlives the run")
			if name == "done" {
				l.record(run.GetID(), "run_with_a_thread_v1")
			}
		})
	}
}

// TestAChatOutageChangesNothingInARun has no opener that works, one that somebody else started before the run
// did, and one that ended, which the run tells no more.
func TestAChatOutageChangesNothingInARun(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		opener func(workflow.Context, any) error
		first  bool
		told   func(told, lost int) bool
	}{
		"no opener works": {told: func(told, _ int) bool { return told > 0 }},
		"it was there":    {opener: listens, first: true, told: func(told, _ int) bool { return told > 0 }},
		"it ended":        {opener: func(workflow.Context, any) error { return nil }, first: true, told: func(told, lost int) bool { return told == 0 && lost == 1 }},
	} {
		t.Run(name, func(t *testing.T) {
			l := newCallLab(t, succeeds)
			l.chat, l.opener = true, tt.opener
			l.worker()
			id := "run/ns/wf/" + l.queue
			opener := engine.OpenerID(id)
			l.terminates(opener)
			if tt.first {
				first, err := l.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: opener, TaskQueue: l.queue}, engine.OpenerWorkflowName, nil)
				require.NoError(t, err)
				if name == "it ended" {
					require.NoError(t, first.Get(t.Context(), nil))
				}
			}
			def := definition(agentStep("a", "PR 1"), agentStep("b", "PR 2"))
			run, err := l.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: l.queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
			require.NoError(t, err)
			require.EqualValues(t, "succeeded", l.result(run).Steps["b"].Status)
			told, lost := l.eventsOf(id, enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED), l.eventsOf(id, enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED)
			require.True(t, tt.told(told, lost), "%d signals got there, and %d didn't", told, lost)
		})
	}
}

// TestTurningChatOnOrOffLeavesOpenRunsAlone restarts the worker with the other setting while a run is open.
// The run keeps what it began with. Then the recorded histories, all but one of runs without chat, replay on a
// worker with chat.
func TestTurningChatOnOrOffLeavesOpenRunsAlone(t *testing.T) {
	t.Parallel()
	for name, chat := range map[string]bool{"off": true, "on": false} {
		t.Run("turned "+name, func(t *testing.T) {
			var ready atomic.Bool
			l := chatLab(t, &ready)
			l.chat = chat
			stop := l.worker()
			run := l.start(definition(agentStep("a", "PR 1"), agentStep("b", "PR 2")), nil)
			l.terminates(engine.OpenerID(run.GetID()))
			eventually(t, "the agent's work", func() bool { return len(l.fake.Opens()) == 1 })
			stop()
			l.chat = !chat
			l.worker()
			ready.Store(true)
			l.result(run)
			want := 0
			if chat {
				want = 1
			}
			require.Len(t, l.children(run.GetID(), engine.OpenerWorkflowName), want)
			require.Equal(t, chat, l.eventsOf(run.GetID(), enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED) > 0)
		})
	}
	replayer := worker.NewWorkflowReplayer()
	engine.Register(replayer, &engine.Activities{ChatThreads: true}, nil)
	files, err := filepath.Glob("testdata/*.json")
	require.NoError(t, err)
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
		require.NoError(t, err)
		id, err := os.ReadFile(strings.TrimSuffix(file, ".json") + ".workflowid")
		require.NoError(t, err)
		require.NoError(t, replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: string(id), RunID: "replay"}}), file)
	}
}

// TestAWorkerDiesAroundTheLastSignal of a run. The opener still hears of the end, and gets no signal twice.
func TestAWorkerDiesAroundTheLastSignal(t *testing.T) {
	t.Parallel()
	var ready atomic.Bool
	l := chatLab(t, &ready)
	stop := l.worker()
	run := l.start(definition(agentStep("a", "PR 1")), nil)
	opener := engine.OpenerID(run.GetID())
	l.terminates(opener)
	eventually(t, "the signal of the agent's work", func() bool {
		return len(l.fake.Opens()) == 1 && l.eventsOf(run.GetID(), enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED) > 0
	})
	// The next change then has a signal of its own at once, beside the one of the run's end.
	time.Sleep(engine.JoinFor)
	ready.Store(true)
	for l.eventsOf(run.GetID(), enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED) == 0 {
		time.Sleep(time.Millisecond)
	}
	stop()
	l.worker()
	l.result(run)
	var before, atEnd, told int
	for _, e := range l.history(run.GetID()).Events {
		switch e.EventType {
		case enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED:
			before, atEnd, told = before+atEnd, 0, 0
		case enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED:
			atEnd++
		case enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED:
			told++
		}
	}
	require.LessOrEqual(t, atEnd, 2, "more than a signal of the step and one of the run's end")
	// The run waits for the signal of its end. Temporal drops the other one if the run closes first.
	require.Positive(t, told, "nothing told the opener of the end")
	// The dead worker may hold a task of the opener. A signal then shows in the opener's history only when Temporal
	// gives up that task, after 10 seconds.
	eventually(t, "the signals in the opener's history", func() bool {
		return len(l.signals(opener, engine.RunChangedSignal)) >= before+told
	})
	require.LessOrEqual(t, len(l.signals(opener, engine.RunChangedSignal)), before+atEnd)
}

// TestACalledRunHasAThreadOfItsOwn, because its Workflow can show in another channel.
func TestACalledRunHasAThreadOfItsOwn(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("leaf", leaf(), "wave"))
	l.chat, l.opener = true, listens
	l.worker()
	run := l.start(one("leaf", false), nil)
	l.result(run)
	for _, id := range append(l.calls(run.GetID()), run.GetID()) {
		l.terminates(engine.OpenerID(id))
		require.NotEmpty(t, l.signals(engine.OpenerID(id), engine.RunChangedSignal))
	}
}

// TestAThreadHearsOfAPersonsTask at once, whether the run or an agent of it asks, in the trace of who asks.
func TestAThreadHearsOfAPersonsTask(t *testing.T) {
	t.Parallel()
	question := fakea2a.Stage{State: paused, Request: fakea2a.AskUser("q1", "Which?", "A", "B")}
	for name, tt := range map[string]struct {
		step   ir.Step
		parent string
		answer engine.Response
	}{
		"the run":  {step: approvalStep(false), answer: engine.Response{Approved: true}},
		"an agent": {step: agentStep("work", "PR 1"), parent: "/s/work/a1", answer: engine.Response{Answers: [][]string{{"A"}}}},
	} {
		t.Run(name, func(t *testing.T) {
			l := newCallLab(t, always(question, fakea2a.Stage{State: completed, Text: "ok"}))
			l.chat, l.opener = true, listens
			l.worker()
			run := l.start(definition(tt.step), map[string]any{"v": "1"})
			opener := engine.OpenerID(run.GetID())
			l.terminates(opener)
			if tt.parent != "" {
				eventually(t, "the agent's turn", func() bool { return len(l.children(run.GetID(), engine.AgentStepWorkflowName)) == 1 })
			}
			var tasks []string
			eventually(t, "a task", func() bool {
				tasks = l.children(run.GetID()+tt.parent, engine.HumanTaskWorkflowName)
				return len(tasks) == 1
			})
			opened := time.Now()
			heard := func(after int) func() bool {
				return func() bool {
					return l.eventsOf(run.GetID()+tt.parent, enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED) > after
				}
			}
			before := 0
			if tt.parent == "" {
				// The first signal is of the step, and the next one 3 seconds later of the task.
				before = 1
			}
			eventually(t, "a signal of the task", heard(before))
			require.Less(t, time.Since(opened), 10*time.Second)
			tt.answer.Responder, tt.answer.At = "alice", time.Now()
			require.NoError(t, <-l.answer(tasks[0], tt.answer))
			l.result(run)
			l.replay(run.GetID() + tt.parent)
			root := l.ended("RunWorkflow:"+engine.RunWorkflowName, map[string]string{"temporalWorkflowID": run.GetID()}).SpanContext().TraceID().String()
			for _, cause := range l.signals(opener, engine.RunChangedSignal) {
				require.Contains(t, cause, root)
			}
		})
	}
}

// TestALongRunSendsFewSignals counts those of 500 steps in a row, and of 100 agents at once.
func TestALongRunSendsFewSignals(t *testing.T) {
	steps := func(n int) []ir.Step {
		var out []ir.Step
		for i := range n {
			out = append(out, agentStep("s"+strings.Repeat("x", i), "Go."))
		}
		return out
	}
	for name, tt := range map[string]struct {
		def  ir.Definition
		each time.Duration
		most int
	}{
		"500 short steps":    {definition(steps(500)...), time.Second, 100},
		"500 steps":          {definition(steps(500)...), time.Minute, 200},
		"100 agents at once": {definition(forEachStep(100, true, agentStep("work", "Go."))), time.Minute, 10},
	} {
		t.Run(name, func(t *testing.T) {
			env := newSuite().NewTestWorkflowEnvironment()
			env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: deadlockTimeout})
			env.SetWorkflowRunTimeout(24 * time.Hour)
			engine.Register(env, &engine.Activities{ChatThreads: true}, nil)
			sent := 0
			env.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ any) error {
				workflow.Go(ctx, func(ctx workflow.Context) {
					for signals := workflow.GetSignalChannel(ctx, engine.RunChangedSignal); signals.Receive(ctx, nil); {
						sent++
					}
				})
				return workflow.Sleep(ctx, 24*time.Hour)
			}, workflow.RegisterOptions{Name: engine.OpenerWorkflowName})
			env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(tt.each).Return(&engine.AgentStepResult{}, nil)
			_, err := run(t, env, tt.def, prs(100))
			require.NoError(t, err)
			t.Log(name, "sent", sent)
			require.Positive(t, sent)
			require.LessOrEqual(t, sent, tt.most)
		})
	}
}

// TestAThreadHearsThatAStepTriesAgain when the wait for the next attempt begins, and when it ends.
func TestAThreadHearsThatAStepTriesAgain(t *testing.T) {
	env := newSuite().NewTestWorkflowEnvironment()
	engine.Register(env, &engine.Activities{ChatThreads: true}, nil)
	var at []time.Duration
	began := env.Now()
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ any) error {
		workflow.Go(ctx, func(ctx workflow.Context) {
			for signals := workflow.GetSignalChannel(ctx, engine.RunChangedSignal); signals.Receive(ctx, nil); {
				at = append(at, workflow.Now(ctx).Sub(began))
			}
		})
		return workflow.Sleep(ctx, time.Hour)
	}, workflow.RegisterOptions{Name: engine.OpenerWorkflowName})
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(time.Minute).Return(nil, temporal.NewApplicationError("", engine.ErrAgentFailed)).Once()
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(time.Minute).Return(&engine.AgentStepResult{}, nil).Once()
	_, err := run(t, env, definition(tried(2, agentStep("a", "go"))), nil)
	require.NoError(t, err)
	during := slices.DeleteFunc(at, func(d time.Duration) bool { return d < time.Minute || d > 90*time.Second })
	require.Len(t, during, 2, "%v", at)
	require.GreaterOrEqual(t, during[1]-during[0], 7*time.Second)
}

// TestAThreadHearsThatAStepEndsItsLastAgent when that begins, and when it is over.
func TestAThreadHearsThatAStepEndsItsLastAgent(t *testing.T) {
	env := newSuite().NewTestWorkflowEnvironment()
	engine.Register(env, &engine.Activities{ChatThreads: true}, nil)
	var at []time.Duration
	began := env.Now()
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ any) error {
		workflow.Go(ctx, func(ctx workflow.Context) {
			for signals := workflow.GetSignalChannel(ctx, engine.RunChangedSignal); signals.Receive(ctx, nil); {
				at = append(at, workflow.Now(ctx).Sub(began).Round(time.Minute))
			}
		})
		return workflow.Sleep(ctx, time.Hour)
	}, workflow.RegisterOptions{Name: engine.OpenerWorkflowName})
	// No wait follows an answer that is too large.
	failed := temporal.NewApplicationError("", engine.ErrOutputTooLarge, engine.Left{Opening: engine.SendOpeningInput{MessageID: "m"}})
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(time.Minute).Return(nil, failed).Once()
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(time.Minute).Return(&engine.AgentStepResult{}, nil).Twice()
	_, err := run(t, env, definition(tried(2, agentStep("a", "go"))), nil)
	require.NoError(t, err)
	require.Contains(t, at, time.Minute)
	require.Contains(t, at, 2*time.Minute)
}

// TestAConversationTellsTheThreadOfAMessage when a turn ends and when it asks the sender, and also from a
// conversation that continued as new. A read of the turns doesn't show the place.
func TestAConversationTellsTheThreadOfAMessage(t *testing.T) {
	c, _ := conversationWorker(t, worker.Options{}, func(n int) []fakea2a.Stage {
		if n == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("q1", "Which?", "A", "B")}, {State: completed, Text: "ok"}}
		}
		return replies(n)
	})
	place := engine.ChatPlace{Service: "fake", Workspace: "T1", Channel: "C1", Thread: "17.1"}
	w := worker.New(c.Client, "threads", worker.Options{})
	w.RegisterWorkflowWithOptions(listens, workflow.RegisterOptions{Name: "ChatThread_v1"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	_, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: place.ThreadID(), TaskQueue: "threads"}, "ChatThread_v1", nil)
	require.NoError(t, err)
	heard := func(n int) {
		t.Helper()
		eventually(t, "the thread to hear", func() bool { return len(c.signals(place.ThreadID(), engine.TurnChangedSignal)) >= n })
		require.Len(t, c.signals(place.ThreadID(), engine.TurnChangedSignal), n)
	}
	in := engine.ConversationInput{ConversationKey: chat, IdleTimeout: time.Minute, TurnsPerRun: 1}
	send := func(id string, p *engine.ChatPlace) {
		m := from("hi " + id)
		m.Via, m.Place = "slack-bridge", p
		c.send(in, m, id)
	}
	send("m1", &place)
	heard(1)
	turns, err := engine.ReadConversation(t.Context(), c, chat, 0)
	require.NoError(t, err)
	require.Nil(t, turns[0].Place)
	step := ""
	for _, e := range c.history(chat.ID()).Events {
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a.GetWorkflowType().GetName() == engine.AgentStepWorkflowName {
			step = a.WorkflowExecution.WorkflowId
		}
	}
	for _, e := range c.history(step).Events {
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a.GetWorkflowType().GetName() == engine.HumanTaskWorkflowName {
			require.NoError(t, <-c.answer(a.WorkflowExecution.WorkflowId, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}, At: time.Now()}))
		}
	}
	c.turnDone(1)
	heard(3)
	send("m2", &place)
	c.turnDone(2)
	heard(4)
	send("m3", nil)
	c.turnDone(3)
	other := place
	other.Thread = "gone"
	send("m4", &other)
	c.turnDone(4)
	send("m5", &place)
	c.turnDone(5)
	heard(5)

	for name, m := range map[string]engine.Message{
		"a place without a bridge":  {Place: &place},
		"a place without a thread":  {Via: "slack-bridge", Place: &engine.ChatPlace{Service: "fake", Workspace: "T1", Channel: "C1"}},
		"a place that is too large": {Via: "slack-bridge", Place: &engine.ChatPlace{Service: "fake", Workspace: "T1", Channel: "C1", Thread: strings.Repeat("%", 400)}},
	} {
		m.From, m.Text, m.System = "alice", "hi", engine.SystemInbox
		_, err := engine.SendConversationMessage(t.Context(), c, in, chatMemo, m, name)
		var refused *temporal.ApplicationError
		require.ErrorAs(t, err, &refused, name)
	}
}
