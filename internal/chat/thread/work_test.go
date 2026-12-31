package thread

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// item is one thing an agent did: words, a call, or the result of a call.
type item struct {
	text, thought   string
	id, name, input string
	result, failed  bool
}

func says(text string) item              { return item{text: text} }
func call(id, name, input string) item   { return item{id: id, name: name, input: input} }
func result(id string, failed bool) item { return item{id: id, result: true, failed: failed} }
func (i item) artifact() map[string]any {
	part := func(kind string, data map[string]any) map[string]any {
		return map[string]any{"data": data, "metadata": map[string]any{"kagent.dev/a2a/part-type": kind}}
	}
	switch {
	case i.thought != "":
		return map[string]any{"parts": []any{map[string]any{"text": i.thought, "metadata": map[string]any{"kagent.dev/a2a/thought": true}}}}
	case i.result:
		return map[string]any{"parts": []any{part("function_response", map[string]any{"id": i.id, "name": "Tool", "response": map[string]any{"isError": i.failed, "result": "secret result"}})}}
	case i.id != "":
		return map[string]any{"parts": []any{part("function_call", map[string]any{"id": i.id, "name": i.name, "args": map[string]any{"command": i.input, "content": "secret file content"}})}}
	}
	return map[string]any{"parts": []any{map[string]any{"text": i.text}}}
}

// agent is a task in kagent that a test adds to.
type agent struct {
	mu    sync.Mutex
	state string
	items []item
	hold  chan struct{}
	reads atomic.Int32
	// step is the step of the tasks, and ids are their IDs, or just t1.
	step string
	ids  []string
	// agents are the names of the agents of ids, or just a.
	agents []string
	// parts says that the step is a parallel or a forEach.
	parts bool
}

func (a *agent) add(state string, items ...item) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state, a.items = state, append(a.items, items...)
}

// tasks are the tasks of the agents at work, of the step that a is on.
func (a *agent) tasks(context.Context, string) (engine.AgentWork, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []engine.AgentTask
	ids := a.ids
	if len(ids) == 0 {
		ids = []string{"t1"}
	}
	for i, id := range ids {
		agent := "a"
		if i < len(a.agents) {
			agent = a.agents[i]
		}
		out = append(out, engine.AgentTask{Namespace: "ns", Agent: agent, ID: id, Began: time.Now().Add(-time.Hour)})
	}
	return engine.AgentWork{Step: cmp.Or(a.step, "implement"), Parts: a.parts, Tasks: out}, nil
}

func (a *agent) read(ctx context.Context, _ engine.AgentTask) (*kagent.Task, error) {
	a.reads.Add(1)
	a.mu.Lock()
	hold, state := a.hold, a.state
	var artifacts []map[string]any
	for _, i := range a.items {
		artifacts = append(artifacts, i.artifact())
	}
	a.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b, _ := json.Marshal(map[string]any{"id": "t1", "status": map[string]any{"state": state}, "artifacts": artifacts})
	var task kagent.Task
	return &task, json.Unmarshal(b, &task)
}

const taskWorking, taskDone = "TASK_STATE_WORKING", "TASK_STATE_COMPLETED"

// bench is ShowWork's looks with a fake chat service and a fake agent. A test makes the looks one by one, as Temporal
// does, with the state that the looks hand on.
type bench struct {
	*chattest.Fake
	t       *testing.T
	a       *Activities
	agent   *agent
	place   chat.Place
	cause   string
	shown   map[string]int
	st      workState
	attempt int
}

func newBench(t *testing.T) *bench {
	t.Helper()
	b := &bench{Fake: chattest.New(time.Now), t: t, agent: &agent{state: taskWorking}}
	b.a = &Activities{Bridges: map[string]*chat.Client{"fake": b.Serve(t)}, Tasks: b.agent.tasks, ReadTask: b.agent.read, Pace: Pace{Read: 20 * time.Millisecond, Change: 20 * time.Millisecond, Post: 150 * time.Millisecond}}
	out := b.Post(t.Context(), chat.PostCall{Place: channel, Post: chat.Post{Key: "first", Parts: []chat.Part{{Typed: "first"}}}}, nil)
	b.place = channel
	b.place.Thread = out.Messages[0]
	return b
}

// look makes the next look, and says how long to wait for the one after it and whether all shows.
func (b *bench) look() (time.Duration, bool) {
	b.t.Helper()
	b.attempt++
	return b.a.look(b.t.Context(), Call[WorkCall]{Place: b.place, Cause: b.cause, Call: WorkCall{Run: "run/a/b", Step: "implement", Title: "Write the fix", Shown: b.shown}}, &b.st, b.attempt, func(m string, a ...any) { b.t.Log(m, a) })
}

// drive makes looks, each after the wait that the one before asked for, until all shows or until is true.
func (b *bench) drive(until func() bool) {
	b.t.Helper()
	for range 5000 {
		wait, done := b.look()
		if done || until != nil && until() {
			return
		}
		time.Sleep(min(wait, 200*time.Millisecond))
	}
	b.t.Fatal("the work does not show")
}

// crash has the next look follow one that died before it handed on its state.
func (b *bench) crash() { b.st = workState{} }

// restart has the next ShowWork begin without any state, as one does that starts after another that ended, with what the
// ended one said is shown.
func (b *bench) restart() {
	b.shown, b.st, b.attempt = b.st.shown(), workState{}, 0
}

// works are the posts about what the agent does, oldest first.
func (b *bench) works() []chattest.Message {
	return slices.DeleteFunc(b.Posts(), func(m chattest.Message) bool { return !strings.HasPrefix(m.Key, workKey) })
}

func toolsOf(m chattest.Message) (out []chat.Tool) {
	for _, p := range m.Post.Parts {
		out = append(out, p.Tools...)
	}
	return out
}

func wordsOf(m chattest.Message) (out string) {
	for _, p := range m.Post.Parts {
		out += p.Markdown
	}
	return out
}

func lineOf(l []chat.Piece) (out string) {
	for _, p := range l {
		out += p.Text
	}
	return out
}

// TestWorkMessagesShowWhatAnAgentDoes has each stretch of an agent's work in a post of its own, shows only the words
// and one input of each call, and keeps the agent's last words, its reasoning, results and other inputs out.
func TestWorkMessagesShowWhatAnAgentDoes(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, item{thought: "secret thoughts"}, says("I'll start with the mailbox."), call("c1", "Read", "internal/engine/mailbox.go"), result("c1", false), call("c2", "Bash", "go test ./..."))
	b.look()
	require.Len(t, b.works(), 1)
	first := b.works()[0]
	require.Equal(t, "work/ns/a/t1/0", first.Key)
	require.Equal(t, []chat.Tool{{Name: "Read", Input: "internal/engine/mailbox.go", Mark: chat.Did}, {Name: "Bash", Input: "go test ./...", Mark: chat.Working}}, toolsOf(first))
	require.Equal(t, "I'll start with the mailbox.", wordsOf(first))
	require.True(t, first.Post.Parts[1].Quote, "the agent's words are a quote")
	require.Contains(t, lineOf(first.Post.Parts[0].Line), "Write the fix · started at ", "the first message of a turn names the piece of work")

	// A stretch that comes sooner than the pace joins the newest post (TestAFastStretchJoinsTheNewestPost).
	time.Sleep(200 * time.Millisecond)
	b.agent.add(taskWorking, result("c2", true), says("The test fails. Now the fix."), call("c3", "Edit", "mailbox.go"))
	b.look()
	require.Len(t, b.works(), 2)
	b.agent.add(taskDone, result("c3", false), says(`{"the":"answer, not shown"}`))
	b.drive(nil)
	require.Equal(t, map[string]int{"ns/a/t1": 5}, b.st.shown())
	all := b.works()
	require.Len(t, all, 2)
	require.Equal(t, chat.Failed, toolsOf(all[0])[1].Mark)
	require.Equal(t, "work/ns/a/t1/3", all[1].Key)
	require.Equal(t, "The test fails. Now the fix.", wordsOf(all[1]))
	require.Equal(t, chat.Did, toolsOf(all[1])[0].Mark)
	require.Empty(t, all[1].Post.Parts[0].Line, "the next message of one turn names nothing")
	raw, _ := json.Marshal(all)
	for _, hidden := range []string{"secret", "answer, not shown", "Agent", "coder"} {
		require.NotContains(t, string(raw), hidden)
	}
}

// TestManyCallsAreOnePost has 200 calls without words in the one post that the first call began.
func TestManyCallsAreOnePost(t *testing.T) {
	b := newBench(t)
	for i := range 200 {
		b.agent.add(taskWorking, call(fmt.Sprint("c", i), "Read", fmt.Sprint("f", i)), result(fmt.Sprint("c", i), false))
	}
	b.look()
	all := b.works()
	require.Len(t, all, 1)
	require.Equal(t, 180, all[0].Post.Parts[1].Before)
	require.Len(t, toolsOf(all[0]), maxTools)
	require.Equal(t, "f199", toolsOf(all[0])[maxTools-1].Input)
}

// TestAFastStretchJoinsTheNewestPost has a text after a call come sooner than a post may, so it joins the post that is
// there and doesn't make a second.
func TestAFastStretchJoinsTheNewestPost(t *testing.T) {
	b := newBench(t)
	b.a.Pace.Post = time.Minute
	b.agent.add(taskWorking, call("c1", "Read", "a"), result("c1", false))
	b.look()
	b.agent.add(taskWorking, says("Then this."), call("c2", "Read", "b"), result("c2", false))
	time.Sleep(30 * time.Millisecond)
	b.look()
	require.Len(t, b.works(), 1)
	require.Len(t, toolsOf(b.works()[0]), 2)
	require.Equal(t, "Then this.", wordsOf(b.works()[0]))
}

// TestASecretOverTheLimitStaysHidden has an AWS key across the 150-character cut of an input, and others in the words,
// across the cut of the words at each place. A cut before the masking would leave the start of a key, which no pattern
// knows. The name of a tool and its input are masked, and so are the words.
func TestASecretOverTheLimitStaysHidden(t *testing.T) {
	const token = "AKIAQ7X2M9PLK4VBZ3TR"
	w := &workShow{c: Call[WorkCall]{}, st: &workState{}}
	command := "echo " + strings.Repeat("x", 130) + " " + token
	require.Greater(t, strings.Index(command, token), maxInput-15)
	require.Less(t, strings.Index(command, token), maxInput)
	for at := 1700; at < 1900; at++ {
		talk := strings.Repeat("y", at) + " " + token + strings.Repeat(" z", 200)
		raw, _ := json.Marshal(w.parts(&taskWork{}, []kagent.Work{{Text: talk}, {Call: &kagent.ToolUse{Name: "Bash", Input: command}}}, time.Now(), false))
		require.Contains(t, string(raw), "•••")
		require.NotContains(t, string(raw), "AKIA", "words at %d", at)
		require.NotContains(t, string(raw), "Q7X2", "words at %d", at)
		talk = strings.Repeat("y", at) + ` export DB_PASSWORD="hunter2 seekrit" make` + strings.Repeat(" z", 200)
		raw, _ = json.Marshal(w.parts(&taskWork{}, []kagent.Work{{Text: talk}}, time.Now(), false))
		require.NotContains(t, string(raw), "hunter2", "a quoted secret at %d", at)
		require.NotContains(t, string(raw), "seekrit", "a quoted secret at %d", at)
	}
	raw, _ := json.Marshal(w.parts(&taskWork{}, []kagent.Work{{Call: &kagent.ToolUse{Name: "deploy --password=hunter2", Input: "ls"}}}, time.Now(), false))
	require.NotContains(t, string(raw), "hunter2")
}

// TestACallThatRunsThroughARestartEndsInItsPost has a look die while a call runs. The look after it finds the post in
// the thread, and the call shows how it ended in it. No second post comes.
func TestACallThatRunsThroughARestartEndsInItsPost(t *testing.T) {
	for name, restart := range map[string]func(b *bench){"a look that died": (*bench).crash, "a ShowWork that ended": (*bench).restart} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.agent.add(taskWorking, says("Now the tests."), call("c1", "Bash", "go test ./..."))
			b.look()
			require.Equal(t, chat.Working, toolsOf(b.works()[0])[0].Mark)
			first := b.works()[0].ID
			restart(b)
			b.agent.add(taskWorking, result("c1", true))
			b.look()
			b.look()
			require.Len(t, b.works(), 1)
			require.Equal(t, first, b.works()[0].ID)
			require.Equal(t, chat.Failed, toolsOf(b.works()[0])[0].Mark)
		})
	}
}

// TestAWorkerThatDiesBetweenAPostAndItsAnswer has the answer to the first post get lost and the look die. The next
// look finds the post in the thread, and goes on with it, so no second one comes (and none is lost).
func TestAWorkerThatDiesBetweenAPostAndItsAnswer(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, says("First."), call("c1", "Read", "a"), result("c1", false), call("c2", "Read", "b"))
	b.Fail("Post", chattest.Fault{Lost: true})
	b.look()
	require.Len(t, b.works(), 1)
	b.crash()
	b.agent.add(taskWorking, result("c2", false), says("Second."), call("c3", "Read", "c"))
	b.drive(func() bool { return len(toolsOf(b.works()[0])) == 3 && toolsOf(b.works()[0])[1].Mark == chat.Did })
	keys := map[string]int{}
	for _, m := range b.works() {
		keys[m.Key]++
	}
	require.Equal(t, 1, keys["work/ns/a/t1/0"], "the post of the first try is the only one")
}

// TestALostAnswerPostsOnce has the answer to a post get lost while the looks go on, and then the state that they hand on
// get lost, as it does when a ShowWork ends and another begins. The next try waits until the first can no longer show up,
// and then finds it. It does so also when the post shows in the thread only after a while, so the read of the thread
// after the crash doesn't have it.
func TestALostAnswerPostsOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the chat service to settle")
	}
	t.Parallel()
	for name, test := range map[string]struct {
		fault chattest.Fault
		lose  func(b *bench)
	}{
		"the state goes on":         {chattest.Fault{Lost: true}, func(*bench) {}},
		"a new ShowWork":            {chattest.Fault{Lost: true}, (*bench).restart},
		"a post that shows late":    {chattest.Fault{Late: 10 * time.Second}, (*bench).crash},
		"a late post and a new one": {chattest.Fault{Late: 10 * time.Second}, (*bench).restart},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBench(t)
			b.agent.add(taskWorking, call("c1", "Read", "a"), result("c1", false))
			b.Fail("Post", test.fault)
			b.look()
			test.lose(b)
			b.drive(func() bool { return len(b.st.Tasks) > 0 && b.st.Tasks[0].Message != "" })
			time.Sleep(200 * time.Millisecond)
			require.Len(t, b.works(), 1)
			require.Equal(t, 2, b.Calls("Post"), "the thread's first message and the lost try: the second try found its post and sent nothing")
		})
	}
}

// TestALateLookFollowsOneThatDied reads the thread when a look comes long after it was due, and not when it comes in
// time.
func TestALateLookFollowsOneThatDied(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"))
	b.look()
	reads := b.Calls("ReadThread")
	b.look()
	require.Equal(t, reads, b.Calls("ReadThread"), "a look in time needs no read")
	b.st.Due = time.Now().Add(-lateBy - time.Second)
	b.look()
	require.Equal(t, reads+1, b.Calls("ReadThread"))
}

// TestThePaceHoldsOverRestarts has a look die and the next one find a new stretch within a minute of the last post. It
// takes the time of that post from the thread, so no second post comes.
func TestThePaceHoldsOverRestarts(t *testing.T) {
	b := newBench(t)
	b.a.Pace.Post = time.Minute
	b.agent.add(taskWorking, says("One."), call("c1", "Read", "a"), result("c1", false))
	b.look()
	for range 3 {
		b.crash()
		b.agent.add(taskWorking, says("More."), call("c2", "Read", "b"), result("c2", false))
		b.look()
		b.restart()
		b.look()
	}
	require.Len(t, b.works(), 1)
	require.Equal(t, 2, b.Calls("Post"))
}

// TestAThreadShowsFewAgents has seven agents work at once. It follows five, the first to tell their tasks, and each
// of them posts at once. The minute of a new post is that of its agent, so agents that end together don't wait for
// each other.
func TestAThreadShowsFewAgents(t *testing.T) {
	b := newBench(t)
	b.a.Pace.Post = time.Minute
	b.agent.ids = []string{"t1", "t2", "t3", "t4", "t5", "t6", "t7"}
	b.agent.add(taskWorking, says("Mine."), call("c1", "Read", "a"), result("c1", false))
	for range 4 {
		b.look()
	}
	require.Len(t, b.st.Tasks, maxAgents)
	require.Len(t, b.works(), maxAgents, "a post for each of the five")
	b.agent.add(taskDone, says("More."), call("c2", "Read", "b"), result("c2", false))
	b.look()
	require.Len(t, b.works(), maxAgents)
	require.Equal(t, 2, len(toolsOf(b.works()[0])), "the end of an agent joins its open post")
}

// TestEachAgentHasItsOwnPace has three agents work at once. Each posts at the first look, and each opens its next post
// when its own minute is over, whatever the others did.
func TestEachAgentHasItsOwnPace(t *testing.T) {
	b := newBench(t)
	b.agent.ids = []string{"t1", "t2", "t3"}
	stretch := func(i int) {
		id := fmt.Sprint("c", i)
		b.agent.add(taskWorking, says(fmt.Sprint("Stretch ", i, ".")), call(id, "Read", id), result(id, false))
	}
	stretch(0)
	b.look()
	require.Len(t, b.works(), 3)
	for i := 1; i <= 2; i++ {
		stretch(i)
		time.Sleep(b.a.Pace.Post + 10*time.Millisecond)
		b.look()
	}
	counts := map[string]int{}
	for _, m := range b.works() {
		task, _, _ := workKeyOf(m.Key)
		counts[task]++
	}
	require.Equal(t, map[string]int{"ns/a/t1": 3, "ns/a/t2": 3, "ns/a/t3": 3}, counts)
}

// TestARateLimitIsHonoured has the chat service limit a post and then a change, which the look after the wait does.
func TestARateLimitIsHonoured(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"))
	b.Fail("Post", chattest.Limited(time.Second))
	wait, done := b.look()
	require.False(t, done)
	require.GreaterOrEqual(t, wait, 900*time.Millisecond, "it waits as long as the chat service says")
	b.look()
	require.Equal(t, 2, b.Calls("Post"), "no try before the wait is over, and one for the thread's first message")
	time.Sleep(wait)
	b.look()
	require.Len(t, b.works(), 1)
	b.Fail("Change", chattest.Limited(time.Second))
	b.agent.add(taskWorking, result("c1", false))
	time.Sleep(30 * time.Millisecond)
	wait, _ = b.look()
	require.GreaterOrEqual(t, wait, 900*time.Millisecond)
	b.look()
	require.Equal(t, 1, b.Calls("Change"), "no try before the wait is over")
}

// TestALimitedLastLookIsNotLost has the agent end while the chat service limits the change that shows how its last call ended. The
// look says that more is to come, and the look after the wait shows it.
func TestALimitedLastLookIsNotLost(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, says("First."), call("c1", "Bash", "go test"))
	b.look()
	b.Fail("Change", chattest.Limited(400*time.Millisecond))
	b.agent.add(taskDone, result("c1", true))
	wait, done := b.look()
	require.False(t, done)
	require.Equal(t, chat.Working, toolsOf(b.works()[0])[0].Mark)
	time.Sleep(wait)
	_, done = b.look()
	require.True(t, done)
	require.Equal(t, chat.Failed, toolsOf(b.works()[0])[0].Mark)
}

// TestAHungCallDoesNotHoldUpTheWork has the chat service hang on a change and kagent on a read. A look ends within
// lookFor, so Temporal never loses it, and no worker's slot is held after that.
func TestAHungCallDoesNotHoldUpTheWork(t *testing.T) {
	for name, hang := range map[string]func(b *bench, release chan struct{}){
		"chat":   func(b *bench, release chan struct{}) { b.Always("Change", chattest.Fault{Hold: release}) },
		"kagent": func(b *bench, release chan struct{}) { b.agent.hold = release },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newBench(t)
			b.agent.add(taskWorking, call("c1", "Read", "a"))
			if name == "chat" {
				b.look()
			}
			release := make(chan struct{})
			defer close(release)
			hang(b, release)
			b.agent.add(taskWorking, result("c1", false))
			began := time.Now()
			_, done := b.look()
			require.False(t, done)
			require.Less(t, time.Since(began), lookFor+2*time.Second)
		})
	}
}

// TestAWorkLeavesOneTrace has spans of the first look of a ShowWork in the trace of what caused it, and of none of the
// looks that go on every few seconds.
func TestAWorkLeavesOneTrace(t *testing.T) {
	rec, before := tracetest.NewSpanRecorder(), otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	const cause = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	b := newBench(t)
	b.cause = cause
	b.agent.add(taskWorking, call("c1", "Read", "a"))
	b.look()
	for i := range 3 {
		b.agent.add(taskWorking, result(fmt.Sprint("c", i), false), call(fmt.Sprint("d", i), "Read", "b"))
		time.Sleep(30 * time.Millisecond)
		b.look()
	}
	count := map[string]int{}
	for _, span := range rec.Ended() {
		if strings.HasPrefix(span.Name(), "chat thread ") {
			require.Equal(t, spanContext(cause).TraceID(), span.SpanContext().TraceID())
			count[span.Name()]++
		}
	}
	require.Equal(t, map[string]int{"chat thread read thread": 1, "chat thread post": 1, "chat thread status": 1}, count)
}

// TestAWorkPostIsNotToldToTheRun leaves the keys of the posts about work out of what a read of the thread says it has
// seen, because the workflow takes those for the posts that it made itself.
func TestAWorkPostIsNotToldToTheRun(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"))
	b.look()
	require.Len(t, b.works(), 1)
	seen, err := b.a.ReadThread(t.Context(), Call[ThreadCall]{Place: b.place})
	require.NoError(t, err)
	require.Contains(t, seen.Keys, "first")
	require.NotContains(t, seen.Keys, b.works()[0].Key)
}

// TestTheWorkKeepsUpWithTheAgent has an agent write three stretches between two looks, as a minute holds many. Each
// post takes all that came since the one before, so the posts don't fall behind, and when the agent ends one look
// shows the rest.
func TestTheWorkKeepsUpWithTheAgent(t *testing.T) {
	b := newBench(t)
	for round := range 4 {
		for i := range 3 {
			id := fmt.Sprintf("c%d%d", round, i)
			b.agent.add(taskWorking, says(fmt.Sprintf("Stretch %d%d.", round, i)), call(id, "Read", id), result(id, false))
		}
		time.Sleep(b.a.Pace.Post + 10*time.Millisecond)
		b.look()
	}
	b.agent.add(taskDone)
	_, done := b.look()
	require.True(t, done)
	all := b.works()
	require.Len(t, all, 4)
	for round, m := range all {
		require.Equal(t, fmt.Sprintf("Stretch %d0.\n\nStretch %d1.\n\nStretch %d2.", round, round, round), wordsOf(m))
	}
}

// TestTheFirstPostComesAtOnce has the first look find no task, as every step does until its agent has one. The second
// look is no look after a dead one, so it posts without waiting for a post that a lost answer may hide.
func TestTheFirstPostComesAtOnce(t *testing.T) {
	b := newBench(t)
	tasks, n := b.a.Tasks, 0
	b.a.Tasks = func(ctx context.Context, run string) (engine.AgentWork, error) {
		if n++; n == 1 {
			return engine.AgentWork{Step: "implement"}, nil
		}
		return tasks(ctx, run)
	}
	b.agent.add(taskWorking, says("Looking."), call("c1", "Read", "a"))
	b.look()
	require.Empty(t, b.works())
	b.look()
	require.Len(t, b.works(), 1)
}

// TestANewShowWorkReadsTheThreadOnce has a ShowWork begin with no knowledge of the posts that an earlier one made, as
// after a thread continues as new. It goes on with the newest post of the task, makes no post again, and reads the
// thread once.
func TestANewShowWorkReadsTheThreadOnce(t *testing.T) {
	b := newBench(t)
	for i := range 3 {
		id := fmt.Sprint("c", i)
		b.agent.add(taskWorking, says(fmt.Sprint("Stretch ", i, ".")), call(id, "Read", id), result(id, false))
		time.Sleep(b.a.Pace.Post)
		b.look()
		b.look()
	}
	posts := len(b.works())
	b.shown, b.st, b.attempt = nil, workState{}, 0
	b.look()
	reads := b.Calls("ReadThread")
	for range 5 {
		b.look()
	}
	require.Len(t, b.works(), posts)
	require.Equal(t, reads, b.Calls("ReadThread"), "the first look read the thread, and no look after it")
}

// TestAnAgentThatBeginsLaterShows has a second agent begin while the first works. A step with parts shows it at the next
// look, and a step without parts at the next search, which is every newAgentsEvery looks.
func TestAnAgentThatBeginsLaterShows(t *testing.T) {
	for _, parts := range []bool{true, false} {
		b := newBench(t)
		b.agent.parts = parts
		b.agent.add(taskWorking, says("Mine."), call("c1", "Read", "a"))
		for range 3 {
			b.look()
		}
		b.agent.ids = []string{"t1", "t2"}
		time.Sleep(b.a.Pace.Post)
		b.look()
		b.look()
		require.Len(t, b.works(), map[bool]int{true: 2, false: 1}[parts], "parts %t", parts)
		for range newAgentsEvery {
			b.look()
		}
		require.Len(t, b.works(), 2, "parts %t", parts)
	}
}

// TestTheLastLookSearchesOnce has the agent end and a second one begin before the look that would end the ShowWork.
// That look finds the second, so it isn't the last.
func TestTheLastLookSearchesOnce(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskDone, says("Mine."), call("c1", "Read", "a"), result("c1", false))
	b.look()
	b.agent.ids = []string{"t1", "t2"}
	_, done := b.look()
	require.False(t, done)
	require.Len(t, b.st.Tasks, 2)
}

// TestTheSearchForAgentsIsCheap counts the reads of a run's tasks over a minute of looks. A step with one agent makes
// one while it has none and then one each newAgentsEvery looks, a step with parts one at each look while fewer than
// maxAgents work, and none with maxAgents.
func TestTheSearchForAgentsIsCheap(t *testing.T) {
	for name, tt := range map[string]struct {
		parts bool
		ids   []string
		want  int
	}{
		"one agent":  {false, []string{"t1"}, 1 + 1},
		"parts, one": {true, []string{"t1"}, 1 + newAgentsEvery},
		"five":       {true, []string{"t1", "t2", "t3", "t4", "t5"}, 1},
	} {
		b := newBench(t)
		b.agent.parts, b.agent.ids = tt.parts, tt.ids
		b.agent.add(taskWorking, says("Mine."), call("c1", "Read", "a"))
		tasks, n := b.a.Tasks, 0
		b.a.Tasks = func(ctx context.Context, run string) (engine.AgentWork, error) { n++; return tasks(ctx, run) }
		for range newAgentsEvery {
			b.look()
		}
		require.Equal(t, tt.want, n, name)
	}
}

// TestTwoAgentsThatBeginTogetherShow has the second of two agents get its task a moment after the first, within the
// first minute, so that a look finds one task and the next the other.
func TestTwoAgentsThatBeginTogetherShow(t *testing.T) {
	b := newBench(t)
	b.agent.parts = true
	b.agent.add(taskWorking, says("Mine."), call("c1", "Read", "a"))
	b.look()
	b.agent.ids = []string{"t1", "t2"}
	b.look()
	b.look()
	keys := []string{}
	for _, m := range b.works() {
		keys = append(keys, m.Key)
	}
	require.Equal(t, []string{"work/ns/a/t1/0", "work/ns/a/t2/0"}, keys)
}

// TestTwoAgentsWithTheSameTaskID has two agents whose tasks have one ID, as two kagent servers number them. Both show.
func TestTwoAgentsWithTheSameTaskID(t *testing.T) {
	b := newBench(t)
	b.agent.ids, b.agent.agents = []string{"task-0", "task-0"}, []string{"reviewer", "writer"}
	b.agent.add(taskWorking, says("Mine."), call("c1", "Read", "a"))
	b.look()
	b.look()
	require.Len(t, b.works(), 2)
	require.Len(t, b.st.shown(), 2)
}

// TestAPostMasksOnlyWhatItShows has an agent write 20 MB in a turn. Masking all of it would take seconds, and no post
// shows most of it. What shows is hidden all the same.
func TestAPostMasksOnlyWhatItShows(t *testing.T) {
	w := &workShow{c: Call[WorkCall]{}, st: &workState{}}
	talk := "key ghp_Zq8Lm2pW9xQ4Vb7Nc1Hd6Js3Ka0Fg5Te8Ru2Yi " + strings.Repeat("The agent reads the file and runs go test again. ", 400_000)
	began := time.Now()
	raw, _ := json.Marshal(w.parts(&taskWork{}, []kagent.Work{{Text: talk}, {Call: &kagent.ToolUse{Name: "Bash", Input: "echo ghp_Zq8Lm2pW9xQ4Vb7Nc1Hd6Js3Ka0Fg5Te8Ru2Yi" + strings.Repeat(" go test", 1_000_000)}}}, time.Now(), false))
	require.Less(t, time.Since(began), 2*time.Second)
	require.NotContains(t, string(raw), "Zq8Lm2")
	require.Contains(t, string(raw), "•••")
}

// TestAPostAfterTheEndOfATaskDoesNotSayItWorks has an agent that ended with all its work in one post, which takes the
// status line away and must not bring it back.
func TestAPostAfterTheEndOfATaskDoesNotSayItWorks(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskDone, says("One."), call("c1", "Read", "a"), result("c1", false))
	b.look()
	require.Len(t, b.works(), 1)
	require.Zero(t, b.Calls("Status"))
	c := newBench(t)
	c.agent.add(taskWorking, says("One."), call("c1", "Read", "a"), result("c1", false))
	c.look()
	require.Equal(t, 1, c.Calls("Status"))
}

// TestAWorkLookOutlastsItsLateness checks the timeouts of a look: it ends within the timeout, and a look that Temporal
// calls again after the timeout of a dead one comes later than lateBy, so it reads the thread.
func TestAWorkLookOutlastsItsLateness(t *testing.T) {
	timeout, retry := workOptions.StartToCloseTimeout, workOptions.RetryPolicy.InitialInterval
	require.Greater(t, timeout, lookFor)
	require.Greater(t, timeout+retry-(Pace{}).withDefaults().Read, lateBy)
}
