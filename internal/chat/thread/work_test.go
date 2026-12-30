package thread

import (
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
	text, thought     string
	id, name, input   string
	result, failed    bool
	other, resultText string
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
}

func (a *agent) add(state string, items ...item) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state, a.items = state, append(a.items, items...)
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

// bench is the activity ShowWork with a fake chat service and a fake agent.
type bench struct {
	*chattest.Fake
	t     *testing.T
	a     *Activities
	agent *agent
	place chat.Place
	beats atomic.Int32
}

func newBench(t *testing.T) *bench {
	t.Helper()
	b := &bench{Fake: chattest.New(time.Now), t: t, agent: &agent{state: taskWorking}}
	b.a = &Activities{Bridges: map[string]*chat.Client{"fake": b.Serve(t)}, ReadTask: b.agent.read, Pace: Pace{Read: 20 * time.Millisecond, Change: 20 * time.Millisecond, Post: 150 * time.Millisecond}}
	out := b.Post(t.Context(), chat.PostCall{Place: channel, Post: chat.Post{Key: "first", Parts: []chat.Part{{Typed: "first"}}}}, nil)
	b.place = channel
	b.place.Thread = out.Messages[0]
	return b
}

// show runs ShowWork until it ends by itself or the test cancels it, and returns what it shows next.
func (b *bench) show(shown map[string]int, again bool) (stop func() map[string]int, done <-chan struct{}) {
	ctx, cancel := context.WithCancel(b.t.Context())
	end := make(chan struct{})
	var out map[string]int
	go func() {
		defer close(end)
		out, _ = b.a.showWork(ctx, Call[WorkCall]{Place: b.place, Call: WorkCall{Run: "run/a/b", Title: "Write the fix", Tasks: []engine.AgentTask{{ID: "t1"}}, Shown: shown}}, again, func() { b.beats.Add(1) }, func(m string, a ...any) { b.t.Log(m, a) })
	}()
	return func() map[string]int { cancel(); <-end; return out }, end
}

// works are the posts about what the agent does, oldest first.
func (b *bench) works() []chattest.Message {
	return slices.DeleteFunc(b.Posts(), func(m chattest.Message) bool { return !strings.HasPrefix(m.Key, workKey) })
}

func (b *bench) eventually(is func() bool) {
	b.t.Helper()
	require.Eventually(b.t, is, 10*time.Second, 10*time.Millisecond)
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

// TestWorkMessagesShowWhatAnAgentDoes has each stretch of an agent's work in a post of its own, shows only the words
// and one input of each call, and keeps the agent's last words, its reasoning, results and other inputs out.
func TestWorkMessagesShowWhatAnAgentDoes(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, item{thought: "secret thoughts"}, says("I'll start with the mailbox."), call("c1", "Read", "internal/engine/mailbox.go"), result("c1", false), call("c2", "Bash", "go test ./..."))
	stop, _ := b.show(nil, false)
	b.eventually(func() bool { return len(b.works()) == 1 })
	first := b.works()[0]
	require.Equal(t, "work/t1/0", first.Key)
	require.Equal(t, []chat.Tool{{Name: "Read", Input: "internal/engine/mailbox.go", Mark: chat.Did}, {Name: "Bash", Input: "go test ./...", Mark: chat.Working}}, toolsOf(first))
	require.Equal(t, "I'll start with the mailbox.", wordsOf(first))
	require.True(t, first.Post.Parts[1].Quote, "the agent's words are a quote")
	require.Contains(t, lineOf(first.Post.Parts[0].Line), "Write the fix · started at ", "the first message of a turn names the piece of work")

	// A stretch that comes sooner than the pace joins the newest post (TestAFastStretchJoinsTheNewestPost).
	time.Sleep(300 * time.Millisecond)
	b.agent.add(taskWorking, result("c2", true), says("The test fails. Now the fix."), call("c3", "Edit", "mailbox.go"))
	b.eventually(func() bool { return len(b.works()) == 2 })
	b.agent.add(taskDone, result("c3", false), says(`{"the":"answer, not shown"}`))
	b.eventually(func() bool { return toolsOf(b.works()[1])[0].Mark == chat.Did })
	shown := stop()
	require.Equal(t, map[string]int{"t1": 5}, shown)
	all := b.works()
	require.Len(t, all, 2)
	require.Equal(t, chat.Failed, toolsOf(all[0])[1].Mark)
	require.Equal(t, "work/t1/3", all[1].Key)
	require.Equal(t, "The test fails. Now the fix.", wordsOf(all[1]))
	require.Empty(t, all[1].Post.Parts[0].Line, "the next message of one turn names nothing")
	raw, _ := json.Marshal(all)
	for _, hidden := range []string{"secret", "answer, not shown", "Agent", "coder"} {
		require.NotContains(t, string(raw), hidden)
	}
}

func lineOf(l []chat.Piece) (out string) {
	for _, p := range l {
		out += p.Text
	}
	return out
}

// TestManyCallsAreOnePost has 200 calls without words in the one post that the first call began.
func TestManyCallsAreOnePost(t *testing.T) {
	b := newBench(t)
	for i := range 200 {
		b.agent.add(taskWorking, call(fmt.Sprint("c", i), "Read", fmt.Sprint("f", i)), result(fmt.Sprint("c", i), false))
	}
	stop, _ := b.show(nil, false)
	b.eventually(func() bool { return len(b.works()) == 1 && len(toolsOf(b.works()[0])) == maxTools })
	stop()
	all := b.works()
	require.Len(t, all, 1)
	require.Equal(t, 180, all[0].Post.Parts[1].Before)
	require.Equal(t, "f199", toolsOf(all[0])[maxTools-1].Input)
}

// TestASecretOverTheLimitStaysHidden has an AWS key across the 150-character cut of an input, and one in the words. A
// cut of the input before the masking would leave the start of the key, which no pattern knows.
func TestASecretOverTheLimitStaysHidden(t *testing.T) {
	const token = "AKIAIOSFODNN7EXAMPLE"
	w := &workShow{c: Call[WorkCall]{}}
	command := "echo " + strings.Repeat("x", 130) + " " + token
	talk := strings.Repeat("y ", 895) + token + strings.Repeat(" z", 200)
	require.Greater(t, strings.Index(command, token), maxInput-15)
	require.Less(t, strings.Index(command, token), maxInput)
	require.Less(t, strings.Index(talk, token), wordsStart)
	require.Greater(t, strings.Index(talk, token)+len(token), wordsStart)
	parts := w.parts(&showing{}, []kagent.Work{{Text: talk}, {Call: &kagent.ToolUse{Name: "Bash", Input: command}}}, time.Now(), false)
	raw, _ := json.Marshal(parts)
	require.Contains(t, string(raw), "•••")
	require.NotContains(t, string(raw), "AKIA")
	require.NotContains(t, string(raw), "IOSF")
}

// TestAWorkerThatDiesBetweenAPostAndItsAnswer has the answer to the first post get lost and the worker stop. The next
// ShowWork finds the post in the thread, and goes on with it, so no second one comes (and none is lost).
func TestAWorkerThatDiesBetweenAPostAndItsAnswer(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, says("First."), call("c1", "Read", "a"), result("c1", false), call("c2", "Read", "b"))
	b.Fail("Post", chattest.Fault{Lost: true})
	stop, _ := b.show(nil, false)
	b.eventually(func() bool { return len(b.works()) == 1 })
	shown := stop()
	require.Equal(t, map[string]int{"t1": 0}, shown, "nothing was seen done")
	b.agent.add(taskWorking, result("c2", false), says("Second."), call("c3", "Read", "c"))
	stop, _ = b.show(shown, true)
	// A restarted ShowWork joins what is new to the post that it found, which it can't tell how late it is.
	b.eventually(func() bool { return len(toolsOf(b.works()[0])) == 3 && toolsOf(b.works()[0])[1].Mark == chat.Did })
	stop()
	keys := map[string]int{}
	for _, m := range b.works() {
		keys[m.Key]++
	}
	require.Equal(t, 1, keys["work/t1/0"], "the post of the first try is the only one")
}

// TestALostAnswerPostsOnce has the answer to a post get lost while ShowWork goes on. Its second try waits until the first
// can no longer show up, and then finds it.
func TestALostAnswerPostsOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the chat service to settle")
	}
	t.Parallel()
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"), result("c1", false))
	b.Fail("Post", chattest.Fault{Lost: true})
	stop, _ := b.show(nil, false)
	b.eventually(func() bool { return len(b.works()) == 1 })
	time.Sleep(chattest.Settles + 8*time.Second)
	stop()
	require.Len(t, b.works(), 1)
	require.Equal(t, 2, b.Calls("Post"), "the thread's first message and the lost try: the second try found its post and sent nothing")
	require.GreaterOrEqual(t, b.Calls("ReadThread"), 2, "the second try looked")
}

// TestARateLimitIsHonoured waits as long as the chat service says, for a post and then for a change.
func TestARateLimitIsHonoured(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"))
	b.Fail("Post", chattest.Limited(600*time.Millisecond))
	stop, _ := b.show(nil, false)
	time.Sleep(450 * time.Millisecond)
	require.Equal(t, 2, b.Calls("Post"), "no try before the wait is over, and one for the thread's first message")
	b.eventually(func() bool { return len(b.works()) == 1 })
	b.Fail("Change", chattest.Limited(600*time.Millisecond))
	b.agent.add(taskWorking, result("c1", false))
	b.eventually(func() bool { return b.Calls("Change") == 1 })
	time.Sleep(450 * time.Millisecond)
	require.Equal(t, 1, b.Calls("Change"), "no try before the wait is over")
	b.eventually(func() bool { return toolsOf(b.works()[0])[0].Mark == chat.Did })
	stop()
}

// TestAHungCallDoesNotHoldUpTheWork has the chat service hang on a change and kagent on a read. ShowWork keeps
// heartbeating, and ends soon after the workflow cancels it.
func TestAHungCallDoesNotHoldUpTheWork(t *testing.T) {
	for name, hang := range map[string]func(b *bench, release chan struct{}){
		"chat":   func(b *bench, release chan struct{}) { b.Always("Change", chattest.Fault{Hold: release}) },
		"kagent": func(b *bench, release chan struct{}) { b.agent.hold = release },
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.agent.add(taskWorking, call("c1", "Read", "a"))
			stop, _ := b.show(nil, false)
			if name == "chat" {
				b.eventually(func() bool { return len(b.works()) == 1 })
			}
			release := make(chan struct{})
			defer close(release)
			hang(b, release)
			b.agent.add(taskWorking, result("c1", false))
			before := b.beats.Load()
			time.Sleep(2500 * time.Millisecond)
			require.GreaterOrEqual(t, b.beats.Load()-before, int32(2), "it heartbeats while a call hangs")
			began := time.Now()
			stop()
			require.Less(t, time.Since(began), stopBy+2*time.Second)
		})
	}
}

// TestAFastStretchJoinsTheNewestPost has a text after a call come sooner than a post may, so it joins the post that is there
// and doesn't make a second.
func TestAFastStretchJoinsTheNewestPost(t *testing.T) {
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"), result("c1", false))
	stop, _ := b.show(nil, false)
	b.eventually(func() bool { return len(b.works()) == 1 })
	b.agent.add(taskWorking, says("Then this."), call("c2", "Read", "b"), result("c2", false))
	b.eventually(func() bool { return len(toolsOf(b.works()[0])) == 2 })
	stop()
	require.Len(t, b.works(), 1)
	require.Equal(t, "Then this.", wordsOf(b.works()[0]))
}

// TestAWorkLeavesOneTrace has spans of the first calls of a ShowWork in the trace of what caused it, and of none of the
// calls that go on every few seconds.
func TestAWorkLeavesOneTrace(t *testing.T) {
	rec, before := tracetest.NewSpanRecorder(), otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	const cause = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	b := newBench(t)
	b.agent.add(taskWorking, call("c1", "Read", "a"))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = b.a.showWork(ctx, Call[WorkCall]{Place: b.place, Cause: cause, Call: WorkCall{Run: "run/a/b", Tasks: []engine.AgentTask{{ID: "t1"}}}}, false, func() {}, func(string, ...any) {})
	}()
	b.eventually(func() bool { return len(b.works()) == 1 })
	for i := range 3 {
		b.agent.add(taskWorking, result(fmt.Sprint("c", i), false), call(fmt.Sprint("d", i), "Read", "b"))
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-done
	count := map[string]int{}
	for _, span := range rec.Ended() {
		if strings.HasPrefix(span.Name(), "chat thread ") {
			require.Equal(t, spanContext(cause).TraceID(), span.SpanContext().TraceID())
			count[span.Name()]++
		}
	}
	require.Equal(t, map[string]int{"chat thread read thread": 1, "chat thread post": 1}, count)
}
