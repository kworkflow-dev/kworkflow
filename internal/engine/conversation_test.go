package engine_test

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

var chat = engine.ConversationKey{Namespace: "ns", Agent: "agent", Key: "slack/T1/C1/1700000000.000100"}

type said struct {
	turn     int
	rejected error
}

type turnCapture struct{ out *said }

func (c turnCapture) Accept()        {}
func (c turnCapture) Reject(e error) { c.out.rejected = e }
func (c turnCapture) Complete(v any, err error) {
	c.out.rejected = err
	if n, ok := v.(int); ok {
		c.out.turn = n
	}
}

// say sends each of ms to the conversation at d after it starts, in one workflow task.
func say(env *testsuite.TestWorkflowEnvironment, at time.Duration, ms ...engine.Message) []*said {
	outs := make([]*said, len(ms))
	for i := range outs {
		outs[i] = &said{}
	}
	env.RegisterDelayedCallback(func() {
		for i, m := range ms {
			env.UpdateWorkflow(engine.MessageUpdate, fmt.Sprint(at, i), turnCapture{outs[i]}, m)
		}
	}, at)
	return outs
}

func from(text string) engine.Message { return engine.Message{From: "alice", Text: text} }

// converse runs the conversation from in until it ends, and returns its turns.
func converse(t *testing.T, env *testsuite.TestWorkflowEnvironment, in engine.ConversationInput) []engine.Turn {
	t.Helper()
	if in.ConversationKey == (engine.ConversationKey{}) {
		in.ConversationKey = chat
	}
	in.IdleTimeout = time.Hour
	env.ExecuteWorkflow(engine.ConversationWorkflowName, in)
	if !env.IsWorkflowCompleted() {
		t.Fatal("conversation did not end")
	}
	return turnsOf(t, env)
}

func turnsOf(t *testing.T, env *testsuite.TestWorkflowEnvironment) []engine.Turn {
	t.Helper()
	v, err := env.QueryWorkflow(engine.TurnsQuery, 0)
	if err != nil {
		t.Fatal(err)
	}
	var turns []engine.Turn
	if err := v.Get(&turns); err != nil {
		t.Fatal(err)
	}
	return turns
}

func states(turns []engine.Turn) []string {
	var out []string
	for _, tr := range turns {
		out = append(out, fmt.Sprintf("%d %s %s", tr.N, tr.State, tr.Reply))
	}
	return out
}

func allTaken(t *testing.T, outs []*said) {
	t.Helper()
	for i, o := range outs {
		if o.rejected != nil || o.turn == 0 {
			t.Fatalf("message %d: turn %d, error %v", i, o.turn, o.rejected)
		}
	}
}

func TestTwoTurnsContinueOneSession(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: fmt.Sprint("reply ", i)}} })
	env := newEnv(t, fake)
	first := say(env, time.Second, engine.Message{From: "alice", Via: "slack-bridge", Text: "deploy x"})
	second := say(env, time.Minute, engine.Message{From: "bob", Text: "and y"})
	turns := converse(t, env, engine.ConversationInput{})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("an idle conversation should end cleanly: %v", err)
	}
	allTaken(t, append(first, second...))
	if first[0].turn != 1 || second[0].turn != 2 {
		t.Errorf("turns = %d, %d, want 1, 2", first[0].turn, second[0].turn)
	}
	if got, want := continued(fake), []any{"", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
	if got, want := states(turns), []string{"1 done reply 0", "2 done reply 1"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
	if turns[0].From != "alice" || turns[0].Via != "slack-bridge" || turns[0].Text != "deploy x" || turns[1].From != "bob" || turns[1].Via != "" {
		t.Errorf("senders = %+v", turns)
	}
	if got := openingData(t, fake.Opens()[0]); got["from"] != "alice" || got["via"] != "slack-bridge" {
		t.Errorf("the agent got data %v, want the sender and the caller", got)
	}
	if got := messages(fake)[1]; !strings.HasPrefix(got, "and y") {
		t.Errorf("second opening = %q", got)
	}
}

func TestAMessageDuringATurnWaitsForTheNextTurn(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: working, Polls: 3}, {State: completed, Text: "first"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "second"}}
	})
	env := newEnv(t, fake)
	say(env, time.Second, from("one"))
	during := say(env, 6*time.Second, from("two"))
	var mid []engine.Turn
	env.RegisterDelayedCallback(func() { mid = turnsOf(t, env) }, 7*time.Second)
	turns := converse(t, env, engine.ConversationInput{})
	allTaken(t, during)
	if got, want := states(mid), []string{"1 working ", "2 waiting "}; !slices.Equal(got, want) {
		t.Errorf("during the first turn, turns = %v, want %v", got, want)
	}
	if got, want := states(turns), []string{"1 done first", "2 done second"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
	if got, want := continued(fake), []any{"", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
}

func TestALostSessionFallsBackToANewOne(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	say(env, time.Second, from("one"))
	env.RegisterDelayedCallback(func() { fake.DeleteSession("ctx-0") }, time.Minute)
	say(env, 2*time.Minute, from("two"))
	say(env, 3*time.Minute, from("three"))
	turns := converse(t, env, engine.ConversationInput{})
	if got, want := continued(fake), []any{"", "", "ctx-1"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
	if got := []bool{turns[0].NewSession, turns[1].NewSession, turns[2].NewSession}; !slices.Equal(got, []bool{false, true, false}) {
		t.Errorf("new sessions = %v, want only the second turn", got)
	}
}

func TestAToolApprovalAsksTheSender(t *testing.T) {
	fake := fakea2a.New(always(
		fakea2a.Stage{State: paused, Request: fakea2a.ToolApproval("call-1", "delete_file")},
		fakea2a.Stage{State: completed, Text: "deleted"},
	))
	env := newEnv(t, fake)
	var asked []engine.TaskInput
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		asked = append(asked, in)
		return &engine.Decision{Responder: "alice", Approved: true}, nil
	})
	say(env, time.Second, from("clean up"))
	turns := converse(t, env, engine.ConversationInput{})
	if len(asked) != 1 {
		t.Fatalf("asked %d times, want once", len(asked))
	}
	if a := asked[0]; a.Kind != engine.KindToolApproval || !slices.Equal(a.Policy.Users, []string{"alice"}) || len(a.Policy.Groups) != 0 ||
		a.Workflow != "agent" || a.Step != "turn-1" || a.Initiator != "alice" {
		t.Errorf("task = %+v, want a tool approval for alice alone", a)
	}
	if answers := fake.Answers(); len(answers) != 1 {
		t.Errorf("answers = %v, want the approval", answers)
	}
	if got, want := states(turns), []string{"1 done deleted"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
}

func TestAFailedTurnLeavesTheConversationOpen(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
	env := newEnv(t, fake)
	say(env, time.Second, from("one"))
	say(env, time.Minute, from("two"))
	turns := converse(t, env, engine.ConversationInput{})
	if turns[0].State != engine.TurnFailed || !strings.HasPrefix(turns[0].Error, engine.ErrAgentFailed+": ") {
		t.Errorf("first turn = %+v, want failed by the agent", turns[0])
	}
	if turns[1].State != engine.TurnDone {
		t.Errorf("second turn = %+v, want done", turns[1])
	}
}

func TestAnIdleConversationEnds(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	say(env, time.Second, from("one"))
	start := env.Now()
	converse(t, env, engine.ConversationInput{})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if took := env.Now().Sub(start); took < time.Hour || took > time.Hour+time.Minute {
		t.Errorf("the conversation ended %v after it started, want an hour after its last turn", took)
	}
}

func TestTheConversationRefusesWhatItCantTake(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	say(env, time.Second, from("first"))
	tooMany := make([]engine.Message, engine.MaxWaiting+1)
	for i := range tooMany {
		tooMany[i] = from(fmt.Sprint("m", i))
	}
	flood := say(env, 2*time.Second, tooMany...)
	bad := say(env, 3*time.Second,
		engine.Message{From: "alice", Text: " \n "},
		engine.Message{Text: "who?"},
		from(strings.Repeat("x", engine.MaxMessageSize)),
	)
	converse(t, env, engine.ConversationInput{TurnsPerRun: 1})
	allTaken(t, flood[:engine.MaxWaiting])
	if got := rejectionType(t, &outcome{rejected: flood[engine.MaxWaiting].rejected}); got != engine.ErrNoMoreMessages {
		t.Errorf("message %d was refused with %s, want %s", engine.MaxWaiting+1, got, engine.ErrNoMoreMessages)
	}
	for i, want := range []string{engine.ErrInvalidResponse, engine.ErrIneligible, engine.ErrInvalidResponse} {
		if got := rejectionType(t, &outcome{rejected: bad[i].rejected}); got != want {
			t.Errorf("bad message %d refused with %s, want %s", i, got, want)
		}
	}
}

func TestAConversationContinuesAsNewWithItsSession(t *testing.T) {
	const perRun = 12
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	ms := make([]engine.Message, perRun+1)
	for i := range ms {
		ms[i] = from(fmt.Sprint("m", i+1))
	}
	say(env, time.Second, ms...)
	converse(t, env, engine.ConversationInput{TurnTimeout: time.Minute, TurnsPerRun: perRun})
	can, ok := errors.AsType[*workflow.ContinueAsNewError](env.GetWorkflowError())
	if !ok {
		t.Fatalf("error = %v, want continue-as-new", env.GetWorkflowError())
	}
	var next engine.ConversationInput
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &next); err != nil {
		t.Fatal(err)
	}
	var carried []int
	for _, tr := range next.Turns {
		carried = append(carried, tr.N)
	}
	// The last 10 finished turns and the waiting one.
	if want := []int{3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}; !slices.Equal(carried, want) {
		t.Errorf("carried turns %v, want %v", carried, want)
	}
	if next.ContextID != "ctx-0" || next.Started != perRun+1 || next.ConversationKey != chat || next.TurnTimeout != time.Minute || next.TurnsPerRun != perRun {
		t.Errorf("carried %+v", next)
	}

	env = newEnv(t, fake)
	turns := converse(t, env, next)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if last := turns[len(turns)-1]; last.N != perRun+1 || last.State != engine.TurnDone {
		t.Errorf("the waiting turn after continue-as-new is %+v, want done", last)
	}
	if got := continued(fake); len(got) != perRun+1 || got[perRun] != "ctx-0" {
		t.Errorf("sessions = %v, want the carried turn to continue ctx-0", got)
	}
}

// A conversation on the dev server, through the calls the inbox makes: a tool approval in the
// first turn, a message that waits behind it, continue-as-new, an idle end, and a new
// conversation under the same key. hack/record-histories.sh sets KW_E2E_RECORD_DIR to keep
// the first run and the last one in testdata.
func TestAConversationOnTheDevServer(t *testing.T) {
	ns := "kworkflow-conv-" + strings.ToLower(rand.Text()[:8])
	c := liveTemporal{t, testutil.Temporal(t, client.Options{Namespace: ns, DataConverter: engine.DataConverter()})}
	if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), ns); err != nil {
		t.Fatal(err)
	}
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("call-1", "delete_file")}, {State: completed, Text: "deleted"}}
		}
		return []fakea2a.Stage{{State: completed, Text: fmt.Sprint("reply ", i)}}
	})
	t.Cleanup(fake.Close)
	w := worker.New(c.Client, engine.TaskQueue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	in := engine.ConversationInput{ConversationKey: chat, IdleTimeout: 3 * time.Second, TurnsPerRun: 2}
	id := chat.ID()
	send := func(m engine.Message, key string) int {
		t.Helper()
		n, err := engine.SendConversationMessage(t.Context(), c, in, m, key)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	read := func(until func([]engine.Turn, []engine.OpenTask) bool) ([]engine.Turn, []engine.OpenTask) {
		t.Helper()
		for range 300 {
			turns, tasks, err := engine.ReadConversation(t.Context(), c, chat, 0)
			if err != nil {
				t.Fatal(err)
			}
			if until(turns, tasks) {
				return turns, tasks
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("the conversation never got there")
		return nil, nil
	}

	if n := send(from("clean up"), "m1"); n != 1 {
		t.Fatalf("first message is turn %d", n)
	}
	first, err := c.DescribeWorkflow(t.Context(), id, "")
	if err != nil {
		t.Fatal(err)
	}
	_, tasks := read(func(_ []engine.Turn, tasks []engine.OpenTask) bool { return len(tasks) > 0 })
	if task := tasks[0]; task.Kind != engine.KindToolApproval || task.Step != "turn-1" || !slices.Equal(task.Assignees, []string{"user:alice"}) {
		t.Errorf("open task = %+v, want alice's tool approval in turn 1", task)
	}
	queued := engine.Message{From: "bob", Via: "slack-bridge", Text: "then tidy up"}
	if n, again := send(queued, "m2"), send(queued, "m2"); n != 2 || again != 2 {
		t.Errorf("a message during the turn is turn %d, and its retry %d, want 2 and 2", n, again)
	}
	if err := <-c.respond(tasks[0].ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	read(func(turns []engine.Turn, _ []engine.OpenTask) bool {
		return len(turns) == 2 && turns[1].State == engine.TurnDone
	})
	if n := send(from("and now"), "m3"); n != 3 {
		t.Errorf("the message after continue-as-new is turn %d, want 3", n)
	}
	turns, _ := read(func(turns []engine.Turn, _ []engine.OpenTask) bool {
		return len(turns) == 3 && turns[2].State == engine.TurnDone
	})
	if got, want := states(turns), []string{"1 done deleted", "2 done reply 1", "3 done reply 2"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
	if turns[1].From != "bob" || turns[1].Via != "slack-bridge" {
		t.Errorf("turn 2 = %+v, want bob through slack-bridge", turns[1])
	}
	if got, want := continued(fake), []any{"", "ctx-0", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}

	var last *client.WorkflowExecutionDescription
	for range 100 {
		if last, err = c.DescribeWorkflow(t.Context(), id, ""); err != nil {
			t.Fatal(err)
		}
		if last.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if last.Status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || last.WorkflowExecution.RunID == first.WorkflowExecution.RunID {
		t.Fatalf("the conversation is %v in run %s, want it completed after continuing as new", last.Status, last.WorkflowExecution.RunID)
	}
	r := worker.NewWorkflowReplayer()
	engine.Register(r, &engine.Activities{}, nil)
	for name, run := range map[string]string{"conversation_v1": first.WorkflowExecution.RunID, "conversation_idle_v1": last.WorkflowExecution.RunID} {
		h := c.runHistory(id, run)
		t.Logf("%s: %d events", name, len(h.Events))
		if err := r.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id, RunID: "replay"}}); err != nil {
			t.Fatalf("%s can't replay: %v", name, err)
		}
		c.recordHistory(h, id, name)
	}

	if n := send(from("hello again"), "m4"); n != 1 {
		t.Errorf("the first message after the idle end is turn %d, want 1 of a new conversation", n)
	}
	turns, _ = read(func(turns []engine.Turn, _ []engine.OpenTask) bool {
		return len(turns) == 1 && turns[0].State == engine.TurnDone
	})
	if turns[0].Reply != "reply 3" || continued(fake)[3] != "" {
		t.Errorf("the new conversation got %q in session %v, want a new task in a new session", turns[0].Reply, continued(fake)[3])
	}
}
