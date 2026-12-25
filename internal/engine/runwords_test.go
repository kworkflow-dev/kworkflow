package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

const aboutRun = "run/ns/wf/1"

// aboutTheRun is a conversation about aboutRun, and the environment it runs in.
func aboutTheRun(t *testing.T, stages func(int) []fakea2a.Stage) (*testsuite.TestWorkflowEnvironment, *fakea2a.Server, engine.ConversationInput) {
	fake := fakea2a.New(stages)
	return newEnv(t, fake), fake, engine.ConversationInput{
		ConversationKey: engine.RunConversationKey("ns", "agent", aboutRun), Run: aboutRun, TurnTimeout: engine.RunTurnTimeout}
}

func state(env *testsuite.TestWorkflowEnvironment, w engine.RunWords, err error) {
	env.OnActivity("ReadRunWords", mock.Anything, aboutRun).Return(w, err)
}

// toldRun is what a turn's message says of the run.
func toldRun(t *testing.T, opening string) (m struct {
	From, Text, Delivery string
	Run                  engine.RunWords
}) {
	t.Helper()
	if err := json.Unmarshal([]byte(opening[strings.LastIndex(opening, "\n")+1:]), &m); err != nil {
		t.Fatalf("the last line isn't JSON: %v\n%s", err, opening)
	}
	return m
}

func TestARunsTurnsShareNoSession(t *testing.T) {
	env, fake, in := aboutTheRun(t, replies)
	state(env, engine.RunWords{About: "issue #12", Now: "Write the fix: an agent works on it"}, nil)
	at := time.Second
	first := inThread("status?", 2, engine.ContextMessage{Author: "bob", Kind: engine.KindPerson, At: second(1), Text: "before"})
	held := inThread("why?", 4, engine.ContextMessage{Author: "bob", Kind: engine.KindPerson, At: second(1), Text: "before"})
	held.Held = true
	say(env, at, first)
	say(env, time.Minute, held)
	turns := converse(t, env, in)
	if got, want := states(turns), []string{"1 done reply 0", "2 done reply 1"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
	if got, want := continued(fake), []any{"", ""}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want a new one each", got)
	}
	opens := messages(fake)
	for i, open := range opens {
		if got := around(t, open).Messages; len(got) != 1 || got[0].Text != "before" {
			t.Errorf("turn %d got the context %+v, want all of it", i+1, got)
		}
		if got := toldRun(t, open).Run; got.About != "issue #12" || got.Now != "Write the fix: an agent works on it" {
			t.Errorf("turn %d got the run %+v", i+1, got)
		}
	}
	if a, b := toldRun(t, opens[0]).Delivery, toldRun(t, opens[1]).Delivery; !strings.Contains(a, "put this message in the run's queue") || !strings.Contains(a, "Stop ends the whole run for good") ||
		!strings.Contains(b, "kept this message out of the run") || !strings.Contains(b, "That button doesn't approve or reject") {
		t.Errorf("deliveries = %q and %q", a, b)
	}
}

func TestAFailedTurnAboutARun(t *testing.T) {
	for name, tt := range map[string]struct {
		stage fakea2a.Stage
		read  error
		want  string
	}{
		"the agent asks a person": {fakea2a.Stage{State: paused, Request: fakea2a.ToolApproval("call-1", "delete_file")}, nil, engine.ErrNoPolicy},
		"the agent is too slow":   {fakea2a.Stage{State: "TASK_STATE_WORKING", For: time.Hour}, nil, engine.ErrTimedOut},
		"nobody can read the run": {fakea2a.Stage{State: completed, Text: "I guess it's fine."}, errors.New("no worker"), ""},
	} {
		t.Run(name, func(t *testing.T) {
			env, fake, in := aboutTheRun(t, always(tt.stage))
			state(env, engine.RunWords{Now: "between two steps"}, tt.read)
			say(env, time.Second, from("status?"))
			turns := converse(t, env, in)
			if len(turns) != 1 || turns[0].State != engine.TurnFailed || (tt.want != "" && turns[0].ErrorType != tt.want) {
				t.Errorf("turns = %+v, want one that failed with %s", turns, tt.want)
			}
			if tt.read != nil && len(fake.Opens()) != 0 {
				t.Errorf("the agent got %q without the run's state", messages(fake))
			}
		})
	}
}

// The first agent never answers, and gives up a few seconds before its minute is over. The second gets
// what is left of it.
func TestAnAnswerNobodyWaitsForAsksNoAgent(t *testing.T) {
	env, fake, in := aboutTheRun(t, always(fakea2a.Stage{State: "TASK_STATE_WORKING", For: time.Hour}))
	state(env, engine.RunWords{Now: "between two steps"}, nil)
	say(env, time.Second, from("one"), from("two"), from("three"))
	turns := converse(t, env, in)
	if len(turns) != 3 {
		t.Fatalf("turns = %+v, want 3", turns)
	}
	for _, turn := range turns {
		if turn.State != engine.TurnFailed || turn.ErrorType != engine.ErrTimedOut {
			t.Errorf("turn = %+v, want it timed out", turn)
		}
	}
	if got := messages(fake); toldRun(t, got[len(got)-1]).Text == "three" {
		t.Error("the agent got the message whose time was over")
	}
}

func TestAMessageCanKeepTheApprovalOpen(t *testing.T) {
	def := planned(5)
	def.Agent = "lead"
	fake := planner()
	env := newEnv(t, fake)
	keep := func(text string) engine.Message {
		return engine.Message{From: "alice", Text: text, KeepApproval: true}
	}
	held := send(env, time.Hour, keep("is it safe?"))
	var open engine.RunStatus
	env.RegisterDelayedCallback(func() { open = queryStatus(t, env) }, time.Hour+time.Minute)
	send(env, 2*time.Hour, engine.Message{From: "alice", Text: "is it safe?"})
	var later engine.RunStatus
	env.RegisterDelayedCallback(func() { later = queryStatus(t, env) }, 3*time.Hour)
	_, _ = run(t, env, def, map[string]any{})

	if got := rejectionType(t, held); got != engine.ErrApprovalOpen {
		t.Errorf("rejection = %s, want %s", got, engine.ErrApprovalOpen)
	}
	if now := open.Current(); now == nil || now.Name != "ok" || now.Times != 1 || open.Messages != 0 || open.Agent != "lead" {
		t.Errorf("after a held message the run is %+v, want its first approval open and no message", open)
	}
	if now := later.Current(); now == nil || now.Name != "ok" || now.Times != 2 || later.Messages != 1 {
		t.Errorf("after the message the run is %+v, want a second approval", later)
	}

	t.Run("a run at any other step takes it", func(t *testing.T) {
		_, outs := gated(t, nil, keep("use the helper"))
		if outs[0].rejected != nil {
			t.Errorf("the message was refused: %v", outs[0].rejected)
		}
	})
}

func TestDescribeARun(t *testing.T) {
	now := second(100_000)
	ago := func(d time.Duration) *time.Time { at := now.Add(-d); return &at }
	view := engine.RunView{Status: "Running",
		Title: "issue #12: Fix the login", Unread: 1,
		Descriptions: map[string]string{"implement": "Write the fix", "ci": "Wait for the CI run"},
		Steps: []engine.StepState{
			{Name: "triage", Kind: ir.KindAgent, Status: engine.StatusSkipped},
			{Name: "implement", Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 2, Since: ago(time.Hour), Ended: ago(4 * time.Minute)},
			{Name: "checks", Kind: ir.KindParallel, Status: engine.StatusFailed, Times: 1, Of: 3, Done: 2, Failed: 1, Since: ago(time.Hour), Ended: ago(50 * time.Hour)},
			{Name: "ci", Kind: ir.KindWaitEvent, Status: engine.StatusRunning, Times: 1, Since: ago(30 * time.Second), Until: ago(-90 * time.Minute)},
			{Name: "merge", Kind: ir.KindApproval, Status: engine.StatusPending, Times: 1},
			{Name: "tidy", Kind: ir.KindAgent, Status: engine.StatusPending, Unlisted: true},
			{Name: "stuck", Kind: ir.KindApproval, Status: engine.StatusTimedOut, Times: 1, Unlisted: true},
		}}
	got := engine.Describe(view, now)
	want := engine.RunWords{
		About: "issue #12: Fix the login", Waiting: 1, NotShown: 1,
		Now: "Wait for the CI run: waits for this to happen, started less than a minute ago, gives up in 1 hour",
		Steps: []engine.StepWords{
			{Step: "triage", State: "skipped, because a condition of the workflow said it isn't needed this time"},
			{Step: "Write the fix", State: "the agent finished, and nobody checked its work in this step, ended 4 minutes ago, run number 2 of this step"},
			{Step: "checks", State: "failed, 2 of its 3 parts done and 1 failed, ended 2 days ago"},
			{Step: "Wait for the CI run", State: "waits for this to happen, started less than a minute ago, gives up in 1 hour"},
			{Step: "merge", State: "to do again, because the run went back to an earlier step"},
			{Step: "stuck", State: "ran out of time"},
		},
	}
	if a, b := asJSON(t, got), asJSON(t, want); a != b {
		t.Errorf("the run in words is\n%s\nwant\n%s", a, b)
	}

	one := func(s engine.StepState) string {
		return engine.Describe(engine.RunView{Steps: []engine.StepState{s}}, now).Steps[0].State
	}
	for want, s := range map[string]engine.StepState{
		"not started": {Status: engine.StatusPending},
		"waits for a person to approve or reject it, on the decision's own post or in the inbox, started 4 minutes ago": {Kind: ir.KindApproval, Status: engine.StatusRunning, Since: ago(4 * time.Minute)},
		"an agent works on it, started 4 minutes ago":                                                                   {Kind: ir.KindAgent, Status: engine.StatusRunning, Agents: 1, Since: ago(4 * time.Minute)},
		"an agent asked a person something and waits for the answer, started 4 minutes ago":                             {Kind: ir.KindAgent, Status: engine.StatusRunning, Since: ago(4 * time.Minute)},
		"approved": {Kind: ir.KindApproval, Status: engine.StatusSucceeded},
		"it happened, and you can't see how it came out": {Kind: ir.KindWaitEvent, Status: engine.StatusSucceeded},
		"not approved":                       {Kind: ir.KindApproval, Status: engine.StatusRejected},
		"a message sent it back for changes": {Kind: ir.KindApproval, Status: engine.StatusReplied},
		"nothing came in time":               {Kind: ir.KindWaitEvent, Status: engine.StatusTimedOut},
		"stopped":                            {Kind: ir.KindAgent, Status: engine.StatusCanceled},
	} {
		if got := one(s); got != want {
			t.Errorf("%+v in words = %q, want %q", s, got, want)
		}
	}
	for want, v := range map[string]engine.RunView{
		"the run is over: completed":             {Status: "Completed", Close: ago(0)},
		"stopping, because someone asked for it": {RunStatus: engine.RunStatus{Stopping: true}},
		"between two steps":                      {},
	} {
		if got := engine.Describe(v, now).Now; got != want {
			t.Errorf("now = %q, want %q", got, want)
		}
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestTheStateHoldsNoStepOutput(t *testing.T) {
	const secret = "s3cret"
	v := engine.RunView{ID: aboutRun, FailedStep: secret, FailureType: secret, Failure: secret, Workflow: secret,
		Decisions: []engine.TaskDecision{{Task: secret, Step: secret, Outcome: secret}},
		Steps:     []engine.StepState{{Name: "a", Status: engine.StatusFailed, DiscussWith: secret, Back: &engine.Return{From: secret}}}}
	if got := asJSON(t, engine.Describe(v, time.Now())); strings.Contains(got, secret) {
		t.Errorf("the state holds more than the run's title, steps and counts: %s", got)
	}
}

func TestTheStateOfALongRunIsBounded(t *testing.T) {
	v := engine.RunView{Descriptions: map[string]string{}}
	for i := range 3 * engine.MaxStateSteps {
		s := engine.StepState{Name: fmt.Sprint("s", i), Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 9}
		if i == 2*engine.MaxStateSteps {
			at := time.Now()
			s.Status, s.Since = engine.StatusRunning, &at
		}
		v.Steps, v.Descriptions[s.Name] = append(v.Steps, s), strings.Repeat("d", 76)+fmt.Sprint(1000+i)
	}
	got := engine.Describe(v, time.Now())
	now := fmt.Sprint(1000 + 2*engine.MaxStateSteps)
	if len(got.Steps) != engine.MaxStateSteps || got.NotShown != 2*engine.MaxStateSteps ||
		!slices.ContainsFunc(got.Steps, func(s engine.StepWords) bool { return strings.HasSuffix(s.Step, now) }) {
		t.Errorf("the state shows %d steps and leaves out %d, want %d around the one that runs", len(got.Steps), got.NotShown, engine.MaxStateSteps)
	}
	if n := len(asJSON(t, got)); n > 16<<10 {
		t.Errorf("the state is %d bytes", n)
	}
}

// The worker has one slot for activities. An agent works on the run's step for the whole test,
// and a message to the run still gets its answer. hack/record-histories.sh sets KW_E2E_RECORD_DIR
// to keep the conversation's history.
func TestARunsAgentOnTheDevServer(t *testing.T) {
	c, fake := conversationWorker(t, worker.Options{MaxConcurrentActivityExecutionSize: 1}, nil)
	var done atomic.Bool
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Write the fix") {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: done.Load}, {State: completed, Text: "s3cret output"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "The fix is under way."}}
	}
	def := definition(agentStep("implement", "Write the fix."))
	def.Agent = "lead"
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: aboutRun, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the step's agent to work", func() bool { return len(fake.Opens()) == 1 })

	k := engine.RunConversationKey("ns", "lead", aboutRun)
	in := engine.ConversationInput{ConversationKey: k, Run: aboutRun, IdleTimeout: time.Hour, TurnTimeout: engine.RunTurnTimeout}
	ask := func(text, id string) engine.Turn {
		n := c.send(in, from(text), id)
		var turns []engine.Turn
		eventually(t, "the answer to "+text, func() bool {
			var err error
			turns, err = engine.ReadConversation(t.Context(), c, k, n-1)
			return err == nil && len(turns) == 1 && turns[0].State != engine.TurnWaiting && turns[0].State != engine.TurnWorking
		})
		return turns[0]
	}
	if turn := ask("status?", "m1"); turn.Reply != "The fix is under way." {
		t.Fatalf("turn = %+v, want the agent's answer while the step works", turn)
	}
	if got := toldRun(t, messages(fake)[1]).Run.Now; !strings.HasPrefix(got, "implement: an agent works on it, started ") {
		t.Errorf("the agent heard that the run is %q", got)
	}
	done.Store(true)
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if turn := ask("and now?", "m2"); turn.State != engine.TurnDone {
		t.Fatalf("turn = %+v, want an answer", turn)
	}
	last := messages(fake)[2]
	if got := toldRun(t, last).Run.Now; got != "the run is over: completed" {
		t.Errorf("the agent heard that the run is %q", got)
	}
	if strings.Contains(last, "s3cret") {
		t.Errorf("the agent got a step's output: %s", last)
	}

	d, err := c.DescribeWorkflow(t.Context(), k.ID(), "")
	if err != nil {
		t.Fatal(err)
	}
	h := c.runHistory(k.ID(), d.WorkflowExecution.RunID)
	r := worker.NewWorkflowReplayer()
	engine.Register(r, &engine.Activities{}, nil)
	if err := r.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: k.ID(), RunID: "replay"}}); err != nil {
		t.Fatalf("the conversation can't replay: %v", err)
	}
	c.recordHistory(h, k.ID(), "conversation_run_v1")
}
