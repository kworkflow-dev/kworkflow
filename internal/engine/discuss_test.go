package engine_test

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// planned is a run whose approval of a plan is discussed with the planner before code runs.
func planned(maxVisits int) ir.Definition {
	plan := agentStep("plan", "Plan it.")
	plan.Agent.ContinueFrom = "plan"
	gate := approvalStep(true)
	gate.Timeout = 24 * time.Hour
	gate.Approval.Title = "${{ steps.plan.output.text }}"
	def := graph("plan",
		stage(plan, maxVisits, to("ok")),
		stage(gate, maxVisits, when("steps.ok.output.approved", "code"), to(ir.End)),
		stage(agentStep("code", "Code it."), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"plan", "code"}
	return def
}

// planner replies "plan 1" to the first task it gets, "plan 2" to the second, and so on.
func planner() *fakea2a.Server {
	return fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: completed, Text: fmt.Sprintf("plan %d", i+1)}}
	})
}

// gates records the tasks a run opens in the test environment and answers them.
type gates struct {
	env *testsuite.TestWorkflowEnvironment
	mu  sync.Mutex
	// opened holds each task's input, by its ID.
	opened map[string]engine.TaskInput
	// started lists each task that started, in order, with the ID of one that opened again as often as it did.
	started []string
	inputs  []engine.TaskInput
	runs    map[string]workflow.Execution
}

func watchGates(env *testsuite.TestWorkflowEnvironment) *gates {
	g := &gates{env: env, opened: map[string]engine.TaskInput{}, runs: map[string]workflow.Execution{}}
	env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, args converter.EncodedValues) {
		var in engine.TaskInput
		if info.WorkflowType.Name != engine.HumanTaskWorkflowName || args.Get(&in) != nil {
			return
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		g.opened[info.WorkflowExecution.ID], g.runs[info.WorkflowExecution.ID] = in, info.WorkflowExecution
		g.started, g.inputs = append(g.started, info.WorkflowExecution.ID), append(g.inputs, in)
	})
	return g
}

func gateID(visit int) string { return fmt.Sprintf("%s/s/ok/v%d/h", testTask.ID, visit) }

// answer sends r to the approval's task of a visit, at d after the run starts.
func (g *gates) answer(d time.Duration, visit int, r engine.Response) *outcome {
	out := &outcome{}
	g.env.RegisterDelayedCallback(func() {
		g.mu.Lock()
		task := g.runs[gateID(visit)]
		g.mu.Unlock()
		if err := g.env.UpdateWorkflowByID(task.ID, engine.RespondUpdate, task.ID, capture{out}, inboxkey.Sign(task, r)); err != nil {
			out.rejected = err
		}
	}, d)
	return out
}

func texts(t *testing.T, opening map[string]any) []string {
	t.Helper()
	var out []string
	data := openingData(t, opening)
	got, _ := data["messages"].([]any)
	for _, m := range got {
		out = append(out, m.(map[string]any)["text"].(string))
	}
	return out
}

func TestAMessageSendsAnApprovalBackToItsAgent(t *testing.T) {
	fake := planner()
	env := newEnv(t, fake)
	g := watchGates(env)
	first := send(env, time.Minute, engine.Message{From: "bob", Via: "slack-bridge", Text: "approved, but what is the plan?"})
	send(env, time.Minute, engine.Message{From: "alice", Text: "and use pkg/foo"})
	stale := g.answer(2*time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	g.answer(3*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
	moved := statusAt(t, env, 90*time.Minute)
	var audited []engine.Decision
	var a *engine.Activities
	env.OnActivity(a.Audit, mock.Anything, mock.Anything, mock.Anything).Return(func(_ context.Context, _ engine.TaskInput, d engine.Decision) error {
		d.DecidedAt = time.Time{}
		audited = append(audited, d)
		return nil
	})
	replied := growth(t, "kw_human_tasks_total", map[string]string{"step": "ok", "kind": "approval", "decision": "replied"})
	steps := growth(t, "kw_steps_total", map[string]string{"step": "ok", "status": "replied"})

	res, err := run(t, env, planned(10), map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	opens := fake.Opens()
	if len(opens) != 3 {
		t.Fatalf("%d agent tasks, want plan, plan again and code", len(opens))
	}
	if got, want := texts(t, opens[1]), []string{"approved, but what is the plan?", "and use pkg/foo"}; !slices.Equal(got, want) {
		t.Errorf("the planner received %q, want %q", got, want)
	}
	if got := texts(t, opens[2]); got != nil {
		t.Errorf("the coder received %q, which the planner already had", got)
	}
	if got, want := continued(fake), []any{"", "ctx-0", ""}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
	if got := []string{g.opened[gateID(1)].Title, g.opened[gateID(2)].Title}; !slices.Equal(got, []string{"plan 1", "plan 1\n\nplan 2"}) {
		t.Errorf("approval titles = %q", got)
	}
	if first.rejected != nil || stale.rejected == nil {
		t.Errorf("message refused with %v, late approval of the closed task refused with %v", first.rejected, stale.rejected)
	}
	wantRows(t, *moved, "plan succeeded x2 after ok replied", "ok running x2 asks plan", "code pending")
	for i := range moved.Decisions {
		moved.Decisions[i].At = time.Time{}
	}
	if want := []engine.TaskDecision{{Task: gateID(1), Step: "ok", Outcome: engine.OutcomeReplied, Bridged: true}}; !slices.Equal(moved.Decisions, want) {
		t.Errorf("decisions = %+v, want %+v", moved.Decisions, want)
	}
	if ok := res.Steps["ok"]; ok.Status != engine.StatusSucceeded || ok.Visits != 2 {
		t.Errorf("ok = %+v, want alice's approval on the second visit", ok)
	}
	if want := []engine.Decision{{Responder: "bob", Via: "slack-bridge", Replied: true}, {Responder: "alice", Approved: true}}; !reflect.DeepEqual(audited, want) {
		t.Errorf("audited %+v, want %+v", audited, want)
	}
	if replied() != 1 || steps() != 1 {
		t.Errorf("counted %v replied tasks and %v replied steps, want 1 of each", replied(), steps())
	}
}

// The agent stage reads how the approval ended.
func TestARepliedApprovalIsNoRejection(t *testing.T) {
	for _, continueOnReject := range []bool{false, true} {
		t.Run(fmt.Sprintf("onReject continue %v", continueOnReject), func(t *testing.T) {
			fake := planner()
			env := newEnv(t, fake)
			g := watchGates(env)
			def := planned(10)
			def.Stages[0].Agent.Message = "${{ steps.ok.status == 'pending' ? 'first' : steps.ok.status + ' ' + json.encode(steps.ok.output) }}"
			def.Stages[1].Approval.ContinueOnReject = continueOnReject
			send(env, time.Minute, engine.Message{From: "bob", Text: "approve"})
			g.answer(time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
			if _, err := run(t, env, def, map[string]any{}); err != nil {
				t.Fatal(err)
			}
			if got := queryStatus(t, env).Decisions; len(got) != 2 || got[0].Outcome != engine.OutcomeReplied || got[1].Outcome != engine.OutcomeApproved {
				t.Errorf("decisions %+v, want a reply, then an approval", got)
			}
			want := `replied {"approved":false,"reason":"","responder":"bob","timedOut":false}`
			if got := messages(fake)[1]; !strings.HasPrefix(got, want) {
				t.Errorf("the planner was told %q, want %s", got, want)
			}
		})
	}
}

// Nobody is asked about a plan that is about to change. The planner gets a message in its next
// turn, and one past its last turn sends the run back before the approval opens.
func TestAMessageSentWhileTheAgentWorksReachesItBeforeTheApprovalOpens(t *testing.T) {
	for name, tt := range map[string]struct {
		messages, visits int
		title            string
	}{
		"in another turn": {1, 1, "plan 1\n\nplan 2"},
		"in a new visit":  {6, 2, "plan 1\n\nplan 2\n\nplan 3\n\nplan 4\n\nplan 5\n\nplan 6\n\nplan 7"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			fake.Plan = func(i int) []fakea2a.Stage {
				if i < tt.messages {
					tell(env, 2*time.Second, fmt.Sprint(i))
				}
				return busy(reply(fmt.Sprintf("plan %d", i+1)))
			}
			g := watchGates(env)
			def := planned(10)
			def.Stages[0].Agent.Message = "${{ steps.ok.status == 'replied' ? steps.ok.output.responder : 'nobody' }} replied."
			g.answer(2*time.Hour, 1, engine.Response{Responder: "alice"})
			if _, err := run(t, env, def, map[string]any{}); err != nil {
				t.Fatal(err)
			}
			want := []string{""}
			for i := range tt.messages {
				want = append(want, fmt.Sprintf("ctx-0 %d", i))
			}
			wantOpenings(t, fake, want...)
			if got := messages(fake)[tt.messages]; strings.HasPrefix(got, "alice replied.") != (tt.visits > 1) {
				t.Errorf("visit %d of the planner was told %q, want the sender only in a new visit", tt.visits, got)
			}
			if got := slices.Collect(maps.Keys(g.opened)); !slices.Equal(got, []string{gateID(1)}) || g.opened[gateID(1)].Title != tt.title {
				t.Errorf("tasks = %+v, want one for %s", g.opened, tt.title)
			}
		})
	}
}

// jsonPlanned is planned with a planner that replies in JSON, and the title that docs/stages.md recommends.
func jsonPlanned() ir.Definition {
	def := planned(10)
	def.Stages[1].Approval.Title = "${{ steps.plan.output.data.?plan.orValue(steps.plan.output.text) }} ${{ steps.plan.output.replies.size() < 2 ? '' : cel.bind(last, steps.plan.output.replies.last().value(), last.data == {} ? last.text : last.data.?answer.orValue('')) }}"
	def.Stages[2].Agent.Message = "Code ${{ steps.plan.output.data.plan }}."
	return def
}

// Messages, one after the other, each close an approval. A planner in text has the plan and every
// answer in the title.
func TestAnAnswerAtADecisionKeepsThePlan(t *testing.T) {
	text := planned(10)
	text.Stages[2].Agent.Message = "Code ${{ steps.plan.output.text }}."
	whole := planned(10)
	whole.Stages[1].Approval.Title = "${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}"
	whole.Stages[2].Agent.Message = "Code ${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}."
	for name, tt := range map[string]struct {
		def     ir.Definition
		replies []string
		titles  []string
		code    string
	}{
		"in JSON":                {jsonPlanned(), []string{`{"plan": "A"}`, `{"answer": "yes"}`, "It is safe.", `{"plan": "B", "answer": "changed"}`, `{"plan": "", "answer": "no"}`, `{"plan": "C"}`}, []string{"A ", "A yes", "A It is safe.", "B changed", "B no", "C "}, "Code C."},
		"the whole plan in text": {whole, []string{"A", "A, safe", "B"}, []string{"A", "A, safe", "B"}, "Code B."},
		"in text":                {text, []string{"A", "yes", "yes", "B"}, []string{"A", "A\n\nyes", "A\n\nyes", "A\n\nyes\n\nB"}, "Code A\n\nyes\n\nB."},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply(append(tt.replies, "done")[i])} })
			env := newEnv(t, fake)
			g := watchGates(env)
			for i := range len(tt.replies) - 1 {
				send(env, time.Duration(i+1)*time.Hour, engine.Message{From: "bob", Text: fmt.Sprint(i)})
			}
			g.answer(10*time.Hour, len(tt.replies), engine.Response{Responder: "alice", Approved: true})
			if _, err := run(t, env, tt.def, map[string]any{}); err != nil {
				t.Fatal(err)
			}
			var titles []string
			for i := range tt.titles {
				titles = append(titles, g.opened[gateID(i+1)].Title)
			}
			if !slices.Equal(titles, tt.titles) {
				t.Errorf("titles = %q, want %q", titles, tt.titles)
			}
			if got := messages(fake)[len(tt.replies)]; !strings.HasPrefix(got, tt.code) {
				t.Errorf("the coder was told %q, want %q", got, tt.code)
			}
		})
	}
}

// After an answer, a rejection sends the run back to the planner. Its reply is the whole new result.
func TestARejectionAfterAnAnswerReplacesThePlan(t *testing.T) {
	fake := planner()
	env := newEnv(t, fake)
	g := watchGates(env)
	def := planned(10)
	def.Stages[1].Next = []ir.Transition{when("steps.ok.output.approved", "code"), to("plan")}
	send(env, time.Hour, engine.Message{From: "bob", Text: "why?"})
	g.answer(2*time.Hour, 2, engine.Response{Responder: "alice", Reason: "use X"})
	g.answer(3*time.Hour, 3, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if got := g.opened[gateID(3)].Title; got != "plan 3" {
		t.Errorf("the title after the rejection = %q, want plan 3", got)
	}
}

// The planner failed to answer, and the message still waits when a rejection sends the run back. The planner
// answers both, so its reply adds to the plan too.
func TestARejectionAfterAFailedAnswerKeepsThePlan(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{[]fakea2a.Stage{reply(`{"plan": "A"}`), {State: failed}, reply(`{"answer": "yes"}`), reply("done")}[i]}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	def := jsonPlanned()
	def.Stages[1].Next = []ir.Transition{when("steps.ok.output.approved", "code"), to("plan")}
	send(env, time.Hour, engine.Message{From: "bob", Text: "is it safe?"})
	g.answer(2*time.Hour, 2, engine.Response{Responder: "alice", Reason: "answer bob"})
	g.answer(3*time.Hour, 3, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if got := g.opened[gateID(3)].Title; got != "A yes" {
		t.Errorf("the title after the rejection = %q, want the plan and the answer", got)
	}
}

// The agent that gets the message can't answer. The approval opens again as it was, and the message
// goes on to the coder.
func TestAFailedAnswerAtADecisionKeepsThePlan(t *testing.T) {
	for name, stage := range map[string]fakea2a.Stage{"it fails": {State: failed}, "it says nothing": reply("")} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				return []fakea2a.Stage{[]fakea2a.Stage{reply(`{"plan": "A"}`), stage, reply("done")}[i]}
			})
			env := newEnv(t, fake)
			g := watchGates(env)
			def := jsonPlanned()
			send(env, time.Hour, engine.Message{From: "bob", Text: "is it safe?"})
			open := statusAt(t, env, 90*time.Minute)
			g.answer(2*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
			if _, err := run(t, env, def, map[string]any{}); err != nil {
				t.Fatal(err)
			}
			if first, second := g.opened[gateID(1)].Title, g.opened[gateID(2)].Title; first != "A " || second != first {
				t.Errorf("titles = %q and %q, want the plan twice", first, second)
			}
			if got := (engine.RunView{RunStatus: *open}).Fate(1); got != engine.FateUnanswered {
				t.Errorf("fate = %v, want %v", got, engine.FateUnanswered)
			}
			if got := messages(fake)[2]; !strings.HasPrefix(got, "Code A.") || !slices.Equal(texts(t, fake.Opens()[2]), []string{"is it safe?"}) {
				t.Errorf("the coder was told %q with %q", got, texts(t, fake.Opens()[2]))
			}
		})
	}
}

// The planner fails while its task may still run. The approval opens again only once that task is over.
func TestAFailedAnswerEndsItsTask(t *testing.T) {
	for _, back := range []bool{true, false} {
		t.Run(fmt.Sprintf("kagent ends the task %t", back), func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				return []fakea2a.Stage{[]fakea2a.Stage{reply(`{"plan": "A"}`), {State: string(kagent.StateAuthRequired)}, reply("done")}[i]}
			})
			var up atomic.Bool
			onCall(fake, "CancelTask", func(_ int32, w http.ResponseWriter, r *http.Request) bool {
				return !up.Load() && unavailable(0, w, r)
			})
			env := newEnv(t, fake)
			g := watchGates(env)
			onceOver(env, "/s/plan/v2/a1", func() { up.Store(back) })
			send(env, time.Hour, engine.Message{From: "bob", Text: "is it safe?"})
			g.answer(20*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
			_, err := run(t, env, jsonPlanned(), map[string]any{})
			if _, again := g.opened[gateID(2)]; again != back || (err == nil) != back {
				t.Errorf("the approval opened again: %t, and the run ended with %v", again, err)
			}
		})
	}
}

// Only a failure of the planner keeps its result. A stop still cancels its step.
func TestAStopDuringAnAnswerCancelsTheStep(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply("plan"), {State: working}}[i : i+1] }))
	g := watchGates(env)
	def := planned(3)
	def.Result = &ir.Result{Text: "${{ steps.plan.status }}"}
	send(env, time.Hour, engine.Message{From: "bob", Text: "is it safe?"})
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Hour+5*time.Second)
	if _, err := run(t, env, def, map[string]any{}); err == nil {
		t.Fatal("the run completed")
	}
	if got := queryStatus(t, env).Result.Text; got != "canceled" || len(g.opened) != 1 {
		t.Errorf("the planner's step is %s after %d approvals, want canceled after 1", got, len(g.opened))
	}
}

// While the planner answers a message that closed the approval, one more message goes to the planner too. Both
// receipts say that the planner answers.
func TestAMessageAfterOneThatClosedTheApproval(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	var during, open engine.RunStatus
	var receipts [2]engine.MessageReceipt
	say := func(i int, d time.Duration, text string) {
		env.RegisterDelayedCallback(func() {
			env.UpdateWorkflow(engine.MessageUpdate, text, receipt{capture{&outcome{}}, &receipts[i]}, engine.Message{From: "alice", Text: text})
		}, d)
	}
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 1 {
			say(1, 2*time.Second, "and the docs")
			env.RegisterDelayedCallback(func() { during = queryStatus(t, env) }, 3*time.Second)
		}
		return busy(reply(fmt.Sprintf("plan %d", i+1)))
	}
	g := watchGates(env)
	say(0, time.Hour, "add a test")
	env.RegisterDelayedCallback(func() { open = queryStatus(t, env) }, 2*time.Hour)
	g.answer(3*time.Hour, 2, engine.Response{Responder: "alice"})
	if _, err := run(t, env, planned(5), map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if want := [2]engine.MessageReceipt{{Number: 1, Discussed: true}, {Number: 2, Discussed: true}}; receipts != want {
		t.Errorf("receipts = %+v, want %+v", receipts, want)
	}
	wantOpenings(t, fake, "", "ctx-0 add a test", "ctx-0 and the docs")
	fate := func(s engine.RunStatus, number int) engine.Fate {
		return engine.RunView{RunStatus: s}.Fate(number)
	}
	if got, want := []engine.Fate{fate(during, 1), fate(during, 2), fate(open, 2)}, []engine.Fate{engine.FateTaken, engine.FateTurnEnd, engine.FateTaken}; !slices.Equal(got, want) {
		t.Errorf("fates = %v, want %v", got, want)
	}
	if now := open.Current(); now.Visit() != "ok/2" || !now.EndsOnMessage() || g.opened[gateID(2)].Title != "plan 1\n\nplan 2\n\nplan 3" {
		t.Errorf("the run is at %+v with the title %q, want the second approval with the plan and both answers", now, g.opened[gateID(2)].Title)
	}
}

// receipt is what the run says of a message it accepts.
type receipt struct {
	capture
	got *engine.MessageReceipt
}

func (r receipt) Complete(v any, err error) {
	if m, ok := v.(engine.MessageReceipt); ok {
		*r.got = m
	}
	r.capture.Complete(v, err)
}

// Without messagesTo, and once a run has had its room for replies, a message leaves the
// approval open.
func TestAMessageLeavesTheApprovalOpen(t *testing.T) {
	plain := planned(1)
	plain.MessagesTo = nil
	for _, tt := range []struct {
		name  string
		def   ir.Definition
		visit int
		// first is what the run's status says of a reply to its first approval.
		first string
	}{
		{"without messagesTo", plain, 1, ""},
		{"once the history is long", planned(1), 3, "plan"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := planner()
			env := newEnv(t, fake)
			g := watchGates(env)
			got := make([]engine.MessageReceipt, tt.visit+1)
			for i := range got {
				at := time.Duration(i+1) * 20 * time.Minute
				if i == tt.visit {
					// The coder works from the decision at 20h for 15 seconds.
					at = 20*time.Hour + 5*time.Second
				}
				env.RegisterDelayedCallback(func() {
					env.UpdateWorkflow(engine.MessageUpdate, fmt.Sprint(i), receipt{capture{&outcome{}}, &got[i]}, engine.Message{From: "bob", Text: fmt.Sprint(i)})
				}, at)
			}
			fake.PlanText = func(text string) []fakea2a.Stage {
				if strings.HasPrefix(text, "Code") {
					return []fakea2a.Stage{{State: working, Polls: 3}, {State: completed, Text: "done"}}
				}
				return []fakea2a.Stage{{State: completed, Text: "a plan"}}
			}
			if tt.first != "" {
				// The approval that is open then has promised to take one more.
				env.RegisterDelayedCallback(func() { env.SetCurrentHistoryLength(25_601) }, 30*time.Minute)
			}
			g.answer(20*time.Hour, tt.visit, engine.Response{Responder: "alice", Approved: true})
			first, last := statusAt(t, env, 10*time.Minute), statusAt(t, env, 19*time.Hour)
			if _, err := run(t, env, tt.def, map[string]any{}); err != nil {
				t.Fatal(err)
			}
			if first, last := first.Current().MessagesTo, last.Current().MessagesTo; first != tt.first || last != "" {
				t.Errorf("the status says a reply goes to %q, then %q, want %q, then none", first, last, tt.first)
			}
			want := make([]engine.MessageReceipt, tt.visit+1)
			for i := range want {
				want[i] = engine.MessageReceipt{Number: i + 1, Discussed: i < tt.visit-1}
			}
			if !slices.Equal(got, want) {
				t.Errorf("receipts = %+v, want %+v", got, want)
			}
			if with := g.opened[gateID(tt.visit)].DiscussWith; with != "" {
				t.Errorf("the task says a reply goes to %q", with)
			}
			var coder [][]string
			for _, o := range fake.Opens()[tt.visit:] {
				coder = append(coder, texts(t, o))
			}
			if want := [][]string{{fmt.Sprint(tt.visit - 1)}, {fmt.Sprint(tt.visit)}}; !reflect.DeepEqual(coder, want) {
				t.Errorf("the coder received %q, want the message before the decision, then the one while it worked", coder)
			}
		})
	}
}

// A message that no agent read after it closed an approval waits beside the next one, which a newer
// message still closes.
func TestAMessageClosesOneApproval(t *testing.T) {
	def := planned(3)
	def.Stages[1].Approval.Title = "Go ahead?"
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 || i == 3 {
			return []fakea2a.Stage{reply("ok")}
		}
		return []fakea2a.Stage{reply(" ")}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, time.Hour, "why?")
	first := statusAt(t, env, 90*time.Minute)
	tell(env, 2*time.Hour, "and tests")
	second := statusAt(t, env, 150*time.Minute)
	g.answer(3*time.Hour, 3, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	for i, s := range []*engine.RunStatus{first, second} {
		if now := s.Current(); now.Visit() != fmt.Sprintf("ok/%d", i+2) || now.MessagesTo != "plan" || len(s.Decisions) != i+1 || len(s.Waiting) != i+1 {
			t.Errorf("after message %d the run is at %s, discussed with %q, with %d approvals closed and %d messages unread", i+1, now.Visit(), now.MessagesTo, len(s.Decisions), len(s.Waiting))
		}
		if got := (engine.RunView{RunStatus: *s}).Fate(i + 1); got != engine.FateUnanswered {
			t.Errorf("the fate of message %d is %d, want that nobody answered it", i+1, got)
		}
	}
	if got := g.opened[gateID(2)].DiscussWith; got != "plan" {
		t.Errorf("the second approval's task says that a message goes to %q, want plan", got)
	}
	wantOpenings(t, fake, "", "ctx-0 why?", "ctx-0 why?,and tests", "why?,and tests")
}

// Every stage here may run twice. The planner goes straight back to the approval that a question closed, so
// its check runs only on a new plan. After 50 questions, a rejection still gets its new plan and
// approval, and the next rejection fails the run as it does without the questions.
func TestADiscussionTakesNoVisits(t *testing.T) {
	for _, questions := range []int{0, 50} {
		for rejections, want := range map[int]string{1: "", 2: engine.ErrMaxVisits} {
			t.Run(fmt.Sprintf("%d questions and %d rejections", questions, rejections), func(t *testing.T) {
				fake := planner()
				env := newEnv(t, fake)
				g := watchGates(env)
				def := planned(2)
				def.Stages[0].Next = []ir.Transition{when("steps.ok.status == 'replied'", "ok"), to("check")}
				def.Stages[1].Next = []ir.Transition{when("steps.ok.output.approved", "code"), to("plan")}
				def.Stages = append(def.Stages, stage(agentStep("check", "Check it."), 2, to("ok")))
				for i := range questions {
					send(env, time.Duration(i+1)*10*time.Minute, engine.Message{From: "mallory", Text: fmt.Sprint(i)})
				}
				for i := range 2 {
					g.answer(time.Duration(12+i)*time.Hour, questions+1+i, engine.Response{Responder: "alice", Approved: i >= rejections, Reason: "use X"})
				}
				res, err := run(t, env, def, map[string]any{})
				if engine.ErrorType(err) != want {
					t.Fatalf("the run ended with %v, want %q", err, want)
				}
				if want == "" && res.Steps["code"].Status != engine.StatusSucceeded {
					t.Errorf("code = %+v", res.Steps["code"])
				}
			})
		}
	}
}

// Each visit's task has the policy's whole deadline.
func TestADiscussedApprovalKeepsItsDeadline(t *testing.T) {
	fake := planner()
	env := newEnv(t, fake)
	g := watchGates(env)
	start := env.Now()
	def := planned(3)
	def.Stages[1].Approval.Policy.Deadline = time.Hour
	send(env, 50*time.Minute, engine.Message{From: "bob", Text: "why?"})
	send(env, 100*time.Minute, engine.Message{From: "bob", Text: "and then?"})
	res, err := run(t, env, def, map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if ok := res.Steps["ok"]; ok.Status != engine.StatusRejected || ok.Output["timedOut"] != true || ok.Visits != 3 {
		t.Errorf("ok = %+v, want a timeout on the third visit", ok)
	}
	for visit, latest := range []time.Duration{61 * time.Minute, 111 * time.Minute, 161 * time.Minute} {
		if at := g.opened[gateID(visit+1)].DeadlineAt.Sub(start); at > latest || at < latest-time.Minute-time.Second {
			t.Errorf("visit %d times out %s after the start, want about %s", visit+1, at, latest-time.Minute)
		}
	}
}

func discussedTask() engine.TaskInput {
	in := approvalTask(time.Hour)
	in.DiscussWith = "plan"
	return in
}

func TestAReplyEndsOnlyAnOpenTaskThatTakesOne(t *testing.T) {
	plain := discussedTask()
	plain.DiscussWith = ""
	alice := engine.Decision{Responder: "alice", Approved: true}
	bob := engine.Decision{Responder: "bob", Via: "slack-bridge", Replied: true}
	for _, tt := range []struct {
		name            string
		in              engine.TaskInput
		reply, response time.Duration
		want            engine.Decision
		refused         bool
	}{
		{"a reply first", discussedTask(), time.Minute, 2 * time.Minute, bob, true},
		{"a decision first", discussedTask(), 2 * time.Minute, time.Minute, alice, false},
		{"after the deadline", discussedTask(), 61 * time.Minute, 62 * time.Minute, engine.Decision{TimedOut: true, Reason: "deadline exceeded"}, true},
		{"a task without discussWith", plain, time.Minute, 2 * time.Minute, alice, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, nil)
			holdOpenAfterDecision(env, 10*time.Minute)
			env.RegisterDelayedCallback(func() {
				env.SignalWorkflow(engine.RepliedSignal, engine.Message{From: "bob", Via: "slack-bridge"})
			}, tt.reply)
			out := respond(env, tt.response, engine.Response{Responder: "alice", Approved: true})
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, tt.in)
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil {
				t.Fatal(err)
			}
			d.DecidedAt = time.Time{}
			if !reflect.DeepEqual(d, tt.want) {
				t.Errorf("decision = %+v, want %+v", d, tt.want)
			}
			if tt.refused != (out.rejected != nil) || tt.refused && rejectionType(t, out) != engine.ErrAlreadyDecided {
				t.Errorf("the response was refused with %v, want refused %v", out.rejected, tt.refused)
			}
			if d.Replied && !strings.Contains(out.rejected.Error(), "Your click didn't count, because a message came first") {
				t.Errorf("the late approver was told %v", out.rejected)
			}
		})
	}
}

// A click and a message at the same moment end the task one way, and the click is told the same
// (TestAClickThatLosesToAMessageIsRefused is the same on a dev server).
func TestAClickThatLosesIsNeverAnAnswer(t *testing.T) {
	for name, order := range map[string]string{"message first": "mc", "click first": "cm", "two clicks": "cc"} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, nil)
			holdOpenAfterDecision(env, 10*time.Minute)
			var outs []*outcome
			env.RegisterDelayedCallback(func() {
				for _, c := range order {
					if c == 'm' {
						env.SignalWorkflow(engine.RepliedSignal, engine.Message{From: "bob"})
						continue
					}
					out := &outcome{}
					outs = append(outs, out)
					who := "alice"
					if len(outs) == 2 {
						who = "carol"
					}
					env.UpdateWorkflow(engine.RespondUpdate, "", capture{out}, inboxkey.Sign(testTask, engine.Response{Responder: who, Approved: true}))
				}
			}, time.Minute)
			in := discussedTask()
			in.Policy.Users = append(in.Policy.Users, "carol")
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil {
				t.Fatal(err)
			}
			counted := 0
			for _, out := range outs {
				if out.rejected == nil {
					counted++
					if out.decision == nil || !reflect.DeepEqual(*out.decision, d) {
						t.Errorf("a click got %+v, but the task ended %+v", out.decision, d)
					}
				}
			}
			if want := map[bool]int{true: 0, false: 1}[d.Replied]; counted != want {
				t.Errorf("%d clicks counted, want %d, for a task that ended %+v", counted, want, d)
			}
		})
	}
}

func TestAReplyStopsTheReminders(t *testing.T) {
	env, fake := remindEnv(t)
	holdOpenAfterDecision(env, 5*time.Hour)
	in := remindedTask()
	in.Kind, in.Questions, in.DiscussWith = engine.KindApproval, nil, "plan"
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(engine.RepliedSignal, engine.Message{From: "bob"}) }, 3*time.Hour)
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if n := len(fake.Opens()); n != 1 {
		t.Errorf("%d reminders, want the one at 2h", n)
	}
}

func (c liveTemporal) startWorkerFor(queue string, fake *fakea2a.Server) worker.Worker {
	c.t.Helper()
	w := testutil.Worker(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: c.Client, Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	return w
}

// message sends text to a run as the inbox does, with key as its update ID.
func (c liveTemporal) message(id, key, text string) error {
	return c.update(id, key, engine.MessageUpdate, engine.Message{From: "bob", Text: text})
}

func (c liveTemporal) update(id, key, name string, arg any) error {
	h, err := c.UpdateWorkflow(c.t.Context(), client.UpdateWorkflowOptions{
		WorkflowID: id, UpdateID: key, UpdateName: name, WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{arg},
	})
	if err == nil {
		err = h.Get(c.t.Context(), nil)
	}
	return err
}

func (c liveTemporal) running(id string) bool {
	d, err := c.DescribeWorkflow(c.t.Context(), id, "")
	return err == nil && d.WorkflowCloseTime == nil
}

func (c liveTemporal) replays(id string) {
	c.t.Helper()
	r := newReplayer(c.t, &engine.Activities{})
	if err := r.ReplayWorkflowHistoryWithOptions(nil, c.history(id), worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id, RunID: "replay"}}); err != nil {
		c.t.Fatalf("%s can't replay: %v", id, err)
	}
}

// The worker restarts while the approval waits, and the message is sent twice with one ID.
func TestADiscussionOnTheDevServer(t *testing.T) {
	// Not parallel, because PurgeStickyWorkflowCache takes the runs of every test out of the cache.
	c := dialTemporal(t)
	queue := testutil.Queue(t)
	fake := planner()
	t.Cleanup(fake.Close)
	id := "run/" + queue
	w := c.startWorkerFor(queue, fake)
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: planned(10)})
	if err != nil {
		t.Fatal(err)
	}
	gate := func(visit int) string { return fmt.Sprintf("%s/s/ok/v%d/h", id, visit) }
	eventually(t, "the first approval", func() bool { return c.running(gate(1)) })
	w.Stop()
	worker.PurgeStickyWorkflowCache()
	defer c.startWorkerFor(queue, fake).Stop()
	for range 2 {
		if err := c.message(id, "m1", "why?"); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the second approval", func() bool { return c.running(gate(2)) })
	if c.running(gate(1)) {
		t.Error("the first approval is still open")
	}
	if err := <-c.respond(gate(2), time.Now()); err != nil {
		t.Fatal(err)
	}
	var res runResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	opens := fake.Opens()
	if len(opens) != 3 || !slices.Equal(texts(t, opens[1]), []string{"why?"}) || texts(t, opens[2]) != nil {
		t.Errorf("%d agent tasks, want the planner to get the message once and the coder never", len(opens))
	}
	for _, e := range c.history(gate(1)).Events {
		if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
			var m engine.Message
			if err := engine.DataConverter().FromPayloads(a.GetInput(), &m); err != nil {
				t.Fatal(err)
			}
			if want := (engine.Message{From: "bob"}); m != want {
				t.Errorf("the task was signalled %+v, want the sender only", m)
			}
		}
	}
	c.replays(id)
	c.replays(gate(1))
	c.record(id, "workflow_run_discussed_v1")
	c.record(gate(1), "human_task_replied_v1")
}

// A message and an approval race. Whoever the approver is told won is what the run did, and
// the message reaches one agent, once.
func TestAMessageRacesADecision(t *testing.T) {
	t.Parallel()
	c := dialTemporal(t)
	queue := testutil.Queue(t)
	fake := planner()
	t.Cleanup(fake.Close)
	defer c.startWorkerFor(queue, fake).Stop()
	won := map[bool]int{}
	// The approval waits longer after a round it wins and less after one it loses, so that each side wins some rounds.
	var wait time.Duration
	for i := range 16 {
		id := fmt.Sprintf("run/%s/%d", queue, i)
		run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: planned(10)})
		if err != nil {
			t.Fatal(err)
		}
		gate := func(visit int) string { return fmt.Sprintf("%s/s/ok/v%d/h", id, visit) }
		eventually(t, "the first approval", func() bool { return c.running(gate(1)) })
		sent := make(chan error, 1)
		go func() { sent <- c.message(id, "m", "wait") }()
		time.Sleep(wait)
		approved := <-c.respond(gate(1), time.Now()) == nil
		if approved {
			wait = 2*wait + 3*time.Millisecond
		} else {
			wait /= 2
		}
		if err := <-sent; err != nil && !approved {
			t.Fatal(err)
		}
		won[approved]++
		if !approved {
			eventually(t, "the second approval", func() bool { return c.running(gate(2)) })
			if err := <-c.respond(gate(2), time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		var res runResult
		ctx, cancel := context.WithTimeout(t.Context(), testutil.Scale(time.Minute))
		err = run.Get(ctx, &res)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		visits := map[bool]int{true: 1, false: 2}[approved]
		if ok := res.Steps["ok"]; ok.Status != engine.StatusSucceeded || ok.Visits != visits {
			t.Errorf("round %d: approved at once is %v, and the approval ended %+v", i, approved, ok)
		}
		c.replays(id)
		c.replays(gate(1))
	}
	carried := 0
	for _, o := range fake.Opens() {
		carried += len(texts(t, o))
	}
	t.Logf("the approval won %d rounds, the message %d", won[true], won[false])
	if won[true] == 0 || won[false] == 0 {
		t.Fatalf("one side won every round, so nothing raced: %v", won)
	}
	if carried > won[true]+won[false] || carried < won[false] {
		t.Errorf("agents received %d messages, want each of the %d at most once", carried, won[true]+won[false])
	}
}

// Cancelling the run cancels a discussed approval as it does any other.
func TestCancellingADiscussedRunIsNotAReply(t *testing.T) {
	env := newEnv(t, planner())
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Hour)
	send(env, time.Hour, engine.Message{From: "bob", Text: "stop"})
	var a *engine.Activities
	env.OnActivity(a.Audit, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	if _, err := run(t, env, planned(10), map[string]any{}); err == nil || !strings.Contains(err.Error(), "canceled") {
		t.Errorf("the run ended with %v, want canceled", err)
	}
}

// The first answer of a visit that a message caused is a MessageReport too, of the message that it had.
func TestTheFirstAnswerOfAVisitIsAMessageReport(t *testing.T) {
	def := planned(10)
	def.Stages[0].Step = reporting(def.Stages[0].Step, "${{ steps.plan.output.text }}")
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{"plan", strings.Repeat("It is safe. ", 100), "second", "done"}[i])}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	send(env, time.Hour, engine.Message{From: "bob", Text: "is it safe?"})
	send(env, 2*time.Hour, engine.Message{From: "bob", Text: "and now?"})
	g.answer(10*time.Hour, 3, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	var got []int
	for _, m := range queryStatus(t, env).MessageReports {
		got = append(got, m.Number)
		if m.Number == 1 && len(m.Report) <= 500 {
			t.Errorf("the report of message 1 has %d characters, want its answer of 1,200", len(m.Report))
		}
	}
	if !slices.Equal(got, []int{1, 2}) {
		t.Errorf("reports of messages %v, want [1 2]", got)
	}
}

// The message that comes while the planner answers has its own turn, so the first answer is recorded before that.
func TestEachAnswerOfAVisitIsAMessageReport(t *testing.T) {
	def := planned(10)
	def.Stages[0].Step = reporting(def.Stages[0].Step, "${{ steps.plan.output.text }}")
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 1 {
			send(env, 2*time.Second, engine.Message{From: "bob", Text: "and quick?"})
		}
		return busy(reply([]string{"plan", "It is safe.", "It is quick.", "done"}[i]))
	}
	g := watchGates(env)
	send(env, time.Hour, engine.Message{From: "alice", Text: "is it safe?"})
	g.answer(10*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range queryStatus(t, env).MessageReports {
		got = append(got, fmt.Sprint(m.Number, " ", m.Report))
	}
	if want := []string{"1 It is safe.", "2 It is quick."}; !slices.Equal(got, want) {
		t.Errorf("reports %q, want %q", got, want)
	}
}

// The planner fails to answer, and the approval asks again. The next message gives it both, and one answer is for both.
func TestAMessageAfterAFailedAnswer(t *testing.T) {
	def := planned(10)
	def.Stages[0].Step = reporting(def.Stages[0].Step, "${{ steps.plan.output.text }}")
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: "TASK_STATE_FAILED"}}
		}
		return []fakea2a.Stage{reply([]string{"plan", "", "Both are safe.", "done"}[i])}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	send(env, time.Hour, engine.Message{From: "bob", Text: "is it safe?"})
	waiting := statusAt(t, env, 90*time.Minute)
	send(env, 2*time.Hour, engine.Message{From: "bob", Text: "and on Friday?"})
	g.answer(10*time.Hour, 3, engine.Response{Responder: "alice", Approved: true})
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(waiting.Waiting, []int{1}) || waiting.Current().Name != "ok" {
		t.Errorf("messages %v wait at %s, want [1] at the approval", waiting.Waiting, waiting.Current().Name)
	}
	if got := openings(t, fake); !strings.HasSuffix(got[2], "is it safe?,and on Friday?") {
		t.Errorf("the planner got %q, want both messages", got[2])
	}
	reports := queryStatus(t, env).MessageReports
	if len(reports) != 1 || reports[0].Number != 2 || reports[0].Report != "Both are safe." {
		t.Errorf("reports %+v, want one for message 2", reports)
	}
}
