package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// reviewLoop is the compiler's golden review loop: implement, ci, review and approve,
// with implement going to stuck on its fifth visit.
func reviewLoop(t *testing.T) ir.Definition {
	t.Helper()
	data, err := os.ReadFile("../compiler/testdata/review-loop.json")
	if err != nil {
		t.Fatal(err)
	}
	var def ir.Definition
	if err := json.Unmarshal(data, &def); err != nil {
		t.Fatal(err)
	}
	return def
}

func graph(start string, stages ...ir.Stage) ir.Definition {
	def := definition()
	def.Version, def.Start, def.Stages = ir.GraphVersion, start, stages
	return def
}

func stage(step ir.Step, maxVisits int, next ...ir.Transition) ir.Stage {
	return ir.Stage{Step: step, Next: next, MaxVisits: maxVisits}
}

func to(stage string) ir.Transition { return ir.Transition{To: stage} }

func when(cond, stage string) ir.Transition { return ir.Transition{When: cond, To: stage} }

func named(name string, step ir.Step) ir.Step {
	step.Name = name
	return step
}

// mailbox stands in for the mailboxes: each new subscriber gets every buffered event for
// its value, as from a real mailbox (TestMailboxSendsASubscriberItHasNothingAgain).
type mailbox struct {
	env    *testsuite.TestWorkflowEnvironment
	mu     sync.Mutex
	buffer map[string][]map[string]any
	values []string
	paths  []string
	// known maps each subscriber's path to its value.
	known map[string]string
}

func newMailbox(env *testsuite.TestWorkflowEnvironment) *mailbox {
	m := &mailbox{env: env, buffer: map[string][]map[string]any{}, known: map[string]string{}}
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SubscribeInput) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.values = append(m.values, in.Value)
		m.paths = append(m.paths, in.Subscriber.Step)
		if held := m.buffer[in.Value]; len(held) > 0 && m.known[in.Subscriber.Step] == "" {
			env.SignalWorkflow(engine.WaitEventSignal, forwarded(in.Subscriber.Step, held...))
		}
		m.known[in.Subscriber.Step] = in.Value
		return nil
	})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	return m
}

// arrive buffers ev for value at d after the run starts, and forwards it to the run's
// subscribers for value.
func (m *mailbox) arrive(d time.Duration, value string, ev map[string]any) {
	m.env.RegisterDelayedCallback(func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.buffer[value] = append(m.buffer[value], ev)
		for path, of := range m.known {
			if of == value {
				m.env.SignalWorkflow(engine.WaitEventSignal, engine.WaitEvent{Step: path, Events: []engine.ForwardedEvent{{Event: ev, Accepted: m.env.Now()}}})
			}
		}
	}, d)
}

func checkSuite(id, conclusion string) map[string]any {
	return map[string]any{"id": id, "data": map[string]any{"check_suite": map[string]any{"conclusion": conclusion}}}
}

// trace records the child workflow IDs a run starts and the stage each transition chose,
// read from the local activity results that history keeps.
type trace struct {
	mu       sync.Mutex
	children []string
	choices  []string
}

func traceRun(env *testsuite.TestWorkflowEnvironment) *trace {
	tr := &trace{}
	env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		tr.children = append(tr.children, info.WorkflowExecution.ID)
	})
	env.SetOnLocalActivityCompletedListener(func(_ *activity.Info, result converter.EncodedValue, _ error) {
		var next struct{ To string }
		if result != nil && result.Get(&next) == nil && next.To != "" {
			tr.mu.Lock()
			defer tr.mu.Unlock()
			tr.choices = append(tr.choices, next.To)
		}
	})
	return tr
}

// coder plans the review loop's agents: implement and review take turns, implement
// replies with commit c<n> on its nth visit, and review finds something on its first
// clean-1 visits.
func coder(clean int) *fakea2a.Server {
	return fakea2a.New(func(i int) []fakea2a.Stage {
		if i%2 == 0 {
			return []fakea2a.Stage{{State: completed, Text: fmt.Sprintf(`{"sha": "c%d"}`, i/2+1)}}
		}
		findings := `["rename x"]`
		if i/2+1 >= clean {
			findings = `[]`
		}
		return []fakea2a.Stage{{State: completed, Text: `{"findings": ` + findings + `}`}}
	})
}

// messages is the text of each task the agent opened, in order.
func messages(fake *fakea2a.Server) []string {
	var out []string
	for _, o := range fake.Opens() {
		out = append(out, o["parts"].([]map[string]any)[0]["text"].(string))
	}
	return out
}

// continued is the session each task the agent opened continued, or "" for a new one.
func continued(fake *fakea2a.Server) []any {
	var out []any
	for _, o := range fake.Opens() {
		out = append(out, o["contextId"])
	}
	return out
}

func visits(res *runResult) map[string]int {
	out := map[string]int{}
	for name, sr := range res.Steps {
		out[name] = sr.Visits
	}
	return out
}

func TestTheReviewLoopGoesBackToImplementUntilTheReviewIsClean(t *testing.T) {
	fake := coder(3)
	env := newEnv(t, fake)
	mb := newMailbox(env)
	for _, sha := range []string{"c1", "c2", "c3"} {
		mb.buffer["acme/api@"+sha] = []map[string]any{checkSuite("ci-"+sha, "success")}
	}
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	tr := traceRun(env)
	res, err := run(t, env, reviewLoop(t), map[string]any{"issue": 7, "repo": "acme/api"})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"implement": 3, "ci": 3, "review": 3, "approve": 1}; !maps.Equal(visits(res), want) {
		t.Errorf("visits = %v, want %v", visits(res), want)
	}
	if res.Output["sha"] != "c3" {
		t.Errorf("output = %v, want the last commit", res.Output)
	}
	want := []string{"ci", "review", "implement", "ci", "review", "implement", "ci", "review", "approve", "end"}
	if !slices.Equal(tr.choices, want) {
		t.Errorf("transitions = %v, want %v", tr.choices, want)
	}
	texts := messages(fake)
	if len(texts) != 6 {
		t.Fatalf("opened %d agent tasks, want 6", len(texts))
	}
	if !strings.Contains(texts[0], "none yet") || !strings.Contains(texts[2], "rename x") {
		t.Errorf("implement's first visit must read review as pending, and its second the findings: %q, %q", texts[0], texts[2])
	}
	if !slices.Equal(mb.values, []string{"acme/api@c1", "acme/api@c2", "acme/api@c3"}) {
		t.Errorf("subscribed to %v, one commit per visit of ci", mb.values)
	}
	// implement continues its own session on each later visit, and review opens a new one.
	if sessions, want := continued(fake), []any{"", "", "ctx-0", "", "ctx-0", ""}; !slices.Equal(sessions, want) {
		t.Errorf("sessions continued = %v, want %v", sessions, want)
	}
	if out := res.Steps["implement"].Output; out["continued"] != true || out["contextId"] != "ctx-0" {
		t.Errorf("implement output = %v, want continued in ctx-0", out)
	}
}

// A worker that opens sessions as the namespace's invoker continues them as the invoker.
func TestAContinuationKeepsTheIdentityThatOpenedTheSession(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	t.Cleanup(fake.Close)
	env := newSuite().NewTestWorkflowEnvironment()
	engine.Register(env, &engine.Activities{
		Kagent:       &kagent.Client{BaseURL: fake.URL, UserID: "worker"},
		TenantKagent: &kagent.Client{BaseURL: fake.URL, UserID: "invoker"},
	}, inboxkey.Keys)
	var inputs []engine.AgentStepInput
	env.SetOnChildWorkflowStartedListener(func(_ *workflow.Info, _ workflow.Context, args converter.EncodedValues) {
		var in engine.AgentStepInput
		if err := args.Get(&in); err != nil {
			t.Error(err)
		}
		inputs = append(inputs, in)
	})
	a := agentStep("a", "turn ${{ steps.a.visits }}")
	a.Agent.ContinueFrom = "a"
	if _, err := run(t, env, graph("a", stage(a, 2, when("steps.a.visits < 2", "a"), to(ir.End))), nil); err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 2 || inputs[0].ContextID != "" || inputs[1].ContextID != "ctx-0" || !inputs[1].Tenant {
		t.Errorf("agent step inputs = %+v, want the second to continue ctx-0 as the invoker", inputs)
	}
	if got := fake.LastHeaders().Get("X-User-Id"); got != "invoker" {
		t.Errorf("the last call went as %q, want the invoker", got)
	}
}

// A stage that continues its own session. When the session is gone by the second visit,
// onMissing decides between a new session and a failed step.
func TestAContinuationWhoseSessionIsGone(t *testing.T) {
	tests := []struct {
		name          string
		gone, failOn  bool
		wantErr       string
		wantSessions  []any
		wantContinued bool
		wantContext   string
	}{
		{name: "kept", wantSessions: []any{"", "ctx-0"}, wantContinued: true, wantContext: "ctx-0"},
		{name: "gone, fresh", gone: true, wantSessions: []any{"", ""}, wantContext: "ctx-1"},
		{name: "gone, fail", gone: true, failOn: true, wantErr: engine.ErrConversationLost, wantSessions: []any{""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
			env := newEnv(t, fake)
			env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
				if tt.gone && strings.HasSuffix(info.WorkflowExecution.ID, "/s/a/v2/a1") {
					fake.DeleteSession("ctx-0")
				}
			})
			a := agentStep("a", "turn ${{ steps.a.visits }}")
			a.Agent.ContinueFrom, a.Agent.FailOnMissing = "a", tt.failOn
			res, err := run(t, env, graph("a", stage(a, 2, when("steps.a.visits < 2", "a"), to(ir.End))), nil)
			if engine.ErrorType(err) != tt.wantErr {
				t.Fatalf("err = %v, want type %q", err, tt.wantErr)
			}
			if sessions := continued(fake); !slices.Equal(sessions, tt.wantSessions) {
				t.Errorf("sessions = %v, want %v", sessions, tt.wantSessions)
			}
			if err != nil {
				return
			}
			if out := res.Steps["a"].Output; out["continued"] != tt.wantContinued || out["contextId"] != tt.wantContext {
				t.Errorf("output = %v, want continued %v in %s", out, tt.wantContinued, tt.wantContext)
			}
		})
	}
}

// A visit skipped by its if leaves the stage's session for the next visit to continue.
func TestASkippedVisitKeepsTheSession(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	a := agentStep("a", "turn ${{ steps.a.visits }}")
	a.If = "steps.a.visits != 2"
	a.Agent.ContinueFrom = "a"
	res, err := run(t, env, graph("a", stage(a, 3, when("steps.a.visits < 3", "a"), to(ir.End))), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := continued(fake), []any{"", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
	if out := res.Steps["a"].Output; out["continued"] != true {
		t.Errorf("output = %v, want visit 3 continued", out)
	}
}

// A retried attempt opens a new session, which later visits continue. A failed attempt
// leaves the session it failed in behind.
func TestARetriedContinuationOpensANewSession(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
	env := newEnv(t, fake)
	var retried []bool
	env.SetOnChildWorkflowCompletedListener(func(info *workflow.Info, result converter.EncodedValue, err error) {
		if strings.Contains(info.WorkflowExecution.ID, "/s/a/v2/") {
			retried = append(retried, err != nil)
		}
	})
	a := agentStep("a", "turn ${{ steps.a.visits }}")
	a.MaxAttempts = 2
	a.Agent.ContinueFrom = "a"
	res, err := run(t, env, graph("a", stage(a, 3, when("steps.a.visits < 3", "a"), to(ir.End))), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(retried, []bool{true, false}) {
		t.Errorf("visit 2 attempts failed = %v, want the first only", retried)
	}
	if got, want := continued(fake), []any{"", "ctx-0", "", "ctx-2"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
	if out := res.Steps["a"].Output; out["continued"] != true || out["contextId"] != "ctx-2" {
		t.Errorf("output = %v, want visit 3 continued in ctx-2", out)
	}
}

// A session with another turn running for the whole send window fails the attempt with
// SessionBusy, and a retry opens a new session.
func TestABusySessionFailsTheAttemptWithSessionBusy(t *testing.T) {
	for _, maxAttempts := range []int{1, 2} {
		t.Run(fmt.Sprint(maxAttempts), func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 1 {
					return []fakea2a.Stage{{State: working, Until: func() bool { return false }}}
				}
				return []fakea2a.Stage{{State: completed, Text: "ok"}}
			})
			env := newEnv(t, fake)
			sends := 0
			env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				if info.ActivityType.Name == "SendOpening" && strings.HasSuffix(info.WorkflowExecution.ID, "/s/a/v2/a1") {
					sends++
				}
			})
			// Each send of the wait adds 11 events to the step's own history, so 15 minutes add under 400.
			defer func() {
				if sends < 30 || sends > 35 {
					t.Errorf("the step sent its message %d times in 15 minutes, want 30 to 35", sends)
				}
			}()
			env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
				if strings.HasSuffix(info.WorkflowExecution.ID, "/s/a/v2/a1") {
					c := &kagent.Client{BaseURL: fake.URL}
					if _, err := c.SendOpening(context.Background(), "ns", "agent", kagent.Turn{MessageID: "other", ContextID: "ctx-0"}, "someone else's turn", nil); err != nil {
						t.Error(err)
					}
				}
			})
			a := agentStep("a", "turn ${{ steps.a.visits }}")
			a.MaxAttempts = maxAttempts
			a.Agent.ContinueFrom = "a"
			res, err := run(t, env, graph("a", stage(a, 2, when("steps.a.visits < 2", "a"), to(ir.End))), nil)
			if maxAttempts == 1 {
				if engine.ErrorType(err) != engine.ErrSessionBusy {
					t.Fatalf("err = %v, want %s", err, engine.ErrSessionBusy)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, want := continued(fake), []any{"", "ctx-0", ""}; !slices.Equal(got, want) {
				t.Errorf("sessions = %v, want %v", got, want)
			}
			if out := res.Steps["a"].Output; out["continued"] != false || out["contextId"] != "ctx-2" {
				t.Errorf("output = %v, want a new session ctx-2", out)
			}
		})
	}
}

// The busy turn ends after the step's send gives up. The step's cleanup must not resend the
// opening, because that resend would land the message in the session the retry left. A short
// timeout ends the send at the step's deadline instead of after 15 minutes.
func TestACleanupAfterSessionBusyLandsNoTurn(t *testing.T) {
	for _, timeout := range []time.Duration{time.Hour, 2 * time.Minute} {
		t.Run(timeout.String(), func(t *testing.T) { cleanupAfterSessionBusyLandsNoTurn(t, timeout) })
	}
}

// onResend calls f before the same message goes out again at once. A step waits at least two seconds
// for a busy session, and its cleanup doesn't.
func onResend(env *testsuite.TestWorkflowEnvironment, f func()) {
	last := map[string]time.Time{}
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, args converter.EncodedValues) {
		var in engine.SendOpeningInput
		if info.ActivityType.Name != "SendOpening" || args.Get(&in) != nil {
			return
		}
		if env.Now().Sub(last[in.MessageID]) < time.Second {
			f()
		}
		last[in.MessageID] = env.Now()
	})
}

func cleanupAfterSessionBusyLandsNoTurn(t *testing.T, timeout time.Duration) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: working, Until: func() bool { return false }}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
	env := newEnv(t, fake)
	c := &kagent.Client{BaseURL: fake.URL}
	var busy string
	env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
		if strings.HasSuffix(info.WorkflowExecution.ID, "/s/a/v2/a1") {
			task, err := c.SendOpening(context.Background(), "ns", "agent", kagent.Turn{MessageID: "other", ContextID: "ctx-0"}, "someone else's turn", nil)
			if err != nil {
				t.Error(err)
			}
			busy = task.ID
		}
	})
	onResend(env, func() {
		if err := c.CancelTask(context.Background(), "ns", "agent", busy); err != nil {
			t.Error(err)
		}
	})
	a := agentStep("a", "turn ${{ steps.a.visits }}")
	a.MaxAttempts = 2
	a.Timeout = timeout
	a.Agent.ContinueFrom = "a"
	if _, err := run(t, env, graph("a", stage(a, 2, when("steps.a.visits < 2", "a"), to(ir.End))), nil); err != nil {
		t.Fatal(err)
	}
	if got, want := continued(fake), []any{"", "ctx-0", ""}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
}

// The test environment caps unlimited retries at ten and its activity info has no retry
// policy, so this checks the options: a send is bounded by its 15 minutes, not by a count.
func TestAnOpeningIsBoundedByTimeNotAttempts(t *testing.T) {
	o := engine.SendOpeningOptions
	if o.ScheduleToCloseTimeout != 15*time.Minute || o.RetryPolicy == nil || o.RetryPolicy.MaximumAttempts != 0 {
		t.Errorf("SendOpening options = %+v, retry %+v, want 15m and no attempt limit", o, o.RetryPolicy)
	}
}

func TestTheReviewLoopGoesToStuckOnImplementsFifthVisit(t *testing.T) {
	env := newEnv(t, coder(100))
	mb := newMailbox(env)
	for i := 1; i <= 5; i++ {
		sha := fmt.Sprintf("c%d", i)
		mb.buffer["acme/api@"+sha] = []map[string]any{checkSuite("ci-"+sha, "success")}
	}
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	tr := traceRun(env)
	res, err := run(t, env, reviewLoop(t), map[string]any{"issue": 7, "repo": "acme/api"})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"implement": 5, "ci": 4, "review": 4, "stuck": 1}; !maps.Equal(visits(res), want) {
		t.Errorf("visits = %v, want %v", visits(res), want)
	}
	if got := tr.choices[len(tr.choices)-2:]; !slices.Equal(got, []string{"stuck", "end"}) {
		t.Errorf("last transitions = %v, want stuck, then end", got)
	}
}

func TestATransitionIntoAStageAtItsMaxVisitsFailsTheRun(t *testing.T) {
	env := newEnv(t, nil)
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	tr := traceRun(env)
	def := graph("poll", stage(named("poll", approvalStep(false)), 2, when("false", ir.End), to("poll")))
	counted := growth(t, "kw_steps_total", map[string]string{"step": "poll", "status": "failed", "failure_type": engine.ErrMaxVisits})
	_, err := run(t, env, def, map[string]any{"v": "1"})
	if engine.ErrorType(err) != engine.ErrMaxVisits || !strings.Contains(err.Error(), "step poll: the stage has used its maxVisits of 2") {
		t.Fatalf("err = %v, want a %s failure that names poll", err, engine.ErrMaxVisits)
	}
	if n := counted(); n != 1 {
		t.Errorf("counted %v failed steps, want 1", n)
	}
	// Each visit of the approval is a new human task.
	want := []string{"default-test-workflow-id/s/poll/v1/h", "default-test-workflow-id/s/poll/v2/h"}
	if !slices.Equal(tr.children, want) {
		t.Errorf("children = %v, want %v", tr.children, want)
	}
}

func TestATransitionThatFailsCountsItsStage(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	counted := growth(t, "kw_steps_total", map[string]string{"step": "a", "status": "failed", "failure_type": engine.ErrExpression})
	def := graph("a", stage(agentStep("a", "go"), 1, when("steps.a.output.data.missing", "a"), to(ir.End)))
	if _, err := run(t, env, def, nil); engine.ErrorType(err) != engine.ErrExpression {
		t.Fatalf("err = %v, want %s", err, engine.ErrExpression)
	}
	if n := counted(); n != 1 {
		t.Errorf("counted %v failed steps, want 1", n)
	}
}

func TestACancelDuringATransitionCountsItsStageOnce(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	env.SetOnChildWorkflowCompletedListener(func(*workflow.Info, converter.EncodedValue, error) { env.CancelWorkflow() })
	counted := growth(t, "kw_steps_total", map[string]string{"step": "a"})
	if _, err := run(t, env, graph("a", stage(agentStep("a", "go"), 1, to(ir.End))), nil); !temporal.IsCanceledError(err) {
		t.Fatalf("err = %v, want canceled", err)
	}
	if n := counted(); n != 1 {
		t.Errorf("counted the stage %v times, want once", n)
	}
}

func TestVisitsCountTheCurrentVisitAndAStageNotRunIsPending(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	a := agentStep("a", "a ${{ steps.a.visits }}, b ${{ steps.b.visits }} ${{ steps.b.status }} ${{ size(steps.b.output) }}")
	b := agentStep("b", "b ${{ steps.b.visits }}, a ${{ steps.a.visits }} ${{ steps.a.status }}")
	def := graph("a", stage(a, 2, when("steps.a.visits < 2", "b"), to(ir.End)), stage(b, 1, to("a")))
	res, err := run(t, env, def, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := messages(fake)
	want := []string{"a 1, b 0 pending 0", "b 1, a 1 succeeded", "a 2, b 1 succeeded 5"}
	if !slices.Equal(got, want) {
		t.Errorf("messages = %q, want %q", got, want)
	}
	if want := map[string]int{"a": 2, "b": 1}; !maps.Equal(visits(res), want) {
		t.Errorf("visits = %v, want %v", visits(res), want)
	}
}

func TestEachVisitHasItsOwnIDs(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	tr := traceRun(env)
	def := graph("a", stage(agentStep("a", "same message"), 3, when("steps.a.visits < 3", "a"), to(ir.End)))
	if _, err := run(t, env, def, nil); err != nil {
		t.Fatal(err)
	}
	var want []string
	for v := 1; v <= 3; v++ {
		want = append(want, fmt.Sprintf("default-test-workflow-id/s/a/v%d/a1", v))
	}
	if !slices.Equal(tr.children, want) {
		t.Errorf("children = %v, want %v", tr.children, want)
	}
	ids := map[any]bool{}
	for _, o := range fake.Opens() {
		ids[o["messageId"]] = true
	}
	if len(fake.Opens()) != 3 || len(ids) != 3 {
		t.Errorf("each visit must open its own task with its own message ID: %v", fake.Opens())
	}
}

func TestAStageWhoseIfIsFalseIsSkippedAndItsTransitionTaken(t *testing.T) {
	env := newEnv(t, nil)
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	maybe := named("maybe", approvalStep(false))
	maybe.If = "false"
	def := graph("maybe",
		stage(maybe, 1, when("steps.maybe.status == 'skipped'", "after"), to(ir.End)),
		stage(named("after", approvalStep(false)), 1, to(ir.End)),
	)
	res, err := run(t, env, def, map[string]any{"v": "1"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Steps["maybe"].Status != engine.StatusSkipped || res.Steps["maybe"].Visits != 1 || res.Steps["after"].Status != engine.StatusSucceeded {
		t.Errorf("steps = %+v", res.Steps)
	}
}

func TestAParallelStageRunsAgainOnEachVisit(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	tr := traceRun(env)
	p := named("p", parallelStep(false, []ir.Step{agentStep("x", "x")}, []ir.Step{agentStep("y", "y ${{ steps.x.status }}")}))
	def := graph("p", stage(p, 2, when("steps.p.visits < 2 && steps.x.status == 'succeeded'", "p"), to(ir.End)))
	res, err := run(t, env, def, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Steps["p"].Visits != 2 || res.Steps["x"].Status != engine.StatusSucceeded || res.Steps["y"].Status != engine.StatusSucceeded {
		t.Errorf("steps = %+v", res.Steps)
	}
	slices.Sort(tr.children)
	want := []string{
		"default-test-workflow-id/s/x/v1/a1", "default-test-workflow-id/s/x/v2/a1",
		"default-test-workflow-id/s/y/v1/a1", "default-test-workflow-id/s/y/v2/a1",
	}
	if !slices.Equal(tr.children, want) {
		t.Errorf("children = %v, want %v", tr.children, want)
	}
	// A branch reads its sibling as pending before the sibling has run in any visit.
	if texts := messages(fake); !slices.Contains(texts, "y pending") {
		t.Errorf("messages = %q, want y to read x as pending on the first visit", texts)
	}
}

func TestAForEachStageRunsEachItemOnEachVisit(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	tr := traceRun(env)
	each := forEachStep(5, false, agentStep("review", "PR ${{ item.number }}"))
	def := graph("each", stage(each, 2, when("steps.each.visits < 2", "each"), to(ir.End)))
	res, err := run(t, env, def, prs(2))
	if err != nil {
		t.Fatal(err)
	}
	if items := res.Steps["each"].Output["items"].([]any); len(items) != 2 || res.Steps["each"].Visits != 2 {
		t.Errorf("each = %+v", res.Steps["each"])
	}
	slices.Sort(tr.children)
	var want []string
	for i := range 2 {
		for v := 1; v <= 2; v++ {
			want = append(want, fmt.Sprintf("default-test-workflow-id/s/each/%d/s/review/v%d/a1", i, v))
		}
	}
	if !slices.Equal(tr.children, want) {
		t.Errorf("children = %v, want %v", tr.children, want)
	}
}

func TestAStageThatTimesOutTakesItsTransition(t *testing.T) {
	var opened atomic.Int32
	fake := fakea2a.New(nil)
	byNumber(fake, func(int) []fakea2a.Stage {
		if opened.Add(1) <= 2 {
			return []fakea2a.Stage{{State: working}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
	each := forEachStep(2, true, agentStep("review", "PR ${{ item.number }}"))
	each.Timeout = 30 * time.Second
	def := graph("each", stage(each, 3, when("steps.each.status == 'timed_out'", "each"), to(ir.End)))
	res, err := run(t, newEnv(t, fake), def, prs(2))
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["each"]; got.Status != engine.StatusSucceeded || got.Visits != 2 {
		t.Errorf("each = %+v, want a second visit that succeeds", got)
	}
}

// failOnVisit2 fails the agent task for "PR 9", which the steps below send only on their
// stage's second visit, and completes every other task.
func failOnVisit2(fake *fakea2a.Server) {
	byNumber(fake, func(n int) []fakea2a.Stage {
		if n == 9 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
}

// On the second visit b fails, so c doesn't run. c reads skipped, as in a linear run, not
// as the first visit's result.
func TestARevisitedParallelReadsAStepThatDidNotRunAsSkipped(t *testing.T) {
	fake := fakea2a.New(nil)
	failOnVisit2(fake)
	env := newEnv(t, fake)
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	tr := traceRun(env)
	p := named("p", parallelStep(true,
		[]ir.Step{agentStep("x", "PR 0")},
		[]ir.Step{agentStep("b", "PR ${{ steps.p.visits == 2 ? 9 : 1 }}"), agentStep("c", "PR 2")},
	))
	def := graph("p",
		stage(p, 2, when("steps.p.visits < 2", "p"), when("steps.c.status == 'succeeded'", "merge"), to("fix")),
		stage(named("merge", approvalStep(false)), 1, to(ir.End)),
		stage(named("fix", approvalStep(false)), 1, to(ir.End)))
	res, err := run(t, env, def, map[string]any{"v": "1"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Steps["c"].Status != engine.StatusSkipped {
		t.Errorf("c = %+v after the second visit, where it didn't run; want skipped", res.Steps["c"])
	}
	if want := []string{"p", "fix", ir.End}; !slices.Equal(tr.choices, want) {
		t.Errorf("transitions = %v, want %v", tr.choices, want)
	}
}

// The same for a forEach: on the second visit the item's b fails, so its c reads skipped.
func TestARevisitedForEachReadsAStepThatDidNotRunAsSkipped(t *testing.T) {
	fake := fakea2a.New(nil)
	failOnVisit2(fake)
	env := newEnv(t, fake)
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	tr := traceRun(env)
	each := forEachStep(1, true, agentStep("b", "PR ${{ steps.each.visits == 2 ? 9 : 1 }}"), agentStep("c", "PR 2"))
	def := graph("each",
		stage(each, 2,
			when("steps.each.visits < 2", "each"),
			when("steps.each.output.items[0].steps.c.status == 'succeeded'", "merge"),
			to("fix")),
		stage(named("merge", approvalStep(false)), 1, to(ir.End)),
		stage(named("fix", approvalStep(false)), 1, to(ir.End)))
	res, err := run(t, env, def, map[string]any{"v": "1", "prs": []any{map[string]any{"number": 0}}})
	if err != nil {
		t.Fatal(err)
	}
	if c := items(t, res)[0]["steps"].(map[string]any)["c"].(map[string]any); c["status"] != string(engine.StatusSkipped) {
		t.Errorf("c = %v after the second visit, where it didn't run; want skipped", c)
	}
	if want := []string{"each", "fix", ir.End}; !slices.Equal(tr.choices, want) {
		t.Errorf("transitions = %v, want %v", tr.choices, want)
	}
}

func eventID(res *runResult, step string) any {
	ev := firstEvent(res.Steps[step].Output)
	return ev["id"]
}

// Two waits in one parallel stage take the same event, as in a linear parallel. w2 starts
// an hour after w1 took e1.
func TestTwoWaitsInAParallelStageTakeTheSameEvent(t *testing.T) {
	env := newEnv(t, nil)
	mb := newMailbox(env)
	mb.buffer["abc"] = []map[string]any{ciEvent("e1", "success")}
	gap := approveAfter(env, time.Hour)
	w1, w2 := named("w1", waitStep("${{ input.sha }}", success)), named("w2", waitStep("${{ input.sha }}", success))
	w1.WaitEvent.Early, w2.WaitEvent.Early = false, false
	p := named("p", parallelStep(false, []ir.Step{w1}, []ir.Step{named("gap", gap), w2}))
	res, err := runWith(t, env, graph("p", stage(p, 1, to(ir.End))))
	if err != nil {
		t.Fatal(err)
	}
	if eventID(res, "w1") != "e1" || eventID(res, "w2") != "e1" {
		t.Errorf("w1 took %v and w2 %v, want e1 for both", eventID(res, "w1"), eventID(res, "w2"))
	}
}

// Waits in two stages take the same event, as in a linear run.
func TestWaitsInTwoStagesTakeTheSameEvent(t *testing.T) {
	env := newEnv(t, nil)
	mb := newMailbox(env)
	mb.buffer["abc"] = []map[string]any{ciEvent("e1", "success")}
	gap := approveAfter(env, time.Hour)
	ci, deploy := named("ci", waitStep("${{ input.sha }}", success)), named("deploy", waitStep("${{ input.sha }}", success))
	ci.WaitEvent.Early, deploy.WaitEvent.Early = false, false
	def := graph("ci", stage(ci, 1, to("gap")), stage(named("gap", gap), 1, to("deploy")), stage(deploy, 1, to(ir.End)))
	res, err := runWith(t, env, def)
	if err != nil {
		t.Fatal(err)
	}
	if eventID(res, "deploy") != "e1" {
		t.Errorf("deploy took %v, want e1", eventID(res, "deploy"))
	}
}

// w1 and w2 can read a feed that another wait subscribed, from its start. On the second
// visit, that feed holds e1 again, and neither w1 nor w2 takes it. The branches race, so a
// wait that ends before the next one starts closes the feed, and a visit can subscribe more
// than once.
func TestRevisitedWaitsOnAnotherWaitsFeedTakeANewEvent(t *testing.T) {
	env := newEnv(t, nil)
	mb := newMailbox(env)
	mb.buffer["abc"] = []map[string]any{ciEvent("e1", "success")}
	// e2 comes while w3 waits for its minute on the first visit.
	mb.arrive(30*time.Second, "abc", ciEvent("e2", "success"))
	w3 := named("w3", waitStep("${{ input.sha }}", "event.data.conclusion == 'failure'"))
	w3.Timeout, w3.WaitEvent.ContinueOnTimeout = time.Minute, true
	w1, w2 := named("w1", waitStep("${{ input.sha }}", success)), named("w2", waitStep("${{ input.sha }}", success))
	for _, w := range []*ir.Step{&w1, &w2, &w3} {
		w.WaitEvent.Early = false
	}
	p := named("p", parallelStep(false, []ir.Step{w3}, []ir.Step{w1, w2}))
	res, err := runWith(t, env, graph("p", stage(p, 2, when("steps.p.visits < 2", "p"), to(ir.End))))
	if err != nil {
		t.Fatal(err)
	}
	if eventID(res, "w1") != "e2" || eventID(res, "w2") != "e2" {
		t.Errorf("on the second visit w1 took %v and w2 %v, want e2 for both, with subscribers %v", eventID(res, "w1"), eventID(res, "w2"), mb.paths)
	}
}

// A later visit of a wait waits for a new event, and not for one that an earlier visit took.
// The new event can arrive while the run is between visits or during the second.
func TestARevisitedWaitTakesANewEvent(t *testing.T) {
	for name, at := range map[string]time.Duration{"between visits": 30 * time.Minute, "during the second visit": 90 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, nil)
			mb := newMailbox(env)
			mb.buffer["abc"] = []map[string]any{ciEvent("e1", "success")}
			mb.arrive(at, "abc", ciEvent("e2", "success"))
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
			ci := waitStep("${{ input.sha }}", success)
			ci.WaitEvent.Early = false
			def := graph("ci",
				stage(ci, 2, when("steps.ci.visits < 2", "gap"), to(ir.End)),
				stage(named("gap", approvalStep(false)), 1, to("ci")),
			)
			def.Output = map[string]string{"event": "${{ steps.ci.output.event.id }}"}
			res, err := runWith(t, env, def)
			if err != nil {
				t.Fatal(err)
			}
			if res.Output["event"] != "e2" || res.Steps["ci"].Visits != 2 {
				t.Errorf("the second visit took %v after %d visits, want e2 after 2", res.Output["event"], res.Steps["ci"].Visits)
			}
			if len(mb.values) != 2 {
				t.Errorf("subscribed %d times, want once per visit", len(mb.values))
			}
		})
	}
}

// A stage loop's history replays on the current code. hack/record-histories.sh sets
// KW_E2E_RECORD_DIR to keep it in testdata. The test also measures what a stage visit adds
// to the run's history beyond its step: the same agent steps in a linear run are the base.
func TestAStageLoopOnTheDevServer(t *testing.T) {
	c := dialTemporal(t)
	queue := "stages-" + time.Now().Format("150405.000000")
	fake := coder(2)
	t.Cleanup(fake.Close)
	w := worker.New(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	events := func(id string, def ir.Definition) int {
		run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		if err != nil {
			t.Fatal(err)
		}
		var res runResult
		if err := run.Get(t.Context(), &res); err != nil {
			t.Fatal(err)
		}
		return len(c.history(id).Events)
	}
	implement, review := agentStep("implement", "Implement it."), agentStep("review", "Review ${{ steps.implement.output.data.sha }}.")
	loop := graph("implement",
		stage(implement, 2, to("review")),
		stage(review, 2, when("size(steps.review.output.data.findings) > 0", "implement"), to(ir.End)),
	)
	id := "run/" + queue + "/loop"
	got := events(id, loop)
	base := events("run/"+queue+"/linear", definition(implement, named("review2", review), named("implement2", implement), named("review3", review)))
	t.Logf("4 stage visits: %d events, the same 4 steps in a linear run: %d, so %.1f per visit", got, base, float64(got-base)/4)
	if extra := got - base; extra > 4*2 {
		t.Errorf("4 stage visits added %d events to the history, more than the 2 per visit #76 budgets", extra)
	}
	r := worker.NewWorkflowReplayer()
	engine.Register(r, &engine.Activities{}, nil)
	if err := r.ReplayWorkflowHistoryWithOptions(nil, c.history(id), worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id, RunID: "replay"}}); err != nil {
		t.Fatalf("the stage loop can't replay: %v", err)
	}
	c.record(id, "workflow_run_stages_v1")
}

// A worker that restarts between two visits replays the run, and the second visit still
// continues the first visit's session: the run rebuilds its sessions from history.
func TestAContinuedStageLoopSurvivesAWorkerRestart(t *testing.T) {
	c := dialTemporal(t)
	queue := "continue-" + time.Now().Format("150405.000000")
	var released atomic.Bool
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: working, Until: released.Load}, {State: completed, Text: "ok"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
	t.Cleanup(fake.Close)
	start := func() worker.Worker {
		w := worker.New(c.Client, queue, worker.Options{})
		engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w
	}
	a := agentStep("a", "turn ${{ steps.a.visits }}")
	a.Agent.ContinueFrom = "a"
	def := graph("a",
		stage(a, 2, when("steps.a.visits < 2", "b"), to(ir.End)),
		stage(agentStep("b", "wait"), 1, to("a")),
	)
	id := "run/" + queue
	w := start()
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	if err != nil {
		t.Fatal(err)
	}
	for len(fake.Opens()) < 2 {
		time.Sleep(50 * time.Millisecond)
	}
	w.Stop()
	worker.PurgeStickyWorkflowCache()
	defer start().Stop()
	released.Store(true)
	var res runResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if got, want := continued(fake), []any{"", "", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
	r := worker.NewWorkflowReplayer()
	engine.Register(r, &engine.Activities{}, nil)
	if err := r.ReplayWorkflowHistoryWithOptions(nil, c.history(id), worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id, RunID: "replay"}}); err != nil {
		t.Fatalf("the continued loop can't replay: %v", err)
	}
	c.record(id, "workflow_run_stages_continued_v1")
}

// A forward that the first visit's mailbox sent before it took the unsubscribe reaches the
// run after the visit ended. The second visit waits on another value, and must not take it.
func TestARevisitedWaitIgnoresALateForwardForTheLastVisit(t *testing.T) {
	env := newEnv(t, nil)
	mb := newMailbox(env)
	mb.buffer["abc1"] = []map[string]any{ciEvent("e1", "success")}
	mb.buffer["abc2"] = []map[string]any{ciEvent("e2", "success")}
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(engine.WaitEventSignal, forwarded(mb.paths[0], ciEvent("late", "success")))
	}, 30*time.Minute)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	ci := waitStep("${{ input.sha + string(steps.ci.visits) }}", success)
	ci.WaitEvent.Early = false
	def := graph("ci",
		stage(ci, 2, when("steps.ci.visits < 2", "gap"), to(ir.End)),
		stage(named("gap", approvalStep(false)), 1, to("ci")),
	)
	def.Output = map[string]string{"event": "${{ steps.ci.output.event.id }}"}
	res, err := runWith(t, env, def)
	if err != nil {
		t.Fatal(err)
	}
	if res.Output["event"] != "e2" {
		t.Errorf("the second visit took %v, want e2", res.Output["event"])
	}
	if !slices.Equal(mb.paths, []string{"ci/v1", "ci/v2"}) {
		t.Errorf("subscribers = %v, want one per visit", mb.paths)
	}
}
