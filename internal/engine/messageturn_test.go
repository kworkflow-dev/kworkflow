package engine_test

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// busy is a turn that works for some seconds and then ends with s.
func busy(s fakea2a.Stage) []fakea2a.Stage {
	return []fakea2a.Stage{{State: working, Polls: 3}, s}
}

func reply(text string) fakea2a.Stage { return fakea2a.Stage{State: completed, Text: text} }

// openings is what each agent task got: the session it continued, and the messages in its data.
func openings(t *testing.T, fake *fakea2a.Server) []string {
	t.Helper()
	var out []string
	for _, o := range fake.Opens() {
		out = append(out, strings.TrimSpace(fmt.Sprint(o["contextId"], " ", strings.Join(texts(t, o), ","))))
	}
	return out
}

func wantOpenings(t *testing.T, fake *fakea2a.Server, want ...string) {
	t.Helper()
	if got := openings(t, fake); !slices.Equal(got, want) {
		t.Errorf("the agents got %q, want %q", got, want)
	}
}

func tell(env *testsuite.TestWorkflowEnvironment, at time.Duration, text string) {
	send(env, at, engine.Message{From: "alice", Text: text})
}

func TestAMessageReachesTheAgentThatWorks(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.Harness = true
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "use the helper")
	tell(env, 4*time.Second, "skip the docs")
	var before, after engine.RunStatus
	env.RegisterDelayedCallback(func() { before = queryStatus(t, env) }, 5*time.Second)
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 1 {
			env.RegisterDelayedCallback(func() { after = queryStatus(t, env) }, time.Second)
		}
		return busy(reply(fmt.Sprintf(`{"n": %d}`, i)))
	}
	res, err := run(t, env, definition(agentStep("code", "Reply with JSON."), agentStep("review", "Review ${{ steps.code.output.data.n }}.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper,skip the docs", "")
	if got := messages(fake); strings.Contains(got[1], "Reply with JSON.") || !strings.HasPrefix(got[2], "Review 1.") {
		t.Errorf("the agents were told %q, want the second turn without the task and the review of its reply", got)
	}
	if out := res.Steps["code"].Output; out["taskId"] != "task-1" || out["contextId"] != "ctx-0" {
		t.Errorf("output = %v, want the second turn's", out)
	}
	if now := before.Current(); before.Unread != 2 || now == nil || !now.TakesMessages || now.Agents != 1 {
		t.Errorf("in the first turn the run says %d unread and %+v, want 2 and a step that takes messages", before.Unread, now)
	}
	if now := after.Current(); after.Unread != 0 || now == nil || now.Name != "code" || now.Times != 1 || now.Agents != 1 {
		t.Errorf("in the second turn the run says %d unread and %+v, want none and the same visit", after.Unread, now)
	}
	if last := queryStatus(t, env); slices.ContainsFunc(last.Steps, func(s engine.StepState) bool { return s.TakesMessages }) {
		t.Errorf("after the run its steps are %+v, want none that takes messages", last.Steps)
	}
}

// Messages can't keep a step open for ever. Those past the last turn go to the next step.
func TestAnAgentGetsFiveTurnsForMessages(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	var takes []bool
	fake.Plan = func(i int) []fakea2a.Stage {
		if i < 6 {
			tell(env, 2*time.Second, fmt.Sprint(i))
			env.RegisterDelayedCallback(func() { now := queryStatus(t, env); takes = append(takes, now.Current().TakesMessages) }, 3*time.Second)
		}
		return busy(reply("ok"))
	}
	if _, err := run(t, env, definition(agentStep("a", "go"), agentStep("b", "go")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 0", "ctx-0 1", "ctx-0 2", "ctx-0 3", "ctx-0 4", "5")
	if want := []bool{true, true, true, true, true, false}; !slices.Equal(takes, want) {
		t.Errorf("a takes messages = %v, want %v", takes, want)
	}
}

func TestATurnForMessagesKeepsTheStepsTimeout(t *testing.T) {
	// The agent's first turn asks a question, which a person answers after asked. A later one never ends.
	start := func(asked time.Duration, steps ...ir.Step) (*fakea2a.Server, error) {
		fake := fakea2a.New(func(i int) []fakea2a.Stage {
			if i == 0 {
				return []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Which?", "A", "B")}, reply("ok")}
			}
			return []fakea2a.Stage{{State: working}}
		})
		env := newEnv(t, fake)
		env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(asked).Return(&engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}}, nil)
		tell(env, time.Minute, "use the helper")
		_, err := run(t, env, definition(steps...), nil)
		return fake, err
	}
	t.Run("too late for one", func(t *testing.T) {
		fake, _ := start(56*time.Minute, agentStep("a", "go"), agentStep("b", "go"))
		wantOpenings(t, fake, "", "use the helper")
	})
	t.Run("it runs out", func(t *testing.T) {
		fake, err := start(40*time.Minute, agentStep("a", "go"))
		if engine.ErrorType(err) != engine.ErrTimedOut || !strings.Contains(err.Error(), "its turn for new messages failed") || !strings.Contains(err.Error(), "exceeded its 1h0m0s timeout") {
			t.Errorf("err = %v, want %s that names the turn and the step's timeout", err, engine.ErrTimedOut)
		}
		wantOpenings(t, fake, "", "ctx-0 use the helper")
		if got := fake.Cancels(); !slices.Equal(got, []string{"task-1"}) {
			t.Errorf("canceled %q, want the second turn", got)
		}
	})
	t.Run("its time counts from the first turn", func(t *testing.T) {
		var second engine.AgentStepInput
		env := newEnv(t, nil)
		env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(40 * time.Minute).Return(func(_ workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
			second = in
			return &engine.AgentStepResult{ContextID: "ctx-0", Text: "ok"}, nil
		})
		tell(env, time.Minute, "use the helper")
		began := env.Now()
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
			t.Fatal(err)
		}
		if got := second.DeadlineAt.Sub(began).Round(time.Minute); second.Turn != 2 || got != time.Hour {
			t.Errorf("turn %d ends %s after the step started, want turn 2 and 1h", second.Turn, got)
		}
	})
}

// A new session knows nothing, so a retry gets the task with every message the step took, and
// those that wait.
func TestARetryGetsEveryMessage(t *testing.T) {
	for name, tt := range map[string]struct {
		stages []fakea2a.Stage
		want   []string
	}{
		"its first turn failed":  {[]fakea2a.Stage{{State: failed}, reply("ok")}, []string{"", "0"}},
		"its second turn failed": {[]fakea2a.Stage{reply("ok"), {State: failed}, reply("ok")}, []string{"", "ctx-0 0", "0,1"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			fake.Plan = func(i int) []fakea2a.Stage {
				if i < len(tt.stages)-1 {
					tell(env, 2*time.Second, fmt.Sprint(i))
				}
				return busy(tt.stages[i])
			}
			step := agentStep("a", "go")
			step.MaxAttempts = 2
			if _, err := run(t, env, definition(step), nil); err != nil {
				t.Fatal(err)
			}
			wantOpenings(t, fake, tt.want...)
			if got := messages(fake); !strings.HasPrefix(got[len(got)-1], "go") {
				t.Errorf("the retry was told %q, want the task", got[len(got)-1])
			}
		})
	}
}

func TestATurnForMessagesInALostSessionIsRetried(t *testing.T) {
	fake := fakea2a.New(func(int) []fakea2a.Stage { return busy(reply("ok")) })
	onSend(fake, func(n int32, _ http.ResponseWriter, _ *http.Request) bool {
		if n == 2 {
			fake.DeleteSession("ctx-0")
		}
		return false
	})
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "use the helper")
	step := agentStep("a", "go")
	step.MaxAttempts = 2
	if _, err := run(t, env, definition(step), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "use the helper")
}

func TestABlankReplyToAMessageKeepsTheReplyBefore(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage { return busy(reply([]string{`{"sha": "abc"}`, "\n"}[i])) })
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "thanks")
	res, err := run(t, env, definition(agentStep("a", "go")), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["a"].Output["text"]; got != `{"sha": "abc"}` || len(fake.Opens()) != 2 {
		t.Errorf("text = %q after %d turns, want the first turn's reply after 2", got, len(fake.Opens()))
	}
}

// Nothing says which agent of a fan-out a message is for.
func TestAMessageDuringAFanOutWaitsForTheNextAgentStep(t *testing.T) {
	for name, fan := range map[string]ir.Step{
		"parallel": parallelStep(false, []ir.Step{agentStep("x", "go")}, []ir.Step{agentStep("y", "go")}),
		"forEach":  forEachStep(2, false, agentStep("x", "go")),
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(int) []fakea2a.Stage { return busy(reply("ok")) })
			env := newEnv(t, fake)
			tell(env, 3*time.Second, "use the helper")
			env.RegisterDelayedCallback(func() {
				status := queryStatus(t, env)
				if now := status.Current(); now == nil || now.TakesMessages {
					t.Errorf("the current step is %+v, want one that takes no messages", now)
				}
			}, 4*time.Second)
			input := map[string]any{"prs": []any{map[string]any{"number": 1}, map[string]any{"number": 2}}}
			if _, err := run(t, env, definition(fan, agentStep("b", "go")), input); err != nil {
				t.Fatal(err)
			}
			wantOpenings(t, fake, "", "", "use the helper")
		})
	}
}

// A question doesn't end a turn, so a message sent while a person answers it comes after.
func TestAMessageDuringAQuestionWaitsForTheTurnsEnd(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Which?", "A", "B")}, reply("A")}
		}
		return []fakea2a.Stage{reply("ok")}
	})
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(10*time.Minute).Return(&engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}}, nil)
	tell(env, time.Minute, "use the helper")
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
	if got := len(fake.Answers()); got != 1 {
		t.Errorf("the agent got %d answers, want 1", got)
	}
}

// A run that stops gives nobody its messages, and counts them.
func TestACanceledTurnForMessages(t *testing.T) {
	for name, tt := range map[string]struct {
		cancel time.Duration
		opens  []string
		unread int
		stops  string
	}{
		"in the first turn":  {4 * time.Second, []string{""}, 1, "task-0"},
		"in the second turn": {time.Minute, []string{"", "ctx-0 use the helper"}, 0, "task-1"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 0 {
					return busy(reply("ok"))
				}
				return []fakea2a.Stage{{State: working}}
			})
			env := newEnv(t, fake)
			tell(env, 3*time.Second, "use the helper")
			env.RegisterDelayedCallback(env.CancelWorkflow, tt.cancel)
			if _, err := run(t, env, definition(agentStep("a", "go")), nil); err == nil {
				t.Fatal("the run completed")
			}
			wantOpenings(t, fake, tt.opens...)
			if got := queryStatus(t, env).Unread; got != tt.unread {
				t.Errorf("%d messages are unread, want %d", got, tt.unread)
			}
			if got := fake.Cancels(); !slices.Equal(got, []string{tt.stops}) {
				t.Errorf("canceled %q, want %s", got, tt.stops)
			}
		})
	}
}

// The worker stops while the agent works, so another one takes the message and starts the turn.
func TestAMessageWhileTheAgentWorksOnTheDevServer(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	var said atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, func(i int) []fakea2a.Stage {
		if i > 0 {
			return []fakea2a.Stage{reply("with the helper")}
		}
		return until(&said)(i)
	}
	stop := l.worker()
	run := l.start(definition(agentStep("a", "go")), nil)
	eventually(t, "the agent's task", func() bool { return len(l.fake.Opens()) == 1 })
	if err := l.message(run.GetID(), "m1", "use the helper"); err != nil {
		t.Fatal(err)
	}
	stop()
	said.Store(true)
	l.worker()
	if got := l.result(run).Steps["a"].Output["text"]; got != "with the helper" {
		t.Errorf("text = %v, want the second turn's", got)
	}
	wantOpenings(t, l.fake, "", "ctx-0 use the helper")
	turn := run.GetID() + "/s/a/a1/t2"
	if got := l.status(turn); got != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the second turn ended as %s", got)
	}
	l.replay(run.GetID())
	l.replay(turn)
	l.record(run.GetID(), "workflow_run_message_turn_v1")
	l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"kworkflow.step": "a", "kworkflow.attempt": "1", "kworkflow.turn": "2"})
}
