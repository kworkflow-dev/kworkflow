package engine_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// interrupt presses for the message with number.
func interrupt(env *testsuite.TestWorkflowEnvironment, at time.Duration, number int) *outcome {
	out := &outcome{}
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(engine.InterruptUpdate, fmt.Sprintf("%p", out), capture{out}, number)
	}, at)
	return out
}

func unavailable(_ int32, w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusServiceUnavailable)
	return true
}

func countInterrupts(t *testing.T, outcome string) func() float64 {
	return growth(t, "kw_agent_interrupts_total", map[string]string{"namespace": "ns", "agent": "agent", "outcome": outcome})
}

// hangsThen has the first n turns work until something cancels them.
func hangsThen(n int, text string) func(int) []fakea2a.Stage {
	return func(i int) []fakea2a.Stage {
		if i < n {
			return hangs(i)
		}
		return []fakea2a.Stage{reply(text)}
	}
}

func wantCancels(t *testing.T, fake *fakea2a.Server, want ...string) {
	t.Helper()
	if got := fake.Cancels(); !slices.Equal(got, want) {
		t.Errorf("canceled %q, want %q", got, want)
	}
}

func TestAnInterruptGivesTheAgentItsMessageNow(t *testing.T) {
	fake := fakea2a.New(hangsThen(1, "with the helper"))
	env := newEnv(t, fake)
	tell(env, 10*time.Second, "use the helper")
	tell(env, 11*time.Second, "skip the docs")
	first, again, other := interrupt(env, 12*time.Second, 1), interrupt(env, 12*time.Second, 1), interrupt(env, 12*time.Second, 2)
	counted := countInterrupts(t, "interrupted")
	began := env.Now()
	res, err := run(t, env, definition(agentStep("code", "Fix the bug.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	if took := env.Now().Sub(began); took > 20*time.Second {
		t.Errorf("the run took %s, want the message to reach the agent soon after the press", took)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper,skip the docs")
	if got := messages(fake)[1]; !strings.Contains(got, "They did not refuse any tool call.") || !strings.Contains(got, "Fix the bug.") {
		t.Errorf("the agent was told %q, want that nobody refused a call, and its task", got)
	}
	if first.rejected != nil {
		t.Errorf("the first press was refused: %v", first.rejected)
	}
	for name, press := range map[string]*outcome{"the same once more": again, "a press for the other message": other} {
		if got := rejectionType(t, press); got != engine.ErrInterrupting {
			t.Errorf("%s: %s, want it to change nothing", name, got)
		}
	}
	wantCancels(t, fake, "task-0")
	if got := counted(); got != 1 {
		t.Errorf("counted %v interrupts, want 1", got)
	}
	if out := res.Steps["code"].Output; out["text"] != "with the helper" || out["taskId"] != "task-1" {
		t.Errorf("output = %v, want the second turn's alone", out)
	}
}

func TestAnInterruptWithoutATurnToEndIsRefused(t *testing.T) {
	inFanOut := parallelStep(false, []ir.Step{agentStep("a", "go")}, []ir.Step{agentStep("b", "go")})
	for name, tt := range map[string]struct {
		step   ir.Step
		stop   bool
		at     time.Duration
		number int
	}{
		"no such message":                      {step: agentStep("a", "go"), number: 2},
		"an agent of a fan-out":                {step: inFanOut, number: 1},
		"a run that stops":                     {step: agentStep("a", "go"), stop: true, number: 1},
		"no time left for another turn":        {step: agentStep("a", "go"), at: 37 * time.Second, number: 1},
		"a message that the agent already has": {step: agentStep("a", "go"), at: 15 * time.Second, number: 1},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(hangs)
			env := newEnv(t, fake)
			tell(env, time.Second, "use the helper")
			if tt.stop {
				// The run is still stopping when the press comes.
				onCall(fake, "CancelTask", unavailable)
			}
			cancels := 0
			if tt.at == 15*time.Second {
				interrupt(env, 10*time.Second, 1)
				cancels = 1
			}
			var before int
			at := max(tt.at, 10*time.Second)
			env.RegisterDelayedCallback(func() {
				if tt.stop {
					env.CancelWorkflow()
				}
			}, at-time.Millisecond)
			press := interrupt(env, at, tt.number)
			env.RegisterDelayedCallback(func() { before = len(fake.Cancels()) }, at+time.Second)
			tt.step.Timeout = 40 * time.Second
			if _, err := run(t, env, definition(tt.step), nil); err == nil {
				t.Fatal("the run completed, and its agent never replies")
			}
			if got := rejectionType(t, press); got != engine.ErrNothingToInterrupt {
				t.Errorf("rejection = %s", got)
			}
			if !tt.stop && before != cancels {
				t.Errorf("%d tasks were canceled, want %d", before, cancels)
			}
		})
	}
}

// The agent finishes as the cancel arrives. kagent then says that there is nothing to cancel, or takes the
// cancel without an error, as cancelTask in go/core/internal/a2agateway/interactions.go does at kagent v1.1.0.
func TestAReplyThatBeatsTheInterrupt(t *testing.T) {
	for name, answer := range map[string]string{
		"refused":  `{"jsonrpc":"2.0","error":{"code":-32002,"message":"task is terminal"}}`,
		"answered": `{"jsonrpc":"2.0","result":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			var done atomic.Bool
			fake.Plan = func(i int) []fakea2a.Stage {
				if i > 0 {
					return []fakea2a.Stage{reply("now with the helper")}
				}
				return []fakea2a.Stage{{State: working, Until: done.Load}, reply("fixed")}
			}
			onCall(fake, "CancelTask", func(_ int32, w http.ResponseWriter, _ *http.Request) bool {
				done.Store(true)
				_, _ = w.Write([]byte(answer))
				return true
			})
			env := newEnv(t, fake)
			tell(env, time.Second, "use the helper")
			press := interrupt(env, 2*time.Second, 1)
			counted := countInterrupts(t, "too_late")
			res, err := run(t, env, definition(agentStep("a", "Fix the bug.")), nil)
			if err != nil {
				t.Fatal(err)
			}
			wantOpenings(t, fake, "", "ctx-0 use the helper")
			if got := messages(fake)[1]; strings.Contains(got, "Fix the bug.") {
				t.Errorf("an agent that had finished was told %q, want no task", got)
			}
			if got := res.Steps["a"].Output["text"]; got != "fixed\n\nnow with the helper" {
				t.Errorf("text = %q, want both replies", got)
			}
			if press.rejected != nil || counted() != 1 {
				t.Errorf("the press: %v, counted %v, want it accepted and counted as too late", press.rejected, counted())
			}
		})
	}
}

// The agent works on until kagent takes the cancel, however often it has to be asked.
func TestAnInterruptThatKagentTakesLate(t *testing.T) {
	t.Run("after some tries", func(t *testing.T) {
		fake := fakea2a.New(hangsThen(1, "ok"))
		onCall(fake, "CancelTask", func(n int32, w http.ResponseWriter, r *http.Request) bool { return n <= 5 && unavailable(n, w, r) })
		env := newEnv(t, fake)
		tell(env, time.Second, "use the helper")
		interrupt(env, 2*time.Second, 1)
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
			t.Fatal(err)
		}
		wantOpenings(t, fake, "", "ctx-0 use the helper")
	})
	t.Run("its answer never comes", func(t *testing.T) {
		fake := fakea2a.New(hangsThen(1, "ok"))
		gateway := fake.Config.Handler
		onCall(fake, "CancelTask", func(n int32, w http.ResponseWriter, r *http.Request) bool {
			gateway.ServeHTTP(httptest.NewRecorder(), r)
			return unavailable(n, w, r)
		})
		env := newEnv(t, fake)
		tell(env, time.Second, "use the helper")
		interrupt(env, 2*time.Second, 1)
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
			t.Fatal(err)
		}
		wantOpenings(t, fake, "", "ctx-0 use the helper")
	})
	t.Run("after five minutes", func(t *testing.T) {
		// The agent waits for a person, because the test environment ends an activity's retries, such as those
		// of the read of a task that works, after ten.
		fake := fakea2a.New(func(i int) []fakea2a.Stage {
			if i == 0 {
				return []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Which?", "A", "B")}}
			}
			return []fakea2a.Stage{reply("ok")}
		})
		env := newEnv(t, fake)
		var a *engine.Activities
		kagents, began := &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}, env.Now()
		env.OnActivity(a.CancelTask, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).After(time.Minute).Return(
			func(ctx context.Context, namespace, agent, task string, tenant bool) error {
				if env.Now().Sub(began) < 5*time.Minute {
					return errors.New("unavailable")
				}
				return kagents.CancelTask(ctx, namespace, agent, task, tenant)
			})
		tell(env, time.Second, "use the helper")
		interrupt(env, 2*time.Second, 1)
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
			t.Fatal(err)
		}
		wantOpenings(t, fake, "", "ctx-0 use the helper")
	})
	t.Run("never", func(t *testing.T) {
		done := false
		fake := fakea2a.New(func(i int) []fakea2a.Stage {
			return []fakea2a.Stage{{State: working, Until: func() bool { return done }}, reply(fmt.Sprint("reply ", i))}
		})
		onCall(fake, "CancelTask", unavailable)
		env := newEnv(t, fake)
		tell(env, time.Second, "use the helper")
		interrupt(env, 2*time.Second, 1)
		env.RegisterDelayedCallback(func() { done = true }, 20*time.Second)
		res, err := run(t, env, definition(agentStep("a", "go")), nil)
		if err != nil {
			t.Fatal(err)
		}
		wantOpenings(t, fake, "", "ctx-0 use the helper")
		if got := res.Steps["a"].Output["text"]; got != "reply 0\n\nreply 1" {
			t.Errorf("text = %q, want both replies", got)
		}
	})
}

// A step of 43 seconds starts no turn in its last four. The press comes before them, and the turn ends in them.
func TestAnInterruptAtTheLastMinuteGetsItsTurn(t *testing.T) {
	fake := fakea2a.New(nil)
	done := false
	fake.Plan = func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: working, Until: func() bool { return i > 0 || done }}, reply("ok")}
	}
	onCall(fake, "CancelTask", unavailable)
	env := newEnv(t, fake)
	tell(env, 30*time.Second, "use the helper")
	press := interrupt(env, 35*time.Second, 1)
	env.RegisterDelayedCallback(func() { done = true }, 38*time.Second)
	step := agentStep("a", "go")
	step.Timeout = 43 * time.Second
	if _, err := run(t, env, definition(step), nil); err != nil {
		t.Fatal(err)
	}
	if press.rejected != nil {
		t.Fatal(press.rejected)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
}

// The question closes, nobody's answer reaches the agent, and it can ask again.
func TestAnInterruptWithdrawsAnOpenQuestion(t *testing.T) {
	for name, request := range map[string]map[string]any{
		"a question":      fakea2a.AskUser("r1", "Which?", "A", "B"),
		"a tool approval": fakea2a.ToolApproval("t1", "deploy"),
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 0 {
					return []fakea2a.Stage{{State: paused, Request: request}, reply("answered")}
				}
				return []fakea2a.Stage{reply("ok")}
			})
			env := newEnv(t, fake)
			tell(env, time.Minute, "use the helper")
			interrupt(env, 2*time.Minute, 1)
			var closed []string
			env.SetOnChildWorkflowCanceledListener(func(info *workflow.Info) { closed = append(closed, info.WorkflowType.Name) })
			began := env.Now()
			if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
				t.Fatal(err)
			}
			if took := env.Now().Sub(began); took > 3*time.Minute || !slices.Equal(closed, []string{engine.HumanTaskWorkflowName}) {
				t.Errorf("after %s the workflows %v were canceled, want the question's as the press lands", took, closed)
			}
			wantOpenings(t, fake, "", "ctx-0 use the helper")
			if got := fake.Answers(); len(got) != 0 {
				t.Errorf("the agent got the answers %v, want none", got)
			}
		})
	}
}

// kagent has canceled the paused task, its answer is late, and a person decides meanwhile.
func TestAnAnswerToATaskThatAnInterruptCanceled(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t1", "deploy")}, reply("answered")}
		}
		return []fakea2a.Stage{reply("ok")}
	})
	gateway := fake.Config.Handler
	onCall(fake, "CancelTask", func(n int32, w http.ResponseWriter, r *http.Request) bool {
		gateway.ServeHTTP(httptest.NewRecorder(), r)
		return unavailable(n, w, r)
	})
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(2*time.Minute+3*time.Second).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	tell(env, time.Minute, "use the helper")
	interrupt(env, 2*time.Minute, 1)
	counted := countInterrupts(t, "interrupted")
	res, err := run(t, env, definition(agentStep("a", "go")), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
	if got := res.Steps["a"].Output["text"]; got != "ok" || len(fake.Answers()) != 0 || counted() != 1 {
		t.Errorf("text = %q, answers = %v, want the next turn's reply and no answer", got, fake.Answers())
	}
}

// answered has a person approve the first question after 3 seconds, and calls deliver for each try to tell the agent.
func answered(env *testsuite.TestWorkflowEnvironment, deliver func() error) (asked *int) {
	var a *engine.Activities
	asked = new(int)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(3 * time.Second).Return(
		func(workflow.Context, engine.TaskInput) (*engine.Decision, error) {
			*asked++
			return &engine.Decision{Responder: "alice", Approved: true}, nil
		})
	env.OnActivity(a.DeliverAnswer, mock.Anything, mock.Anything).Return(func(context.Context, engine.DeliverInput) error { return deliver() })
	return asked
}

// The task doesn't take the answer, and still reads as paused with the same question.
func TestAnAnswerToATaskThatEnded(t *testing.T) {
	ended := func() error {
		return temporal.NewNonRetryableApplicationError("task ended before the answer arrived", engine.ErrTaskEnded, nil)
	}
	for name, tt := range map[string]struct {
		press bool
		want  string
	}{
		"without a press":                       {false, engine.ErrTaskEnded},
		"after a press that kagent never takes": {true, engine.ErrTimedOut},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.ToolApproval("t1", "deploy")}, reply("answered")))
			onCall(fake, "CancelTask", unavailable)
			env := newEnv(t, fake)
			asked := answered(env, ended)
			tell(env, time.Second, "use the helper")
			if tt.press {
				interrupt(env, 2*time.Second, 1)
			}
			_, err := run(t, env, definition(agentStep("a", "go")), nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) || *asked != 1 {
				t.Errorf("err = %v after %d questions, want %s after one", err, *asked, tt.want)
			}
		})
	}
}

// The press lands between two tries to give the agent its answer.
func TestAnInterruptLeavesAnAnswerThatIsUnderWay(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t1", "deploy")}, {State: working}}
		}
		return []fakea2a.Stage{reply("ok")}
	})
	env := newEnv(t, fake)
	tell(env, time.Second, "use the helper")
	delivered := false
	answered(env, func() error {
		if len(fake.Cancels()) == 0 {
			interrupt(env, 0, 1)
			return errors.New("unavailable")
		}
		delivered = true
		return nil
	})
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
	if !delivered {
		t.Error("the interrupt dropped the answer")
	}
}

// kagent took the approval just before the press, so nothing was withdrawn.
func TestAnAnswerJustBeforeTheInterrupt(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t1", "deploy")}, {State: working}}
		}
		return []fakea2a.Stage{reply("ok")}
	})
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(2*time.Minute-time.Second).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	tell(env, time.Minute, "use the helper")
	interrupt(env, 2*time.Minute, 1)
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
	if got := messages(fake)[1]; len(fake.Answers()) != 1 || !strings.Contains(got, "and got no answer, that was withdrawn") {
		t.Errorf("after the answers %v the agent was told %q, want only an unanswered question withdrawn", fake.Answers(), got)
	}
}

// Nobody pressed, although a message waits, so the canceled task is a failure.
func TestATaskThatSomethingElseCanceledFails(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: working, Polls: 3}, fakea2a.Stage{State: string(kagent.StateCanceled)}))
	env := newEnv(t, fake)
	tell(env, time.Second, "use the helper")
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err == nil || !strings.Contains(err.Error(), "ended in TASK_STATE_CANCELED") {
		t.Errorf("err = %v, want the canceled task", err)
	}
	wantOpenings(t, fake, "")
}

// The session is still busy when the person presses, so there is no task to cancel yet.
func TestAnInterruptBeforeTheTurnHasBegun(t *testing.T) {
	fake := fakea2a.New(hangsThen(1, "ok"))
	onSend(fake, func(n int32, w http.ResponseWriter, r *http.Request) bool { return n <= 4 && unavailable(n, w, r) })
	env := newEnv(t, fake)
	tell(env, time.Second, "use the helper")
	press := interrupt(env, 2*time.Second, 1)
	if _, err := run(t, env, definition(agentStep("a", "Fix the bug.")), nil); err != nil {
		t.Fatal(err)
	}
	if press.rejected != nil {
		t.Error(press.rejected)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
	wantCancels(t, fake, "task-0")
	if got := messages(fake)[1]; !strings.Contains(got, "Fix the bug.") {
		t.Errorf("the agent was told %q, want its task", got)
	}
}

// Each interrupt repeats what the turn had, and an attempt has five turns past its first.
func TestAnAgentIsInterruptedFiveTimesAtMost(t *testing.T) {
	fake := fakea2a.New(hangsThen(5, "ok"))
	env := newEnv(t, fake)
	var presses []*outcome
	for i := range 5 {
		at := time.Duration(i+1) * 10 * time.Second
		tell(env, at, fmt.Sprint(i))
		presses = append(presses, interrupt(env, at+time.Second, i+1))
	}
	var takes bool
	plan := fake.Plan
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 5 {
			env.RegisterDelayedCallback(func() { now := queryStatus(t, env); takes = now.Current().TakesMessages }, time.Second)
			return busy(reply("ok"))
		}
		return plan(i)
	}
	res, err := run(t, env, definition(agentStep("a", "Fix the bug.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 0", "ctx-0 0,1", "ctx-0 0,1,2", "ctx-0 0,1,2,3", "ctx-0 0,1,2,3,4")
	for i, press := range presses {
		if press.rejected != nil {
			t.Errorf("press %d: %v", i+1, press.rejected)
		}
	}
	if got := strings.Count(messages(fake)[5], "Fix the bug."); got != 1 || takes {
		t.Errorf("the last turn has its task %d times and takes messages: %v, want once and false", got, takes)
	}
	if got := res.Steps["a"].Output["text"]; got != "ok" {
		t.Errorf("text = %q", got)
	}
}

func TestAnInterruptOfATurnForMessagesKeepsTheReply(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return hangs(i)
		}
		return busy(reply(fmt.Sprint("reply ", i)))
	})
	env := newEnv(t, fake)
	tell(env, 2*time.Second, "use the helper")
	tell(env, 25*time.Second, "skip the docs")
	interrupt(env, 26*time.Second, 2)
	res, err := run(t, env, definition(agentStep("a", "Fix the bug.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper", "ctx-0 use the helper,skip the docs")
	if got := res.Steps["a"].Output["text"]; got != "reply 0\n\nreply 2" {
		t.Errorf("text = %q, want the reply from before the interrupt and the last one", got)
	}
}

// The attempt after an interrupted one that failed starts over, with both messages.
func TestAnInterruptUsesUpNoAttempt(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		switch i {
		case 0:
			return hangs(i)
		case 1:
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{reply("ok")}
	})
	env := newEnv(t, fake)
	tell(env, time.Second, "use the helper")
	interrupt(env, 2*time.Second, 1)
	step := agentStep("a", "Fix the bug.")
	step.MaxAttempts = 2
	if _, err := run(t, env, definition(step), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper", "use the helper")
	if got := messages(fake)[2]; !strings.HasPrefix(got, "Fix the bug.") {
		t.Errorf("the second attempt was told %q, want the task alone", got)
	}
}

// A stop and the step's timeout end the run while kagent still takes the cancel.
func TestAnInterruptDoesNotOutliveItsStep(t *testing.T) {
	for name, tt := range map[string]struct {
		stop time.Duration
		kind string
	}{
		"a stop":    {3 * time.Second, ""},
		"a timeout": {0, engine.ErrTimedOut},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(hangs)
			onCall(fake, "CancelTask", unavailable)
			env := newEnv(t, fake)
			tell(env, time.Second, "use the helper")
			interrupt(env, 2*time.Second, 1)
			if tt.stop > 0 {
				env.RegisterDelayedCallback(env.CancelWorkflow, tt.stop)
			}
			step := agentStep("a", "go")
			step.Timeout = 30 * time.Second
			_, err := run(t, env, definition(step), nil)
			if err == nil || tt.kind != "" && !strings.Contains(err.Error(), tt.kind) {
				t.Errorf("err = %v, want %q", err, tt.kind)
			}
			wantOpenings(t, fake, "")
			if got := queryStatus(t, env).Waiting; !slices.Equal(got, []int{1}) {
				t.Errorf("the messages %v wait, want the one that no agent got", got)
			}
		})
	}
}

// The next turn goes on in the attempt's session and time, and an attempt after it starts afresh.
func TestWhatTheTurnAfterAnInterruptGets(t *testing.T) {
	env := newEnv(t, nil)
	var got []string
	began := env.Now()
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(10 * time.Minute).Return(func(_ workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
		ends := "none"
		if !in.DeadlineAt.IsZero() {
			ends = in.DeadlineAt.Sub(began).Round(time.Minute).String()
		}
		got = append(got, fmt.Sprintf("attempt %d, turn %d, session %q, deadline %s, asked %d", in.Attempt, in.Turn, in.ContextID, ends, in.Asked))
		switch len(got) {
		case 1, 2:
			return &engine.AgentStepResult{Interrupted: true, ContextID: "ctx-0", Asked: 1}, nil
		case 3:
			return nil, temporal.NewNonRetryableApplicationError("failed", engine.ErrAgentFailed, nil)
		}
		return &engine.AgentStepResult{ContextID: "ctx-1", Text: "ok"}, nil
	})
	step := agentStep("a", "go")
	step.MaxAttempts = 2
	if _, err := run(t, env, definition(step), nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{
		`attempt 1, turn 0, session "", deadline none, asked 0`,
		`attempt 1, turn 2, session "ctx-0", deadline 1h0m0s, asked 1`,
		`attempt 1, turn 3, session "ctx-0", deadline 1h0m0s, asked 2`,
		`attempt 2, turn 0, session "", deadline none, asked 0`,
	}; !slices.Equal(got, want) {
		t.Errorf("the turns were\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The turn was cut off already when the run heard of the stop.
func TestAStopAsAnInterruptLandsStartsNoTurn(t *testing.T) {
	env := newEnv(t, nil)
	turns := 0
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, _ engine.AgentStepInput) (*engine.AgentStepResult, error) {
		turns++
		dctx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		_ = workflow.Sleep(dctx, 10*time.Minute)
		return &engine.AgentStepResult{Interrupted: true, ContextID: "ctx-0"}, nil
	})
	env.RegisterDelayedCallback(env.CancelWorkflow, 5*time.Minute)
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err == nil || turns != 1 {
		t.Errorf("err = %v after %d turns, want a stop after 1", err, turns)
	}
}

// kagent lost the agent's reply, and the turn that asks for it again is the one that a person interrupts.
func TestAnInterruptedFollowUpCountsAsCanceled(t *testing.T) {
	counted := countLostReplies(t, "canceled")
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: working}, reply("ok")))
	env := newEnv(t, fake)
	tell(env, 10*time.Second, "use the helper")
	interrupt(env, 15*time.Second, 1)
	if _, err := run(t, env, definition(agentStep("a", "Fix the bug.")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0", "ctx-0 use the helper")
	if got := counted(); got != 1 {
		t.Errorf("counted %v canceled follow-ups, want 1", got)
	}
}

// The worker stops after kagent took the cancel and before its answer came, so another one asks again.
func TestACrashDuringAnInterrupt(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.fake.PlanText, l.fake.Plan = nil, hangsThen(1, "with the helper")
	gateway, canceled := l.fake.Config.Handler, make(chan struct{})
	onCall(l.fake, "CancelTask", func(n int32, _ http.ResponseWriter, r *http.Request) bool {
		if n > 1 {
			return false
		}
		gateway.ServeHTTP(httptest.NewRecorder(), r)
		close(canceled)
		<-r.Context().Done()
		return true
	})
	stop := l.worker()
	run := l.start(showSteps(definition(agentStep("a", "Fix the bug."))), nil)
	eventually(t, "the agent's task", func() bool { return len(l.fake.Opens()) == 1 })
	if err := l.message(run.GetID(), "m1", "use the helper"); err != nil {
		t.Fatal(err)
	}
	if err := l.update(run.GetID(), "i1", engine.InterruptUpdate, 1); err != nil {
		t.Fatal(err)
	}
	<-canceled
	stop()
	l.worker()
	if got := l.result(run).Steps["a"].Output["text"]; got != "with the helper" {
		t.Errorf("text = %q, want the second turn's", got)
	}
	wantOpenings(t, l.fake, "", "ctx-0 use the helper")
	turn := run.GetID() + "/s/a/a1"
	l.replay(turn)
	l.record(run.GetID(), "workflow_run_interrupted_v1")
	l.record(turn, "agent_step_interrupted_v1")
	l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"kworkflow.step": "a", "kworkflow.attempt": "1", "kworkflow.turn": "", "kworkflow.interrupted": "true"})
	l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"kworkflow.step": "a", "kworkflow.attempt": "1", "kworkflow.turn": "2", "kworkflow.interrupted": ""})
}

// A person presses again and again while kagent can't cancel.
func TestRepeatedPressesAddNothingToTheHistory(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.fake.PlanText, l.fake.Plan = nil, hangs
	var up atomic.Bool
	onCall(l.fake, "CancelTask", func(n int32, w http.ResponseWriter, r *http.Request) bool { return !up.Load() && unavailable(n, w, r) })
	l.worker()
	run := l.start(definition(agentStep("a", "Fix the bug.")), nil)
	eventually(t, "the agent's task", func() bool { return len(l.fake.Opens()) == 1 })
	if err := l.message(run.GetID(), "m1", "use the helper"); err != nil {
		t.Fatal(err)
	}
	if err := l.update(run.GetID(), "i0", engine.InterruptUpdate, 1); err != nil {
		t.Fatal(err)
	}
	signals := func() int {
		n := 0
		for _, e := range l.history(run.GetID() + "/s/a/a1").Events {
			if e.GetWorkflowExecutionSignaledEventAttributes() != nil {
				n++
			}
		}
		return n
	}
	eventually(t, "the signal", func() bool { return signals() == 1 })
	before := len(l.history(run.GetID()).Events)
	for i := range 10 {
		if err := l.update(run.GetID(), fmt.Sprint("again", i), engine.InterruptUpdate, 1); engine.ErrorType(err) != engine.ErrInterrupting {
			t.Fatalf("press %d: %v", i, err)
		}
	}
	// An accepted press adds five events or more. Those of the first one can still come.
	if after := len(l.history(run.GetID()).Events); after >= before+10 || signals() != 1 {
		t.Errorf("ten more presses took the run's history from %d to %d events, and the turn got %d signals", before, after, signals())
	}
	up.Store(true)
	l.cancel(run.GetID())
	_ = run.Get(t.Context(), nil)
}

// The run has a chat thread, which an earlier version told nothing as such a turn began. The recorded
// history shows that open runs of that version go on.
func TestAMessageTurnOfARunWithAThread(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.chat, l.opener = true, listens
	var said atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, func(i int) []fakea2a.Stage {
		if i > 0 {
			return []fakea2a.Stage{reply("with the helper")}
		}
		return until(&said)(i)
	}
	l.worker()
	run := l.start(showSteps(definition(agentStep("a", "go"))), nil)
	l.terminates(engine.OpenerID(run.GetID()))
	eventually(t, "the agent's task", func() bool { return len(l.fake.Opens()) == 1 })
	if err := l.message(run.GetID(), "m1", "use the helper"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(8 * time.Second) // The run signals its thread at once only after a quiet time.
	said.Store(true)
	if got := l.result(run).Steps["a"].Output["text"]; got != "ok\n\nwith the helper" {
		t.Errorf("text = %q, want both turns'", got)
	}
	l.replay(run.GetID())
	l.record(run.GetID(), "workflow_run_thread_message_turn_v1")
}
