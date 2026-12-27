package engine_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// works replies with text once the agent has been at work for a poll, so that fake.MaxOpen counts it.
func works(text string) []fakea2a.Stage {
	return []fakea2a.Stage{{State: working, Polls: 1}, reply(text)}
}

// onceOver calls f when the first agent child whose ID ends in id is over.
func onceOver(env *testsuite.TestWorkflowEnvironment, id string, f func()) {
	env.SetOnChildWorkflowCompletedListener(func(info *workflow.Info, _ converter.EncodedValue, _ error) {
		if strings.HasSuffix(info.WorkflowExecution.ID, id) {
			f()
		}
	})
}

func countLastTasks(t *testing.T, outcome string) func() float64 {
	return growth(t, "kw_agent_last_tasks_total", map[string]string{"namespace": "ns", "agent": "agent", "outcome": outcome})
}

func wantOneAgentAtOnce(t *testing.T, fake *fakea2a.Server, tasks int) {
	t.Helper()
	if most := fake.MaxOpen(); most != 1 {
		t.Errorf("%d agents were at work at once, want 1", most)
	}
	if got := len(fake.Opens()); got != tasks {
		t.Errorf("kagent got %d tasks, want %d", got, tasks)
	}
}

// kagent goes away at one point of the first attempt, which so can't end its task, and is back for the second.
func TestARetryEndsTheTaskTheLastAttemptLeft(t *testing.T) {
	t.Cleanup(engine.SetDeliveryBudget(0))
	step := tried(2, agentStep("a", "go"))
	short := step
	short.Timeout = 40 * time.Second
	again := tried(2, agentStep("a", "go"))
	again.Agent.ContinueFrom = "a"
	const send, cancel = `"SendMessage"`, `"CancelTask"`
	for name, tt := range map[string]struct {
		def  ir.Definition
		plan []fakea2a.Stage
		// kagent takes the nth call when taken is set, but its answer is lost with every one after it.
		call  string
		n     int32
		taken bool
		// gone says that kagent has deleted the session by the time it is back.
		gone bool
		// attempt is the end of the ID of the child whose end brings kagent back.
		attempt string
		during  func(*testsuite.TestWorkflowEnvironment, *fakea2a.Server)
	}{
		"the opening's reply is lost": {def: definition(step), plan: hangs(0), call: send, n: 1, taken: true, attempt: "/a1"},
		"an opening with a message": {def: definition(approvalStep(false), step), plan: hangs(0), call: send, n: 1, taken: true, attempt: "/a1",
			during: func(env *testsuite.TestWorkflowEnvironment, _ *fakea2a.Server) {
				env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(5*time.Second).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
				tell(env, time.Second, "for both attempts")
				tell(env, 10*time.Second, "for the second attempt")
			}},
		"the opening of a new session": {def: graph("a", stage(again, 2, when("steps.a.visits < 2", "a"), to(ir.End))), plan: hangs(0), call: send, n: 3, taken: true, attempt: "/v2/a1",
			during: func(env *testsuite.TestWorkflowEnvironment, fake *fakea2a.Server) {
				env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
					if strings.HasSuffix(info.WorkflowExecution.ID, "/v2/a1") {
						fake.DeleteSession("ctx-0")
					}
				})
			}},
		"the follow-up after a lost reply":      {def: definition(step), plan: []fakea2a.Stage{lost}, call: send, n: 2, taken: true, attempt: "/a1"},
		"a follow-up in a session that is gone": {def: definition(step), plan: []fakea2a.Stage{lost}, call: send, n: 2, gone: true, attempt: "/a1"},
		"an answer": {def: definition(step), plan: []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}}, call: send, n: 2, attempt: "/a1",
			during: func(env *testsuite.TestWorkflowEnvironment, _ *fakea2a.Server) {
				decide(env, engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}})
			}},
		"the cancel of an agent that is out of time": {def: definition(short), plan: hangs(0), call: cancel, n: 1, attempt: "/a1"},
		"the cancel of an interrupted agent's next turn": {def: definition(short), plan: hangs(0), call: cancel, n: 2, attempt: "/a1/t2",
			during: func(env *testsuite.TestWorkflowEnvironment, _ *fakea2a.Server) {
				tell(env, 5*time.Second, "use the helper")
				interrupt(env, 6*time.Second, 1)
			}},
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			var back atomic.Bool
			var left atomic.Int32
			fake := fakea2a.New(nil)
			// Every task hangs or fails that the attempt opens which kagent goes away from.
			fake.Plan = func(i int) []fakea2a.Stage {
				switch {
				case tt.attempt == "/v2/a1" && i == 0, back.Load() && int32(i) >= left.Load():
					return works("ok")
				case i > 0:
					return hangs(i)
				}
				return tt.plan
			}
			gateway := fake.Config.Handler
			fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				down := calls.Load() >= tt.n
				if strings.Contains(string(body), tt.call) && !down {
					down = calls.Add(1) == tt.n
					if down && tt.taken {
						gateway.ServeHTTP(httptest.NewRecorder(), r)
					}
				}
				if down && !back.Load() {
					panic(http.ErrAbortHandler)
				}
				gateway.ServeHTTP(w, r)
			})
			env := newEnv(t, fake)
			if tt.during != nil {
				tt.during(env, fake)
			}
			onceOver(env, tt.attempt, func() {
				if !back.Swap(true) {
					left.Store(int32(len(fake.Opens())))
					if tt.gone {
						fake.DeleteSession("ctx-0")
					}
				}
			})
			nothing := countLastTasks(t, "nothing")
			res, err := run(t, env, tt.def, map[string]any{"v": "1"})
			if n := nothing(); (n == 1) != tt.gone {
				t.Errorf("the metric counts %v attempts that left nothing, want 1 only when the session is gone", n)
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := res.Steps["a"].Output["text"]; got != "ok" || !back.Load() {
				t.Errorf("text = %v, want ok from the second attempt", got)
			}
			wantOneAgentAtOnce(t, fake, int(left.Load())+1)
			if name == "an opening with a message" {
				wantOpenings(t, fake, "for both attempts", "for both attempts,for the second attempt")
			}
		})
	}
}

func TestATryWaitsWhileTheOldTaskCannotBeEnded(t *testing.T) {
	step := tried(3, agentStep("a", "go"))
	step.Timeout = 30 * time.Second
	for name, cancel := range map[string]func(w http.ResponseWriter){
		"kagent refuses the cancel": func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) },
		"the agent works on after the cancel": func(w http.ResponseWriter) {
			_, _ = io.WriteString(w, `{"result":{"id":"task-0","status":{"state":"TASK_STATE_WORKING"}}}`)
		},
	} {
		for _, back := range []bool{true, false} {
			t.Run(name+map[bool]string{true: " and then ends", false: " for good"}[back], func(t *testing.T) {
				ended, gaveUp := countLastTasks(t, "ended"), countLastTasks(t, "gave_up")
				fake := fakea2a.New(func(i int) []fakea2a.Stage {
					if i == 0 {
						return hangs(i)
					}
					return works("ok")
				})
				var up atomic.Bool
				onCall(fake, "CancelTask", func(_ int32, w http.ResponseWriter, _ *http.Request) bool {
					if up.Load() {
						return false
					}
					cancel(w)
					return true
				})
				env := newEnv(t, fake)
				var during, after engine.RunStatus
				env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
					if strings.HasSuffix(info.WorkflowExecution.ID, "/a3") {
						env.RegisterDelayedCallback(func() { after = queryStatus(t, env) }, time.Millisecond)
					}
				})
				runs := 0
				onceOver(env, "/a1", func() {
					// The second attempt runs the first one's workflow again.
					switch runs++; runs {
					case 1:
						tell(env, 12*time.Second, "use the helper")
						env.RegisterDelayedCallback(func() { during = queryStatus(t, env) }, 13*time.Second)
					case 2:
						up.Store(back)
					}
				})
				res, err := run(t, env, definition(step), nil)
				if now := during.Current(); now == nil || now.Ending != 1 || now.Agents != 0 || now.Retries != nil {
					t.Errorf("while the second attempt waits the step is %+v, want one that ends its last agent", now)
				}
				if fate := (engine.RunView{RunStatus: during}).Fate(1, ""); fate != engine.FateNextAgent {
					t.Errorf("the fate of the message is %d, want %d", fate, engine.FateNextAgent)
				}
				if back {
					if err != nil || res.Steps["a"].Output["text"] != "ok" {
						t.Errorf("the run ended with %+v and %v, want the third attempt's reply", res, err)
					}
					wantOneAgentAtOnce(t, fake, 2)
					if now := after.Current(); now == nil || now.Ending != 0 || now.Agents != 1 {
						t.Errorf("in the third attempt the step is %+v, want an agent at work", now)
					}
					if n, m := ended(), gaveUp(); n != 1 || m != 1 {
						t.Errorf("the metric counts %v ended tasks and %v not ended, want 1 and 1", n, m)
					}
					return
				}
				if engine.ErrorType(err) != engine.ErrAgentFailed || !strings.Contains(err.Error(), "may still be at work") {
					t.Errorf("err = %v, want one that says that the agent may still be at work", err)
				}
				wantOneAgentAtOnce(t, fake, 1)
			})
		}
	}
}

func TestAStopWhileATryEndsTheOldTask(t *testing.T) {
	step := tried(3, agentStep("a", "go"))
	step.Timeout = 30 * time.Second
	fake := fakea2a.New(hangs)
	var up atomic.Bool
	onCall(fake, "CancelTask", func(_ int32, w http.ResponseWriter, r *http.Request) bool {
		return !up.Load() && unavailable(0, w, r)
	})
	env := newEnv(t, fake)
	ended := 0
	onceOver(env, "/a1", func() {
		if ended++; ended == 1 {
			env.RegisterDelayedCallback(env.CancelWorkflow, 12*time.Second)
			env.RegisterDelayedCallback(func() { up.Store(true) }, 13*time.Second)
		}
	})
	if _, err := run(t, env, definition(step), nil); !temporal.IsCanceledError(err) {
		t.Errorf("err = %v, want a cancel", err)
	}
	if ended != 2 {
		t.Errorf("the first attempt's workflow ran %d times, want 2", ended)
	}
	if got := fake.Cancels(); !slices.Equal(got, []string{"task-0"}) {
		t.Errorf("cancels = %v, want the first attempt's task", got)
	}
	wantOneAgentAtOnce(t, fake, 1)
}

// The next attempt can't tell whether the terminated one sent a follow-up, so it starts no agent.
func TestASearchForATerminatedAttemptsTaskCanFail(t *testing.T) {
	fake := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{lost} })
	onCall(fake, "GetTask", unavailable)
	env := newEnv(t, fake)
	env.ExecuteWorkflow(engine.AgentStepWorkflowName, engine.AgentStepInput{Namespace: "ns", Agent: "agent", Message: "go", Left: &engine.Left{}})
	if err := env.GetWorkflowError(); engine.ErrorType(err) != engine.ErrAgentFailed || !strings.Contains(err.Error(), "may still be at work") {
		t.Errorf("err = %v, want one that says that the agent may still be at work", err)
	}
}

// An attempt that is stopped is canceled, and not failed, when kagent ends no task.
func TestAStopWhileKagentEndsNoTask(t *testing.T) {
	fake := fakea2a.New(hangs)
	onCall(fake, "CancelTask", unavailable)
	env := newEnv(t, fake)
	env.RegisterDelayedCallback(env.CancelWorkflow, 5*time.Second)
	env.ExecuteWorkflow(engine.AgentStepWorkflowName, engine.AgentStepInput{Namespace: "ns", Agent: "agent", Message: "go", Timeout: time.Hour})
	if err := env.GetWorkflowError(); !temporal.IsCanceledError(err) {
		t.Errorf("err = %v, want a cancel", err)
	}
}

// A turn for messages fails, and kagent doesn't end its task at first.
func TestAFailedTurnForMessagesEndsItsTask(t *testing.T) {
	first := agentStep("a", "go")
	first.Timeout = time.Hour
	for _, back := range []bool{true, false} {
		t.Run(map[bool]string{true: "in the end", false: "never"}[back], func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				switch i {
				case 0:
					return []fakea2a.Stage{{State: working, Polls: 2}, reply("first")}
				case 1:
					return []fakea2a.Stage{{State: string(kagent.StateAuthRequired)}}
				}
				return works("ok")
			})
			var up atomic.Bool
			onCall(fake, "CancelTask", func(_ int32, w http.ResponseWriter, r *http.Request) bool {
				return !up.Load() && unavailable(0, w, r)
			})
			env := newEnv(t, fake)
			tell(env, time.Second, "use the helper")
			var during engine.RunStatus
			onceOver(env, "/a1/t2", func() {
				if during.Steps == nil {
					up.Store(back)
					env.RegisterDelayedCallback(func() { during = queryStatus(t, env) }, 0)
				}
			})
			res, err := run(t, env, definition(first, agentStep("b", "go")), nil)
			if now := during.Current(); now == nil || now.Ending != 1 || now.TakesMessages {
				t.Errorf("after the turn the step is %+v, want one that ends its last agent and takes no message", now)
			}
			if !back {
				if engine.ErrorType(err) != engine.ErrAgentFailed || !strings.Contains(err.Error(), "may still be at work") {
					t.Errorf("err = %v, want one that says that the agent may still be at work", err)
				}
				wantOneAgentAtOnce(t, fake, 2)
				return
			}
			if err != nil || res.Steps["a"].Output["text"] != "first" || res.Steps["b"].Output["text"] != "ok" {
				t.Errorf("the run ended with %+v and %v, want both replies", res, err)
			}
			wantOneAgentAtOnce(t, fake, 3)
		})
	}
}

// The step says that kagent refused it, and not that an agent may still be at work.
func TestAStepThatKagentRefusesStartsNoAgent(t *testing.T) {
	fake := fakea2a.New(hangs)
	onCall(fake, "SendMessage", unauthorized)
	env := newEnv(t, fake)
	if _, err := run(t, env, definition(tried(3, agentStep("a", "go"))), nil); engine.ErrorType(err) != engine.ErrOpeningRefused {
		t.Errorf("err = %v, want %s", err, engine.ErrOpeningRefused)
	}
	if n := len(fake.Opens()); n != 0 {
		t.Errorf("kagent got %d tasks, want none", n)
	}
}

func unauthorized(_ int32, w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusUnauthorized)
	return true
}

// A proxy before kagent can answer 401 after kagent took the opening.
func TestARefusalDoesNotHideATask(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return hangs(i)
		}
		return works("ok")
	})
	gateway := fake.Config.Handler
	var back atomic.Bool
	onCall(fake, "SendMessage", func(n int32, w http.ResponseWriter, r *http.Request) bool {
		if n == 1 {
			gateway.ServeHTTP(httptest.NewRecorder(), r)
		}
		return !back.Load() && unauthorized(n, w, r)
	})
	env := newEnv(t, fake)
	onceOver(env, "/a1", func() { back.Store(true) })
	res, err := run(t, env, definition(tried(2, agentStep("a", "go"))), nil)
	if err != nil || res.Steps["a"].Output["text"] != "ok" {
		t.Errorf("the run ended with %+v and %v, want the second attempt's reply", res, err)
	}
	wantOneAgentAtOnce(t, fake, 2)
	if got := fake.Cancels(); !slices.Equal(got, []string{"task-0"}) {
		t.Errorf("cancels = %v, want the first attempt's task", got)
	}
}

// A terminated attempt can't say what it left, nor end it.
func TestARetryAfterATerminatedAttemptEndsItsTask(t *testing.T) {
	for name, tt := range map[string]struct {
		first []fakea2a.Stage
		tasks int
		// blip fails one call of this method after the termination.
		blip string
	}{
		"while the agent works":                  {hangs(0), 1, ""},
		"during a question":                      {[]fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}}, 1, ""},
		"during the follow-up":                   {[]fakea2a.Stage{lost}, 2, ""},
		"during the follow-up, and a read fails": {[]fakea2a.Stage{lost}, 2, "GetTask"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newCallLab(t, nil)
			l.fake.PlanText, l.fake.Plan = nil, func(i int) []fakea2a.Stage {
				switch {
				case i == 0:
					return tt.first
				case i < tt.tasks:
					return hangs(i)
				}
				return works("ok")
			}
			var terminated, failed atomic.Bool
			if tt.blip != "" {
				onCall(l.fake, tt.blip, func(_ int32, w http.ResponseWriter, _ *http.Request) bool {
					if !terminated.Load() || failed.Swap(true) {
						return false
					}
					return unavailable(0, w, nil)
				})
			}
			l.worker()
			def := definition(tried(2, agentStep("a", "go")))
			run := l.start(def, nil)
			eventually(t, "the attempt's last task", func() bool { return len(l.fake.Opens()) == tt.tasks })
			terminated.Store(true)
			if err := l.TerminateWorkflow(t.Context(), run.GetID()+"/s/a/a1", "", "test"); err != nil {
				t.Fatal(err)
			}
			if got := l.result(run).Steps["a"].Output["text"]; got != "ok" {
				t.Errorf("text = %v, want the next attempt's", got)
			}
			wantOneAgentAtOnce(t, l.fake, tt.tasks+1)
			l.replay(run.GetID())
			eventually(t, "the span of the run that ended the task", func() bool {
				return slices.ContainsFunc(l.spans.Ended(), func(s sdktrace.ReadOnlySpan) bool {
					return slices.Contains(s.Attributes(), attribute.String("kworkflow.agent.last_task", "ended"))
				})
			})
		})
	}
}
