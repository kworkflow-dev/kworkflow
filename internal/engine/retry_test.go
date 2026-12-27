package engine_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// try is one attempt of an agent step, and at is how long after its run it started.
type try struct {
	engine.AgentStepInput
	at time.Duration
}

// agentEnv runs the agent steps of a run as id with answer, which gets each attempt. It returns the
// attempts so far.
func agentEnv(t *testing.T, id string, answer func(try) error) (*testsuite.TestWorkflowEnvironment, *[]try) {
	t.Helper()
	env, tries := newEnv(t, nil), &[]try{}
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: id})
	began := env.Now()
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
		this := try{in, workflow.Now(ctx).Sub(began)}
		*tries = append(*tries, this)
		if err := answer(this); err != nil {
			return nil, err
		}
		return &engine.AgentStepResult{Text: "ok"}, nil
	})
	return env, tries
}

func failsWith(kind string) func(try) error {
	return func(try) error { return temporal.NewNonRetryableApplicationError("no", kind, nil) }
}

// failsFirst fails the first attempt of every step.
func failsFirst(in try) error {
	if in.Attempt == 1 {
		return failsWith(engine.ErrAgentFailed)(in)
	}
	return nil
}

func tried(attempts int, step ir.Step) ir.Step {
	step.MaxAttempts = attempts
	return step
}

// waits runs a step whose agent always fails with kind, and returns the time between its attempts.
func waits(t *testing.T, id, kind string, attempts int) []time.Duration {
	t.Helper()
	env, tries := agentEnv(t, id, failsWith(kind))
	if _, err := run(t, env, definition(tried(attempts, agentStep("a", "go"))), nil); engine.ErrorType(err) != kind {
		t.Fatalf("err = %v, want %s", err, kind)
	}
	if len(*tries) != attempts {
		t.Fatalf("%d attempts, want %d", len(*tries), attempts)
	}
	var out []time.Duration
	for i, next := range (*tries)[1:] {
		out = append(out, next.at-(*tries)[i].at)
	}
	return out
}

func TestEachAttemptWaitsLongerThanTheOneBefore(t *testing.T) {
	longest := []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 5 * time.Minute}
	for _, kind := range []string{engine.ErrAgentFailed, engine.ErrTimedOut, engine.ErrOpeningRefused, engine.ErrSessionLost} {
		got := waits(t, "run/1", kind, 7)
		for i, wait := range got {
			if wait > longest[i] || wait < longest[i]*3/4 {
				t.Errorf("%s: the wait after attempt %d is %s, want at most a quarter less than %s", kind, i+1, wait, longest[i])
			}
		}
	}
}

func TestRunsThatFailTogetherComeBackApart(t *testing.T) {
	seen := map[time.Duration]bool{}
	for i := range 10 {
		id := fmt.Sprintf("run/%d", i)
		first := waits(t, id, engine.ErrAgentFailed, 2)
		if again := waits(t, id, engine.ErrAgentFailed, 2); !slices.Equal(first, again) {
			t.Errorf("%s waited %s, and then %s", id, first, again)
		}
		seen[first[0]] = true
	}
	if len(seen) < 9 {
		t.Errorf("ten runs had only %d different waits", len(seen))
	}
}

// The agent works. Only its answer was no good, so there is nothing to wait for.
func TestAnAnswerThatIsTooLargeIsTriedAgainAtOnce(t *testing.T) {
	if got := waits(t, "run/1", engine.ErrOutputTooLarge, 3); !slices.Equal(got, []time.Duration{0, 0}) {
		t.Errorf("the attempts waited %s, want no wait", got)
	}
}

func TestAWaitThatNoAttemptCanFollowEndsTheStep(t *testing.T) {
	step := tried(3, agentStep("a", "go"))
	// The first wait fits in 20 seconds, and the second doesn't.
	for timeout, attempts := range map[time.Duration]int{5 * time.Second: 1, 20 * time.Second: 2, time.Hour: 3} {
		t.Run("in a parallel of "+timeout.String(), func(t *testing.T) {
			env, tries := agentEnv(t, "run/1", failsWith(engine.ErrAgentFailed))
			both := parallelStep(true, []ir.Step{step})
			both.Timeout = timeout
			began := env.Now()
			res, err := run(t, env, definition(both), nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := res.Steps["a"].Status; got != engine.StatusFailed {
				t.Errorf("a = %s, want failed", got)
			}
			if len(*tries) != attempts {
				t.Errorf("%d attempts, want %d", len(*tries), attempts)
			}
			if took := env.Now().Sub(began); timeout < time.Hour && took >= timeout {
				t.Errorf("the step ended after %s, want before its %s are over", took, timeout)
			}
		})
		t.Run("in a run called for "+timeout.String(), func(t *testing.T) {
			env, tries := agentEnv(t, "run/1", failsWith(engine.ErrAgentFailed))
			def := definition(step)
			env.OnActivity("LoadDefinition", mock.Anything, mock.Anything).Return(&def, nil)
			env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Call: &engine.Call{Ancestors: []string{"above"}, Timeout: timeout, MaxOutput: 1000}})
			if got := engine.ErrorType(env.GetWorkflowError()); got != engine.ErrAgentFailed {
				t.Errorf("the run ended with %s, want %s", got, engine.ErrAgentFailed)
			}
			if len(*tries) != attempts {
				t.Errorf("%d attempts, want %d", len(*tries), attempts)
			}
		})
	}
}

func TestACalledRunInAParallelWaitsNoLongerThanTheParallel(t *testing.T) {
	env, tries := agentEnv(t, "run/1", failsWith(engine.ErrAgentFailed))
	def := definition(tried(3, agentStep("a", "go")))
	env.OnActivity("LoadDefinition", mock.Anything, mock.Anything).Return(&def, nil)
	env.OnActivity("CountTree", mock.Anything, mock.Anything).Return(1, nil)
	both := parallelStep(true, []ir.Step{callStep("c", "child", true, nil)})
	both.Timeout = 20 * time.Second
	began := env.Now()
	res, err := run(t, env, definition(both), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["c"].Output["failure"]; !reflect.DeepEqual(got, map[string]any{"type": engine.ErrAgentFailed}) {
		t.Errorf("the call failed with %v, want %s", got, engine.ErrAgentFailed)
	}
	if took := env.Now().Sub(began); took >= both.Timeout || len(*tries) != 2 {
		t.Errorf("the call ended after %s and %d attempts, want 2 within %s", took, len(*tries), both.Timeout)
	}
}

func TestACancelEndsTheWaitForTheNextAttempt(t *testing.T) {
	env, tries := agentEnv(t, "run/1", failsFirst)
	began := env.Now()
	env.RegisterDelayedCallback(env.CancelWorkflow, 2*time.Second)
	if _, err := run(t, env, definition(tried(2, agentStep("a", "go"))), nil); !temporal.IsCanceledError(err) {
		t.Errorf("err = %v, want a cancel", err)
	}
	if took := env.Now().Sub(began); took != 2*time.Second || len(*tries) != 1 {
		t.Errorf("the run ended after %s and %d attempts, want 2s and 1", took, len(*tries))
	}
}

func TestOnlyTheFailedItemWaits(t *testing.T) {
	env, tries := agentEnv(t, "run/1", func(in try) error {
		if *in.Item == 1 || in.Step == "after" {
			return nil
		}
		return failsFirst(in)
	})
	var during engine.RunStatus
	env.RegisterDelayedCallback(func() { during = queryStatus(t, env) }, 2*time.Second)
	res, err := run(t, env, definition(forEachStep(3, false, tried(2, agentStep("a", "go")), agentStep("after", "go"))), prs(3))
	if err != nil {
		t.Fatal(err)
	}
	for i, it := range items(t, res) {
		if it["status"] != "succeeded" {
			t.Errorf("item %d = %v", i, it)
		}
	}
	var next time.Duration
	for _, this := range *tries {
		if waited := this.at > 0; waited != (*this.Item != 1 && (this.Attempt == 2 || this.Step == "after")) {
			t.Errorf("attempt %d of %s for item %d started after %s", this.Attempt, this.Step, *this.Item, this.at)
		}
		if this.Attempt == 2 && (next == 0 || this.at < next) {
			next = this.at
		}
	}
	now := during.Current()
	if now == nil || now.Done != 1 || now.Agents != 0 || now.Retries == nil || now.Retries.Count != 2 {
		t.Fatalf("the status during the waits is %+v, want one item done and two that try again", now)
	}
	if got := now.Retries.Next.Sub(*now.Since); got != next {
		t.Errorf("the status says that the next attempt is in %s, want %s", got, next)
	}
}

func TestTheStatusFollowsEachWaitThatEnds(t *testing.T) {
	env, tries := agentEnv(t, "run/1", failsFirst)
	began, status := env.Now(), map[time.Duration]engine.RunStatus{}
	for at := 2 * time.Second; at < 10*time.Second; at += 100 * time.Millisecond {
		env.RegisterDelayedCallback(func() { status[at] = queryStatus(t, env) }, at)
	}
	if _, err := run(t, env, definition(forEachStep(5, false, tried(2, agentStep("a", "go")))), prs(5)); err != nil {
		t.Fatal(err)
	}
	// The test's clock runs on while an attempt starts, so an attempt can start after it was due.
	var due, started []time.Duration
	for _, during := range status {
		if now := during.Current(); now != nil && now.Retries != nil {
			due = append(due, now.Retries.Next.Sub(began))
		}
	}
	slices.Sort(due)
	due = slices.Compact(due)
	for _, this := range *tries {
		if this.Attempt == 2 {
			started = append(started, this.at)
		}
	}
	slices.Sort(started)
	if len(due) != 5 || len(started) != 5 {
		t.Fatalf("the attempts were due at %v and started at %v, want 5 of each", due, started)
	}
	for i := range due {
		if started[i] < due[i] {
			t.Errorf("attempt %d started at %s, but the status said %s", i, started[i], due[i])
		}
	}
	for at, during := range status {
		next := slices.DeleteFunc(slices.Clone(due), func(d time.Duration) bool { return d <= at })
		if len(next) == 0 {
			continue
		}
		now := during.Current()
		if now == nil || now.Retries == nil || now.Retries.Count != len(next) || now.Retries.Next.Sub(began) != next[0] {
			t.Errorf("after %s the status is %+v, want %d attempts, the first at %s", at, now, len(next), next[0])
		}
	}
}

// During the wait, the message that the failed attempt had waits for an agent, and so does a new one.
func TestAMessageDuringTheWaitGoesToTheNextAttempt(t *testing.T) {
	env, tries := agentEnv(t, "run/1", failsFirst)
	var during, after engine.RunStatus
	approve := approvalStep(false)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(5*time.Second).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	tell(env, time.Second, "before the agent")
	tell(env, 6*time.Second, "during the wait")
	env.RegisterDelayedCallback(func() { during = queryStatus(t, env) }, 7*time.Second)
	last := approvalStep(false)
	last.Name = "last"
	env.RegisterDelayedCallback(func() { after = queryStatus(t, env) }, 16*time.Second)
	if _, err := run(t, env, definition(approve, tried(2, agentStep("a", "go")), last), map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	for number := 1; number <= 2; number++ {
		if fate := (engine.RunView{RunStatus: during}).Fate(number, ""); fate != engine.FateNextAgent {
			t.Errorf("the fate of message %d is %d, want %d", number, fate, engine.FateNextAgent)
		}
	}
	if now := during.Current(); now == nil || now.Agents != 0 || now.Retries == nil || now.Retries.Count != 1 || now.Retries.Next.Sub(*now.Since) != (*tries)[1].at-5*time.Second {
		t.Errorf("the status during the wait is %+v, want one attempt at %s", now, (*tries)[1].at)
	}
	if done := after.Steps[1]; done.Status != engine.StatusSucceeded || done.Retries != nil || len(after.Waiting) != 0 {
		t.Errorf("after the second attempt the step is %+v and %v wait", done, after.Waiting)
	}
	for i, want := range []int{1, 2} {
		if got, _ := (*tries)[i].Data[ir.MessagesKey].([]any); len(got) != want {
			t.Errorf("attempt %d got the messages %v, want %d", i+1, (*tries)[i].Data[ir.MessagesKey], want)
		}
	}
}

// An outage of kagent fails an attempt with a type that the engine doesn't raise, such as a
// wrapped Go error or a transport error's.
func TestAnUnlistedFailureTriesAgain(t *testing.T) {
	for name, tc := range map[string]struct {
		err      error
		attempts int
	}{
		"a wrapped Go error":                      {fmt.Errorf("gateway: %w", errors.New("connection refused")), 3},
		"an unlisted type":                        {temporal.NewApplicationError("down", "OpError"), 3},
		"no type, marked non-retryable":           {temporal.NewNonRetryableApplicationError("no", "", nil), 1},
		"an unlisted type marked non-retryable":   {temporal.NewNonRetryableApplicationError("no", "OpError", nil), 1},
		"a type that ends the step":               {temporal.NewNonRetryableApplicationError("no", engine.ErrExpression, nil), 1},
		"a type that ends the step, as retryable": {temporal.NewApplicationError("no", engine.ErrStepFailed), 1},
		"a cancel": {temporal.NewCanceledError(), 1},
	} {
		t.Run(name, func(t *testing.T) {
			env, tries := agentEnv(t, "run/1", func(try) error { return tc.err })
			_, err := run(t, env, definition(tried(3, agentStep("a", "go"))), nil)
			if err == nil {
				t.Fatal("the run succeeded")
			}
			if len(*tries) != tc.attempts {
				t.Errorf("%d attempts, want %d", len(*tries), tc.attempts)
			}
		})
	}
}

// kagent goes away at one point of the first attempt and is back for the second.
func TestAStepOutlivesAnOutageOfKagent(t *testing.T) {
	t.Cleanup(engine.SetDeliveryBudget(0))
	ok := works("ok")
	for name, tt := range map[string]struct {
		first []fakea2a.Stage
		down  func(call string) bool
	}{
		"the opening": {ok, func(call string) bool { return strings.Contains(call, `"SendMessage"`) }},
		"a poll": {ok, func(call string) bool {
			return strings.Contains(call, `"GetTask"`) && strings.Contains(call, `"task-0"`)
		}},
		"the answer": {[]fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}}, func(call string) bool {
			return strings.Contains(call, `"SendMessage"`) && strings.Contains(call, `"task-0"`)
		}},
		"the follow-up after a lost reply": {[]fakea2a.Stage{lost}, func(call string) bool {
			return strings.Contains(call, "cut off before it arrived")
		}},
	} {
		for outage, fail := range map[string]func(http.ResponseWriter){
			"no connection": func(http.ResponseWriter) { panic(http.ErrAbortHandler) },
			"HTTP 503":      func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) },
		} {
			t.Run(name+"/"+outage, func(t *testing.T) {
				fake := fakea2a.New(func(i int) []fakea2a.Stage {
					if i == 0 {
						return tt.first
					}
					return ok
				})
				up := fake.Config.Handler
				var failed, back atomic.Bool
				fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					if !back.Load() && tt.down(string(body)) {
						failed.Store(true)
						fail(w)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
					up.ServeHTTP(w, r)
				})
				env := newEnv(t, fake)
				decide(env, engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}})
				attempts := map[string]bool{}
				env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
					if info.WorkflowType.Name == engine.AgentStepWorkflowName {
						attempts[info.WorkflowExecution.ID] = true
					}
				})
				env.SetOnChildWorkflowCompletedListener(func(info *workflow.Info, _ converter.EncodedValue, _ error) {
					if info.WorkflowType.Name == engine.AgentStepWorkflowName {
						back.Store(true)
					}
				})
				res, err := run(t, env, definition(tried(2, agentStep("a", "go"))), nil)
				if err != nil {
					t.Fatal(err)
				}
				if got := res.Steps["a"].Output["text"]; got != "ok" || len(attempts) != 2 || !failed.Load() {
					t.Errorf("text %v after the attempts %v, want ok after 2", got, attempts)
				}
				if most := fake.MaxOpen(); most != 1 {
					t.Errorf("%d agents were at work at once, want 1", most)
				}
			})
		}
	}
}
