package engine_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// lost is a task as kagent leaves it when the Harness failed before the last reply arrived.
var lost = fakea2a.Stage{State: failed, Message: "Harness runtime execution failed", Text: `{"verdict":"app`}

// inTurn gives the nth task the nth stage.
func inTurn(stages ...fakea2a.Stage) func(int) []fakea2a.Stage {
	return func(i int) []fakea2a.Stage { return stages[i : i+1] }
}

func countLostReplies(t *testing.T, outcome string) func() float64 {
	return growth(t, "kw_agent_lost_replies_total", map[string]string{"namespace": "ns", "agent": "agent", "outcome": outcome})
}

func TestALostReplyIsAskedForAgain(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: completed, Text: `{"verdict":"approve"}`}))
	fake.Harness = true
	env := newEnv(t, fake)
	recovered := countLostReplies(t, "recovered")
	res, err := run(t, env, definition(agentStep("review", "Reply with JSON.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	out := res.Steps["review"].Output
	if out["text"] != `{"verdict":"approve"}` || out["taskId"] != "task-1" || out["contextId"] != "ctx-0" {
		t.Errorf("output = %v, want the second task's reply from the first task's session", out)
	}
	if got, want := continued(fake), []any{"", "ctx-0"}; !slices.Equal(got, want) {
		t.Fatalf("sessions = %v, want %v", got, want)
	}
	text, _ := fake.Opens()[1]["parts"].([]map[string]any)[0]["text"].(string)
	if !strings.Contains(text, "don't do any of it again") || strings.Contains(text, "Reply with JSON.") {
		t.Errorf("the follow-up reads %q, want a request to finish without the step's message", text)
	}
	if n := recovered(); n != 1 {
		t.Errorf("recovered replies = %v, want 1", n)
	}
}

// Later steps read the reply's fields through data.
func TestARecoveredReplyReachesData(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: completed, Text: `{"verdict":"approve"}`}, fakea2a.Stage{State: completed, Text: "merged"}))
	env := newEnv(t, fake)
	merge := agentStep("merge", "go")
	merge.If = "steps.review.output.data.verdict == 'approve'"
	res, err := run(t, env, definition(agentStep("review", "Reply with JSON."), merge), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["merge"].Status; got != engine.StatusSucceeded {
		t.Errorf("merge = %s, want it to run on the recovered verdict", got)
	}
}

func TestAFailedFollowUpFailsTheStepWithItsOwnError(t *testing.T) {
	question := fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}
	for _, tt := range []struct {
		name, errType string
		second        fakea2a.Stage
		detail        string
	}{
		{"cut off again", engine.ErrAgentFailed, lost, "its last reply may be lost"},
		{"failed", engine.ErrAgentFailed, fakea2a.Stage{State: failed}, "agent task ended in TASK_STATE_FAILED"},
		{"blank", engine.ErrAgentFailed, fakea2a.Stage{State: completed, Text: "\n"}, "a blank reply"},
		{"no policy for a question", engine.ErrNoPolicy, question, "the step has no policy"},
		{"still working at the step's timeout", engine.ErrTimedOut, fakea2a.Stage{State: working}, "step exceeded its 1h0m0s timeout"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := fakea2a.New(inTurn(lost, tt.second, fakea2a.Stage{State: completed, Text: "third"}))
			env := newEnv(t, fake)
			unrecovered := countLostReplies(t, "failed")
			step := agentStep("a", "go")
			step.Agent.Policy = nil
			_, err := run(t, env, definition(step), nil)
			if engine.ErrorType(err) != tt.errType || !strings.Contains(err.Error(), "asked the agent to finish failed") || !strings.Contains(err.Error(), tt.detail) {
				t.Errorf("err = %v, want %s that names the follow-up and %q", err, tt.errType, tt.detail)
			}
			if n := len(fake.Opens()); n != 2 {
				t.Errorf("the agent got %d messages, want 2", n)
			}
			if n := unrecovered(); n != 1 {
				t.Errorf("failed recoveries = %v, want 1", n)
			}
		})
	}
}

func TestAMissedQuestionInTheFollowUpIsNotRetried(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}, fakea2a.Stage{State: completed, Text: "third"}))
	env := newEnv(t, fake)
	decide(env, engine.Decision{TimedOut: true})
	step := agentStep("a", "go")
	step.MaxAttempts = 2
	if _, err := run(t, env, definition(step), nil); engine.ErrorType(err) != engine.ErrHumanDeadline {
		t.Errorf("err = %v, want %s", err, engine.ErrHumanDeadline)
	}
	if n := len(fake.Opens()); n != 2 {
		t.Errorf("the agent got %d messages, want 2", n)
	}
}

func TestALostReplyWithNoTimeLeftSendsNothing(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	unrecovered := countLostReplies(t, "failed")
	env.OnActivity("AwaitTask", mock.Anything, mock.Anything).After(11*time.Second).Return(nil,
		temporal.NewNonRetryableApplicationError("its last reply may be lost", engine.ErrAgentFailed, nil, true))
	step := agentStep("a", "go")
	step.Timeout = 10 * time.Second
	_, err := run(t, env, definition(step), nil)
	if engine.ErrorType(err) != engine.ErrTimedOut || !strings.Contains(err.Error(), "its last reply may be lost") || strings.Contains(err.Error(), "to finish failed") {
		t.Errorf("err = %v, want %s that names the lost reply and no follow-up", err, engine.ErrTimedOut)
	}
	if n := len(fake.Opens()); n != 1 {
		t.Errorf("the agent got %d messages, want 1", n)
	}
	if n := unrecovered(); n != 0 {
		t.Errorf("failed recoveries = %v, want 0", n)
	}
}

func TestAnyArtifactShowsTheAgentStarted(t *testing.T) {
	part := func(p map[string]any) []map[string]any {
		return []map[string]any{{"parts": []map[string]any{p}}}
	}
	for name, artifacts := range map[string][]map[string]any{
		"one word":                   part(map[string]any{"text": "I"}),
		"a tool call with no result": part(map[string]any{"data": map[string]any{"name": "Bash", "id": "1"}}),
		"reasoning":                  part(map[string]any{"text": "hm", "metadata": map[string]any{"kagent.dev/a2a/thought": true}}),
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(inTurn(fakea2a.Stage{State: failed, Message: lost.Message, Artifacts: artifacts}, fakea2a.Stage{State: completed, Text: "ok"}))
			env := newEnv(t, fake)
			if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
				t.Errorf("err = %v, want the follow-up's reply", err)
			}
		})
	}
}

func TestLaterStepsContinueARecoveredSession(t *testing.T) {
	ok := fakea2a.Stage{State: completed, Text: "ok"}
	fake := fakea2a.New(inTurn(lost, ok, lost, ok, ok))
	env := newEnv(t, fake)
	b, c := agentStep("b", "go on"), agentStep("c", "go on")
	b.Agent.ContinueFrom, c.Agent.ContinueFrom = "a", "b"
	if _, err := run(t, env, definition(agentStep("a", "go"), b, c), nil); err != nil {
		t.Fatal(err)
	}
	if got, want := continued(fake), []any{"", "ctx-0", "ctx-0", "ctx-0", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
}

func TestParallelStepsEachRecoverTheirOwnReply(t *testing.T) {
	var opened atomic.Int32
	fake := fakea2a.New(func(n int) []fakea2a.Stage {
		opened.Add(1)
		if n < 2 {
			return []fakea2a.Stage{{State: working, Until: func() bool { return opened.Load() >= 2 }}, lost}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	})
	env := newEnv(t, fake)
	both := ir.Step{Name: "both", Kind: ir.KindParallel, Timeout: time.Hour, Parallel: &ir.ParallelStep{Branches: [][]ir.Step{{agentStep("x", "go")}, {agentStep("y", "go")}}}}
	if _, err := run(t, env, definition(both), nil); err != nil {
		t.Fatal(err)
	}
	asked := map[any]int{}
	for _, session := range continued(fake) {
		asked[session]++
	}
	if len(asked) != 3 || asked["ctx-0"] != 1 || asked["ctx-1"] != 1 {
		t.Errorf("messages per session = %v, want one follow-up in each of two", asked)
	}
}

func TestAFollowUpWaitsForABusySession(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: completed, Text: "ok"}))
	onSend(fake, func(n int32, w http.ResponseWriter, _ *http.Request) bool {
		if n == 1 || n > 4 {
			return false
		}
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","error":{"code":-32004,"message":"resource conflict"}}`)
		return true
	})
	env := newEnv(t, fake)
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Errorf("err = %v, want the follow-up sent once the session is free", err)
	}
}

func TestEachAttemptMayAskForItsLostReplyOnce(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, lost, lost, fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	step := agentStep("a", "go")
	step.MaxAttempts = 2
	if _, err := run(t, env, definition(step), nil); err != nil {
		t.Fatal(err)
	}
	if got, want := continued(fake), []any{"", "ctx-0", "", "ctx-2"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
}

func TestOnlyALostReplyIsAskedForAgain(t *testing.T) {
	for _, tt := range []struct {
		name  string
		stage fakea2a.Stage
	}{
		{"another message", fakea2a.Stage{State: failed, Message: "API Error: 529 overloaded", Text: "part"}},
		{"an abandoned session", fakea2a.Stage{State: failed, Message: "deferred continuation cannot be resumed; start a new session", Text: "part"}},
		{"no message", fakea2a.Stage{State: failed, Text: "part"}},
		{"nothing started", fakea2a.Stage{State: failed, Message: lost.Message}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := fakea2a.New(always(tt.stage))
			env := newEnv(t, fake)
			_, err := run(t, env, definition(agentStep("a", "go")), nil)
			if engine.ErrorType(err) != engine.ErrAgentFailed || !strings.HasSuffix(err.Error(), "agent task ended in TASK_STATE_FAILED (type: AgentFailed, retryable: false)") {
				t.Errorf("err = %v, want the failure as kagent reports it", err)
			}
			if n := len(fake.Opens()); n != 1 {
				t.Errorf("the agent got %d messages, want 1", n)
			}
		})
	}
}

func TestABlankFirstReplyStillCompletesTheStep(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "\n"})))
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Errorf("err = %v, want none for a reply that wasn't lost", err)
	}
}

// An agent that only acts, such as one that deploys, may never write text, and must not act twice on
// one message.
func TestABlankFirstReplyLeavesTheMessagesForTheNextAgent(t *testing.T) {
	for name, tt := range map[string]struct {
		next   []ir.Step
		opens  []string
		unread int
	}{
		"an agent step follows": {[]ir.Step{agentStep("b", "go")}, []string{"use staging", "use staging,no, production"}, 0},
		"no agent step follows": {nil, []string{"use staging"}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			fake.Plan = func(i int) []fakea2a.Stage {
				if i == 0 {
					tell(env, time.Second, "no, production")
					return busy(reply("\n"))
				}
				return []fakea2a.Stage{reply("ok")}
			}
			gate := approveAfter(env, time.Minute)
			tell(env, 3*time.Second, "use staging")
			def := definition(append([]ir.Step{gate, agentStep("deploy", "go")}, tt.next...)...)
			def.Output = map[string]string{"last": "${{ steps.deploy.output.replies.last().value() }}"}
			res, err := run(t, env, def, map[string]any{"v": "Go?"})
			if err != nil {
				t.Fatal(err)
			}
			wantOpenings(t, fake, tt.opens...)
			if want := map[string]any{"text": "", "data": map[string]any{}}; !reflect.DeepEqual(res.Output["last"], want) {
				t.Errorf("deploy's last reply reads %v, want %v", res.Output["last"], want)
			}
			if got := queryStatus(t, env).Unread; got != tt.unread {
				t.Errorf("%d messages are unread, want %d", got, tt.unread)
			}
		})
	}
}

func TestCancellingARunCancelsItsFollowUp(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: working}))
	env := newEnv(t, fake)
	canceled := countLostReplies(t, "canceled")
	// The test environment caps activity retries at 10, or 50s of polling, so cancel sooner.
	env.RegisterDelayedCallback(env.CancelWorkflow, 20*time.Second)
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); !temporal.IsCanceledError(err) {
		t.Errorf("err = %v, want canceled", err)
	}
	if got, want := fake.Cancels(), []string{"task-1"}; !slices.Equal(got, want) {
		t.Errorf("cancels = %v, want %v", got, want)
	}
	if n := canceled(); n != 1 {
		t.Errorf("canceled recoveries = %v, want 1", n)
	}
}

func TestAFailureWithoutTheLostReplyDetailSendsNoFollowUp(t *testing.T) {
	fake := fakea2a.New(always(lost))
	env := newEnv(t, fake)
	env.OnActivity("AwaitTask", mock.Anything, mock.Anything).Return(nil,
		temporal.NewNonRetryableApplicationError("agent task ended in TASK_STATE_FAILED", engine.ErrAgentFailed, nil))
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); engine.ErrorType(err) != engine.ErrAgentFailed {
		t.Errorf("err = %v, want %s", err, engine.ErrAgentFailed)
	}
	if n := len(fake.Opens()); n != 1 {
		t.Errorf("the agent got %d messages, want 1", n)
	}
}

func TestAToolApprovalInTheFollowUpReachesAPerson(t *testing.T) {
	approval := fakea2a.ToolApproval("t1", "read_file")
	first := []fakea2a.Stage{{State: paused, Request: approval}, lost}
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return first
		}
		return []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t2", "read_file")}, {State: completed, Text: "ok"}}
	})
	env := newEnv(t, fake)
	decide(env, engine.Decision{Responder: "alice", Approved: true})
	res, err := run(t, env, definition(agentStep("a", "go")), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["a"].Output["text"]; got != "ok" {
		t.Errorf("text = %v", got)
	}
	var tasks []string
	for _, a := range fake.Answers() {
		tasks = append(tasks, a.TaskID)
	}
	if want := []string{"task-0", "task-1"}; !slices.Equal(tasks, want) {
		t.Errorf("answers went to %v, want %v", tasks, want)
	}
}

func TestATurnsLostReplyIsAskedForAgain(t *testing.T) {
	fake := fakea2a.New(inTurn(fakea2a.Stage{State: completed, Text: "one"}, lost, fakea2a.Stage{State: completed, Text: "two"}, fakea2a.Stage{State: completed, Text: "three"}))
	env := newEnv(t, fake)
	say(env, time.Second, from("1"))
	say(env, time.Minute, from("2"))
	say(env, 2*time.Minute, from("3"))
	turns := converse(t, env, engine.ConversationInput{})
	if got, want := states(turns), []string{"1 done one", "2 done two", "3 done three"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
	if got, want := continued(fake), []any{"", "ctx-0", "ctx-0", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want %v", got, want)
	}
}

func TestAToolApprovalInATurnsFollowUpAsksTheSender(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{lost}
		}
		return []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t1", "delete_file")}, {State: completed, Text: "deleted"}}
	})
	env := newEnv(t, fake)
	var asked []engine.TaskInput
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		asked = append(asked, in)
		return &engine.Decision{Responder: "alice", Approved: true}, nil
	})
	say(env, time.Second, from("clean up"))
	if got, want := states(converse(t, env, engine.ConversationInput{})), []string{"1 done deleted"}; !slices.Equal(got, want) {
		t.Errorf("turns = %v, want %v", got, want)
	}
	if len(asked) != 1 || !slices.Equal(asked[0].Policy.Users, []string{"alice"}) {
		t.Errorf("asked = %+v, want alice once", asked)
	}
}

// A turn with context runs again in a new session when its session is gone. When the session
// goes after the agent did the work, that would repeat the work.
func TestASessionLostBeforeTheFollowUpDoesNotRepeatTheTurn(t *testing.T) {
	fake := fakea2a.New(inTurn(fakea2a.Stage{State: completed, Text: "one"}, lost, fakea2a.Stage{State: completed, Text: "again"}))
	onSend(fake, func(n int32, _ http.ResponseWriter, _ *http.Request) bool {
		if n == 3 {
			fake.DeleteSession("ctx-0")
		}
		return false
	})
	env := newEnv(t, fake)
	say(env, time.Second, from("1"))
	second := from("2")
	second.Via, second.Context = "slack", &engine.MessageContext{At: env.Now()}
	say(env, time.Minute, second)
	turns := converse(t, env, engine.ConversationInput{})
	if len(turns) != 2 || turns[1].State != engine.TurnFailed || turns[1].ErrorType != engine.ErrSessionLost {
		t.Errorf("turns = %+v, want the second failed with %s", turns, engine.ErrSessionLost)
	}
	if n := len(fake.Opens()); n != 2 {
		t.Errorf("the agent got %d messages, want 2", n)
	}
}

// The step cancels the task of a follow-up whose answer never arrived, and sends nothing more to
// a session that refused the follow-up as busy.
func TestAFollowUpThatFailsLeavesNoTurnRunning(t *testing.T) {
	for _, tt := range []struct {
		name    string
		busy    bool
		errType string
		cancels []string
	}{
		{"kagent took it", false, engine.ErrAgentFailed, []string{"task-1"}},
		{"the session stayed busy", true, engine.ErrSessionBusy, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: working}))
			var gaveUp atomic.Bool
			gateway := fake.Config.Handler
			onSend(fake, func(n int32, w http.ResponseWriter, r *http.Request) bool {
				if n == 1 || gaveUp.Load() {
					return false
				}
				if tt.busy {
					_, _ = io.WriteString(w, `{"jsonrpc":"2.0","error":{"code":-32004,"message":"resource conflict"}}`)
					return true
				}
				gateway.ServeHTTP(httptest.NewRecorder(), r)
				w.WriteHeader(http.StatusBadGateway)
				return true
			})
			env := newEnv(t, fake)
			env.SetOnActivityCompletedListener(func(info *activity.Info, _ converter.EncodedValue, err error) {
				if info.ActivityType.Name == "SendOpening" && err != nil {
					gaveUp.Store(true)
				}
			})
			if _, err := run(t, env, definition(agentStep("a", "go")), nil); engine.ErrorType(err) != tt.errType {
				t.Errorf("err = %v, want %s", err, tt.errType)
			}
			if got := fake.Cancels(); !slices.Equal(got, tt.cancels) {
				t.Errorf("cancels = %v, want %v", got, tt.cancels)
			}
			if got, want := len(fake.Opens()), 1+len(tt.cancels); got != want {
				t.Errorf("the agent got %d messages, want %d", got, want)
			}
		})
	}
}

func TestTheFollowUpGoesAsTheSessionsIdentity(t *testing.T) {
	fake := fakea2a.New(inTurn(lost, fakea2a.Stage{State: completed, Text: "ok"}))
	t.Cleanup(fake.Close)
	var users []string
	onSend(fake, func(_ int32, _ http.ResponseWriter, r *http.Request) bool {
		users = append(users, r.Header.Get("X-User-Id"))
		return false
	})
	env := newSuite().NewTestWorkflowEnvironment()
	engine.Register(env, &engine.Activities{
		Kagent:       &kagent.Client{BaseURL: fake.URL, UserID: "worker"},
		TenantKagent: &kagent.Client{BaseURL: fake.URL, UserID: "invoker"},
	}, inboxkey.Keys)
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{"invoker", "invoker"}; !slices.Equal(users, want) {
		t.Errorf("sent as %v, want %v", users, want)
	}
}

func newLostReplyLab(t *testing.T, second fakea2a.Stage) *callLab {
	l := newCallLab(t, nil)
	l.fake.PlanText, l.fake.Plan = nil, inTurn(lost, second)
	return l
}

// The worker stops after kagent took the follow-up and before the worker had its answer.
func TestACrashDuringTheFollowUpSendsItOnce(t *testing.T) {
	t.Parallel()
	l := newLostReplyLab(t, fakea2a.Stage{State: completed, Text: "ok"})
	taken := make(chan struct{})
	gateway := l.fake.Config.Handler
	onSend(l.fake, func(n int32, _ http.ResponseWriter, r *http.Request) bool {
		if n != 2 {
			return false
		}
		gateway.ServeHTTP(httptest.NewRecorder(), r)
		close(taken)
		<-r.Context().Done()
		return true
	})
	stop := l.worker()
	run := l.start(definition(agentStep("a", "go")), nil)
	select {
	case <-taken:
	case <-t.Context().Done():
	}
	stop()
	l.worker()
	res := l.result(run)
	if got := res.Steps["a"].Output["text"]; got != "ok" {
		t.Errorf("text = %v, want the follow-up's reply", got)
	}
	if got, want := continued(l.fake), []any{"", "ctx-0"}; !slices.Equal(got, want) {
		t.Errorf("sessions = %v, want one follow-up", got)
	}
	step := run.GetID() + "/s/a/a1"
	l.replay(step)
	if got := l.status(step); got != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the step ended as %s", got)
	}
}

// The spans tell a recovery from a failed one, as docs/operations.md queries them.
func TestALostReplyShowsInTheTrace(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		second fakea2a.Stage
		marked int
		status string
	}{
		{"recovered", fakea2a.Stage{State: completed, Text: "ok"}, 1, "Unset"},
		{"lost again", lost, 2, "Error"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l := newLostReplyLab(t, tt.second)
			l.worker()
			run := l.start(definition(agentStep("a", "go")), nil)
			if err := run.Get(t.Context(), nil); (err != nil) != (tt.status == "Error") {
				t.Fatalf("err = %v", err)
			}
			l.replay(run.GetID() + "/s/a/a1")
			eventually(t, "the step's span", func() bool {
				var marked int
				var status string
				for _, s := range l.spans.Ended() {
					if s.Name() == "RunWorkflow:"+engine.AgentStepWorkflowName {
						status = s.Status().Code.String()
					}
					for _, a := range s.Attributes() {
						if a.Key == "kworkflow.agent.reply_lost" && a.Value.AsBool() && s.Name() == "RunActivity:AwaitTask" {
							marked++
						}
					}
				}
				return marked == tt.marked && status == tt.status
			})
		})
	}
}
