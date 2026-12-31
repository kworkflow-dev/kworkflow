package engine_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

func question() engine.TaskInput {
	return engine.TaskInput{
		Namespace: "ns",
		Workflow:  "wf",
		Step:      "s",
		Kind:      engine.KindQuestion,
		Questions: []kagent.Question{{Question: "Q?", Choices: []string{"A", "B"}}},
		Policy:    ir.Policy{Users: []string{"alice", "bob"}, Groups: []string{"reviewers"}, ExcludeInitiator: true},
		Initiator: "bob",
		Deadline:  time.Hour,
	}
}

type outcome struct {
	rejected error
	decision *engine.Decision
}

type capture struct{ out *outcome }

func (c capture) Accept()        {}
func (c capture) Reject(e error) { c.out.rejected = e }
func (c capture) Complete(v any, err error) {
	if err != nil {
		c.out.rejected = err
		return
	}
	if d, ok := v.(*engine.Decision); ok {
		c.out.decision = d
	}
}

// testTask is the run the test environment starts unless a test names another.
var testTask = workflow.Execution{ID: "default-test-workflow-id", RunID: "default-test-run-id"}

// respond sends r, signed as the inbox signs it, to the task testTask.
func respond(env *testsuite.TestWorkflowEnvironment, at time.Duration, r engine.Response) *outcome {
	return respondUnsigned(env, at, inboxkey.Sign(testTask, r))
}

func respondUnsigned(env *testsuite.TestWorkflowEnvironment, at time.Duration, r engine.Response) *outcome {
	out := &outcome{}
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(engine.RespondUpdate, "", capture{out}, r)
	}, at)
	return out
}

func rejectionType(t *testing.T, o *outcome) string {
	t.Helper()
	app, ok := errors.AsType[*temporal.ApplicationError](o.rejected)
	if !ok {
		t.Fatalf("expected a rejection, got %v", o.rejected)
	}
	return app.Type()
}

func TestResponseValidation(t *testing.T) {
	tests := []struct {
		name string
		r    engine.Response
		want string
	}{
		{"not an assignee", engine.Response{Responder: "mallory", Answers: [][]string{{"A"}}}, engine.ErrIneligible},
		{"no responder", engine.Response{Answers: [][]string{{"A"}}}, engine.ErrIneligible},
		{"initiator excluded", engine.Response{Responder: "bob", Answers: [][]string{{"A"}}}, engine.ErrIneligible},
		{"answer outside the choices", engine.Response{Responder: "alice", Answers: [][]string{{"Oracle"}}}, engine.ErrInvalidResponse},
		{"too many selections", engine.Response{Responder: "alice", Answers: [][]string{{"A", "B"}}}, engine.ErrInvalidResponse},
		{"wrong number of answers", engine.Response{Responder: "alice", Answers: [][]string{{"A"}, {"B"}}}, engine.ErrInvalidResponse},
		{"no answer", engine.Response{Responder: "alice"}, engine.ErrInvalidResponse},
		{"empty answer", engine.Response{Responder: "alice", Answers: [][]string{{}}}, engine.ErrInvalidResponse},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, nil)
			bad := respond(env, time.Minute, tt.r)
			// A rejected response must leave the task open for a valid one.
			good := respond(env, 2*time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"B"}}})
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, question())
			if got := rejectionType(t, bad); got != tt.want {
				t.Errorf("rejection = %s, want %s", got, tt.want)
			}
			if good.rejected != nil {
				t.Fatalf("valid answer rejected: %v", good.rejected)
			}
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil {
				t.Fatal(err)
			}
			if d.Responder != "alice" || d.Answers[0][0] != "B" {
				t.Errorf("decision = %+v", d)
			}
		})
	}
}

func TestAnApprovalRefusesAnswers(t *testing.T) {
	for _, kind := range []string{engine.KindApproval, engine.KindToolApproval} {
		t.Run(kind, func(t *testing.T) {
			in := approvalTask(0)
			in.Kind = kind
			env := newEnv(t, nil)
			bad := respond(env, time.Minute, engine.Response{Responder: "alice", Approved: true, Answers: [][]string{{"not-a-choice"}}})
			good := respond(env, 2*time.Minute, engine.Response{Responder: "alice", Approved: true})
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
			if got := rejectionType(t, bad); got != engine.ErrInvalidResponse {
				t.Errorf("rejection = %s, want %s", got, engine.ErrInvalidResponse)
			}
			if good.rejected != nil {
				t.Fatalf("valid approval rejected: %v", good.rejected)
			}
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil {
				t.Fatal(err)
			}
			if !d.Approved || d.Answers != nil {
				t.Errorf("decision = %+v", d)
			}
		})
	}
}

func TestEligibleRespondersDecide(t *testing.T) {
	included := question()
	included.Policy.ExcludeInitiator = false
	tests := []struct {
		name string
		in   engine.TaskInput
		r    engine.Response
	}{
		{"group member", question(), engine.Response{Responder: "carol", Groups: []string{"reviewers"}, Answers: [][]string{{"A"}}}},
		{"initiator not excluded", included, engine.Response{Responder: "bob", Answers: [][]string{{"A"}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, nil)
			respond(env, time.Minute, tt.r)
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, tt.in)
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil {
				t.Fatal(err)
			}
			if d.Responder != tt.r.Responder {
				t.Errorf("decision = %+v", d)
			}
		})
	}
}

// Alice starts a run on the web page with the GitHub login octocat and a Kubernetes account that
// she shares. Bob takes over that login, and watcher has the same Kubernetes account.
func TestOnlyAGitHubIDAndChatAccountsNameTheStarter(t *testing.T) {
	started := engine.AccountIDs(map[string]string{"github": "octocat", "githubID": "1", "slack": "T9/U9", "kubernetes": "system:serviceaccount:ci:shared"}, "slack:T2/U1", "slack:T1/U1")
	if want := []string{"githubID:1", "slack:T1/U1", "slack:T2/U1"}; !slices.Equal(started, want) {
		t.Fatalf("the starter's accounts are %q, want %q", started, want)
	}
	bob := map[string]string{"github": "octocat", "githubID": "2"}
	if refusal := engine.InitiatorRefusal(engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: started}, "bob", bob); refusal != "" {
		t.Errorf("bob, with the login that alice had, is refused: %s", refusal)
	}
	watcher := map[string]string{"kubernetes": "system:serviceaccount:ci:shared", "slack": "T1/U1"}
	if refusal := engine.InitiatorRefusal(engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: started}, "watcher", watcher); refusal != "" {
		t.Errorf("watcher, with alice's Kubernetes account and an unchecked Slack account, is refused: %s", refusal)
	}
	if refusal := engine.InitiatorRefusal(engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: started}, "alice2", map[string]string{"githubID": "1"}); refusal != engine.StartedThis {
		t.Errorf("alice under another name gets %q, want the starter's refusal", refusal)
	}
	if refusal := engine.InitiatorRefusal(engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: started}, "alice2", nil, "slack:T2/U1"); refusal != engine.StartedThis {
		t.Errorf("alice from her second Slack account gets %q, want the starter's refusal", refusal)
	}
}

func TestTheInitiatorIsTheResponderWithTheirAccountInItsSystem(t *testing.T) {
	const refused = engine.StartedThis
	github := func(account string) map[string]string { return map[string]string{"github": account} }
	tests := []struct {
		name                  string
		initiator, id, system string
		r                     engine.Response
		want                  string
	}{
		{"the initiator, by their github account", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "bob", Accounts: github("octocat")}, refused},
		{"the initiator, with their github login in another case", "OctoBob", "", engine.SystemGitHub, engine.Response{Responder: "bob", Accounts: github("octobob")}, refused},
		{"no github account", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "alice"}, "knows no github account for alice"},
		{"an account in another system only", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: map[string]string{"kubernetes": "octocat"}}, "knows no github account for alice"},
		{"another github account", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: github("alice-gh")}, ""},
		{"a username equal to the initiator's login", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "octocat", Groups: []string{"reviewers"}, Accounts: github("someone-else")}, ""},
		{"the initiator, by ID after they renamed their login", "octocat-2", "583231", engine.SystemGitHub, engine.Response{Responder: "bob", Accounts: map[string]string{"github": "octocat", "githubID": "583231"}}, refused},
		{"the ID of someone whose old login the initiator took", "octocat", "42", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: map[string]string{"github": "octocat", "githubID": "583231"}}, ""},
		{"the initiator, by login on a run that has their ID", "OctoCat", "583231", engine.SystemGitHub, engine.Response{Responder: "bob", Accounts: github("octocat")}, refused},
		{"the initiator, by login on a run without an ID", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "bob", Accounts: map[string]string{"github": "octocat", "githubID": "583231"}}, refused},
		{"someone else, by login on a run without an ID", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: map[string]string{"github": "alice-gh", "githubID": "42"}}, ""},
		{"a login equal to the initiator's ID", "octocat", "583231", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: github("583231")}, ""},
		{"an ID equal to the initiator's login", "583231", "999", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: map[string]string{"githubID": "583231"}}, ""},
		{"an ID on a run that has only the same login", "583231", "", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: map[string]string{"githubID": "583231"}}, "only a GitHub ID for the other"},
		{"an ID on a run that has only a login", "octocat", "", engine.SystemGitHub, engine.Response{Responder: "alice", Accounts: map[string]string{"githubID": "583231"}}, "only a GitHub ID for the other"},
		{"the initiator, by their kubernetes username", "system:serviceaccount:ci:Deployer", "", engine.SystemKubernetes, engine.Response{Responder: "bob", Accounts: map[string]string{"kubernetes": "system:serviceaccount:ci:Deployer"}}, refused},
		{"a kubernetes username that differs in case", "system:serviceaccount:ci:Deployer", "", engine.SystemKubernetes, engine.Response{Responder: "alice", Accounts: map[string]string{"kubernetes": "system:serviceaccount:ci:deployer"}}, ""},
		{"the initiator of a run started through the inbox, by inbox user name", "alice", "", engine.SystemInbox, engine.Response{Responder: "alice"}, refused},
		{"the initiator of a run started through the inbox, answering through a bridge", "alice", "", engine.SystemInbox, engine.Response{Responder: "alice", Via: "bridge"}, refused},
		{"another person on a run started through the inbox, with no accounts", "alice", "", engine.SystemInbox, engine.Response{Responder: "bob", Via: "bridge"}, ""},
		{"a person named as the agent that started the run", "bob", "", engine.SystemAgent, engine.Response{Responder: "bob"}, "knows no agent account for bob"},
		{"a person with the agent's name as an agent account", "factory", "", engine.SystemAgent, engine.Response{Responder: "bob", Accounts: map[string]string{engine.SystemAgent: "factory"}}, "knows no agent account for bob"},
		{"a task from before systems, by username", "bob", "", "", engine.Response{Responder: "Bob"}, refused},
		{"a task from before systems, by any account", "octocat", "", "", engine.Response{Responder: "bob", Accounts: map[string]string{"kubernetes": "x", "github": "OctoCat"}}, refused},
		{"a task from before systems, someone else", "octocat", "", "", engine.Response{Responder: "alice", Accounts: github("alice-gh")}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := question()
			in.Initiator, in.InitiatorSystem, in.InitiatorAccounts = tt.initiator, tt.system, engine.AccountIDs(map[string]string{"githubID": tt.id})
			env := newEnv(t, nil)
			tt.r.Answers = [][]string{{"A"}}
			got := respond(env, time.Minute, tt.r)
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
			if tt.want == "" {
				if got.rejected != nil || got.decision == nil || got.decision.Responder != tt.r.Responder {
					t.Fatalf("rejected %v, decision %+v", got.rejected, got.decision)
				}
				return
			}
			if rejectionType(t, got) != engine.ErrIneligible || !strings.Contains(got.rejected.Error(), tt.want) {
				t.Errorf("rejection = %v, want %s saying %q", got.rejected, engine.ErrIneligible, tt.want)
			}
		})
	}
}

func TestFreeTextQuestionAcceptsAnything(t *testing.T) {
	in := question()
	in.Questions = []kagent.Question{{Question: "Why?"}}
	env := newEnv(t, nil)
	respond(env, time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"because"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestMultipleSelectAllowsSeveral(t *testing.T) {
	in := question()
	in.Questions[0].Multiple = true
	env := newEnv(t, nil)
	respond(env, time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"A", "B"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestDeadlineProducesATimedOutDecision(t *testing.T) {
	env := newEnv(t, nil)
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, question())
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if !d.TimedOut || d.Approved || d.Responder != "" {
		t.Errorf("decision = %+v", d)
	}
}

func TestSecondResponderGetsTheFirstDecision(t *testing.T) {
	in := question()
	in.Policy.ExcludeInitiator = false
	in.Kind = engine.KindApproval
	in.Questions = nil
	env := newEnv(t, nil)
	first := respond(env, time.Minute, engine.Response{Responder: "alice", Approved: true})
	second := respond(env, time.Minute, engine.Response{Responder: "bob", Approved: false})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)

	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if first.rejected != nil {
		t.Fatalf("first responder rejected: %v", first.rejected)
	}
	if d.Responder != "alice" || !d.Approved {
		t.Errorf("first decision must stand: %+v", d)
	}
	if second.decision == nil && second.rejected == nil {
		return // The task closed before the second update was delivered, which is also safe.
	}
	if second.decision != nil && second.decision.Responder != "alice" {
		t.Errorf("second responder replaced the decision: %+v", second.decision)
	}
}

func TestFreeTextQuestionRefusesABlankAnswer(t *testing.T) {
	in := question()
	in.Questions = []kagent.Question{{Question: "Why?"}}
	env := newEnv(t, nil)
	blank := respond(env, time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{""}}})
	respond(env, 2*time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"because"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	if got := rejectionType(t, blank); got != engine.ErrInvalidResponse {
		t.Errorf("rejection = %s, want %s", got, engine.ErrInvalidResponse)
	}
}

// The task is in the inbox whether or not the notification went out, so a notifier that
// is down must not lose it.
func TestAFailedNotificationStillLetsTheTaskBeDecided(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.Notify, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("notifier is down"))
	respond(env, time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, question())
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if d.Responder != "alice" {
		t.Errorf("decision = %+v", d)
	}
}

func remindedTask() engine.TaskInput {
	in := question()
	in.Title = "assistant asks"
	in.Tools = []kagent.Tool{{ID: "t1", Name: "restart", Args: map[string]any{"password": "hunter2"}}}
	in.Deadline = 10 * time.Hour
	in.Policy.Remind = &ir.Remind{Every: 2 * time.Hour, Agent: "notifier"}
	return in
}

func remindEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, *fakea2a.Server) {
	t.Helper()
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "told alice"}))
	t.Cleanup(fake.Close)
	env := testutil.WorkflowEnv(newSuite())
	engine.Register(env, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}, InboxURL: "https://inbox"}, inboxkey.Keys)
	return env, fake
}

func leakFreeReminders(t *testing.T, fake *fakea2a.Server) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, open := range fake.Opens() {
		parts := open["parts"].([]map[string]any)
		for _, p := range parts {
			for _, leak := range []string{"Q?", "restart", "password", "hunter2"} {
				if strings.Contains(p["text"].(string), leak) {
					t.Errorf("reminder leaked %q: %s", leak, p["text"])
				}
			}
		}
		_, body, _ := strings.Cut(parts[len(parts)-1]["text"].(string), "```json\n")
		body, _, _ = strings.Cut(body, "\n```")
		var data map[string]any
		if err := json.Unmarshal([]byte(body), &data); err != nil {
			t.Fatalf("reminder data %q: %v", body, err)
		}
		out = append(out, data)
	}
	return out
}

// holdOpenAfterDecision makes the audit write take d, so a decided task stays open that long.
func holdOpenAfterDecision(env *testsuite.TestWorkflowEnvironment, d time.Duration) {
	var a *engine.Activities
	env.OnActivity(a.Audit, mock.Anything, mock.Anything, mock.Anything).After(d).Return(nil)
}

func TestRemindersStartTheNotifierWhileTheTaskIsOpen(t *testing.T) {
	env, fake := remindEnv(t)
	holdOpenAfterDecision(env, 2*time.Hour)
	respond(env, 5*time.Hour, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, remindedTask())
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	reminder := func(n int, age string) map[string]any {
		return map[string]any{
			"task": testTask.ID, "namespace": "ns", "workflow": "wf", "step": "s", "kind": engine.KindQuestion, "title": "assistant asks",
			"age": age, "reminder": float64(n), "inbox": "https://inbox",
			"assignees": map[string]any{"users": []any{"alice", "bob"}, "groups": []any{"reviewers"}},
		}
	}
	want := []map[string]any{reminder(1, "2h0m0s"), reminder(2, "4h0m0s")}
	if got := leakFreeReminders(t, fake); !reflect.DeepEqual(got, want) {
		t.Errorf("reminders = %v, want %v", got, want)
	}
}

func TestNoReminderStartsAtOrAfterTheDeadline(t *testing.T) {
	env, fake := remindEnv(t)
	in := remindedTask()
	in.Deadline = 4 * time.Hour
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if got := leakFreeReminders(t, fake); !d.TimedOut || len(got) != 1 || got[0]["age"] != "2h0m0s" {
		t.Errorf("decision = %+v, reminders = %v, want a timeout after one reminder at 2h", d, got)
	}
}

func TestAReminderGoesOutAfterARefusedFirstAttempt(t *testing.T) {
	env, fake := remindEnv(t)
	refuseFirstSend(fake)
	in := remindedTask()
	in.Deadline = 4 * time.Hour
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if got := leakFreeReminders(t, fake); len(got) != 1 {
		t.Errorf("reminders = %v, want the one at 2h sent on its second attempt", got)
	}
}

func TestAFailedReminderLeavesTheTaskOpen(t *testing.T) {
	env, _ := remindEnv(t)
	var a *engine.Activities
	tried := map[string]bool{}
	env.OnActivity(a.Remind, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SendOpeningInput) error {
		tried[in.MessageID] = true
		return errors.New("notifier is down")
	})
	respond(env, 5*time.Hour, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, remindedTask())
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil {
		t.Fatal(err)
	}
	if d.Responder != "alice" || len(tried) != 2 {
		t.Errorf("decision = %+v after %d failed reminders, want alice's after 2", d, len(tried))
	}
}

func TestATaskStopsRemindingAfterMaxReminders(t *testing.T) {
	env, _ := remindEnv(t)
	var a *engine.Activities
	sent := map[string]bool{}
	env.OnActivity(a.Remind, mock.Anything, mock.Anything).Return(func(_ context.Context, in engine.SendOpeningInput) error {
		sent[in.MessageID] = true
		return nil
	})
	in := remindedTask()
	in.Deadline = 0
	in.Policy.Remind.Every = time.Minute
	respond(env, 2*engine.MaxReminders*time.Minute, engine.Response{Responder: "alice", Answers: [][]string{{"A"}}})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(sent) != engine.MaxReminders {
		t.Errorf("%d reminders, want %d", len(sent), engine.MaxReminders)
	}
}

func TestALateResponderIsToldTheDeadlinePassed(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	deadlineAt := start.Add(time.Minute)
	for _, tt := range []struct {
		name string
		at   time.Time
	}{
		{"received at the deadline", deadlineAt},
		{"received without a time", time.Time{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, nil)
			env.SetStartTime(start)
			var a *engine.Activities
			env.OnActivity(a.Notify, mock.Anything, mock.Anything, mock.Anything).After(5 * time.Minute).Return(nil)
			late := respond(env, 2*time.Minute, engine.Response{Responder: "alice", Approved: true, At: tt.at})
			in := approvalTask(time.Minute)
			in.DeadlineAt = deadlineAt
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, in)
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil {
				t.Fatal(err)
			}
			if !d.TimedOut {
				t.Fatalf("decision = %+v, want timed out", d)
			}
			if !deadlinePassed(late.rejected) {
				t.Errorf("late response error = %v, want %s: the deadline passed", late.rejected, engine.ErrAlreadyDecided)
			}
		})
	}
}

func liveNamespace() string {
	return cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")
}

type liveTemporal struct {
	t *testing.T
	client.Client
}

func dialTemporal(t *testing.T) liveTemporal {
	c := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
		t.Fatal(err)
	}
	return liveTemporal{t, c}
}

func (c liveTemporal) startWorker(queue string) worker.Worker {
	w := testutil.Worker(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	return w
}

func (c liveTemporal) respond(id string, at time.Time) <-chan error {
	return c.answer(id, engine.Response{Responder: "alice", Approved: true, At: at})
}

func (c liveTemporal) answer(id string, r engine.Response) <-chan error {
	got := make(chan error, 1)
	go func() {
		task, err := c.DescribeWorkflow(c.t.Context(), id, "")
		var h client.WorkflowUpdateHandle
		if err == nil {
			h, err = c.UpdateWorkflow(c.t.Context(), client.UpdateWorkflowOptions{
				WorkflowID: id, RunID: task.WorkflowExecution.RunID, UpdateName: engine.RespondUpdate, WaitForStage: client.WorkflowUpdateStageCompleted,
				Args: []any{inboxkey.Sign(task.WorkflowExecution, r)},
			})
		}
		if err == nil {
			err = h.Get(c.t.Context(), nil)
		}
		got <- err
	}()
	return got
}

func deadlinePassed(err error) bool {
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	return ok && app.Type() == engine.ErrAlreadyDecided && app.Message() == "the deadline passed"
}

func approvalTask(deadline time.Duration) engine.TaskInput {
	return engine.TaskInput{Namespace: "ns", Workflow: "wf", Step: "s", Kind: engine.KindApproval, Title: "T",
		Policy: ir.Policy{Users: []string{"alice"}}, Deadline: deadline}
}

func (c liveTemporal) startTask(queue string, deadline time.Duration) (client.WorkflowRun, string, time.Time) {
	task := approvalTask(deadline)
	task.DeadlineAt = time.Now().Add(deadline)
	id := queue + "/h"
	run, err := c.ExecuteWorkflow(c.t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.HumanTaskWorkflowName, task)
	if err != nil {
		c.t.Fatal(err)
	}
	return run, id, task.DeadlineAt
}

func TestResponseAfterTheDeadlineInTheSameTaskIsRefused(t *testing.T) {
	t.Parallel()
	c := dialTemporal(t)
	queue := testutil.Queue(t)
	w1 := c.startWorker(queue)
	run, id, _ := c.startTask(queue, 3*time.Second)
	time.Sleep(time.Second)
	w1.Stop()
	time.Sleep(4 * time.Second)
	got := c.respond(id, time.Now())
	time.Sleep(time.Second)
	defer c.startWorker(queue).Stop()
	rejected := <-got
	var d engine.Decision
	if err := run.Get(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	if !d.TimedOut {
		t.Errorf("a response after the deadline became the decision: %+v", d)
	}
	if !deadlinePassed(rejected) {
		t.Errorf("late response error = %v, want %s: the deadline passed", rejected, engine.ErrAlreadyDecided)
	}
}

func TestResponseBeforeTheDeadlineCountsWhenTheWorkerIsDown(t *testing.T) {
	c := dialTemporal(t)
	queue := testutil.Queue(t)
	w1 := c.startWorker(queue)
	run, id, _ := c.startTask(queue, 4*time.Second)
	time.Sleep(time.Second)
	w1.Stop()
	time.Sleep(time.Second)
	got := c.respond(id, time.Now())
	time.Sleep(4 * time.Second)
	defer c.startWorker(queue).Stop()
	if err := <-got; err != nil {
		t.Errorf("response sent before the deadline was refused: %v", err)
	}
	var d engine.Decision
	if err := run.Get(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	if d.TimedOut || d.Responder != "alice" {
		t.Errorf("decision = %+v, want alice's", d)
	}
}

func (c liveTemporal) humanTaskParent(stamp, childQueue string, deadline time.Duration) (client.WorkflowRun, string) {
	if err := engine.RegisterSearchAttributes(c.t.Context(), c.OperatorService(), liveNamespace()); err != nil {
		c.t.Fatal(err)
	}
	parentQueue, childID := "parent-"+stamp, childQueue+"/h"
	w := testutil.Worker(c.Client, parentQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) (engine.Decision, error) {
		return engine.ExecuteHumanTask(ctx, workflow.ChildWorkflowOptions{WorkflowID: childID, TaskQueue: childQueue}, approvalTask(deadline))
	}, workflow.RegisterOptions{Name: "parent"})
	if err := w.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(w.Stop)
	run, err := c.ExecuteWorkflow(c.t.Context(), client.StartWorkflowOptions{ID: parentQueue, TaskQueue: parentQueue}, "parent")
	if err != nil {
		c.t.Fatal(err)
	}
	return run, childID
}

func (c liveTemporal) awaitInboxDeadline(id string) time.Time {
	for {
		desc, err := c.DescribeWorkflow(c.t.Context(), id, "")
		if err == nil {
			var memo engine.TaskMemo
			if err := converter.GetDefaultDataConverter().FromPayload(desc.Memo.Fields[engine.TaskMemoField], &memo); err != nil {
				c.t.Fatal(err)
			}
			return *memo.DeadlineAt
		}
		if _, ok := errors.AsType[*serviceerror.NotFound](err); !ok {
			c.t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestATaskThatStartsLateTimesOutAtTheInboxDeadline(t *testing.T) {
	t.Parallel()
	c := dialTemporal(t)
	stamp := time.Now().Format("150405.000")
	childQueue := "child-" + stamp
	run, id := c.humanTaskParent(stamp, childQueue, 4*time.Second)
	deadline := c.awaitInboxDeadline(id)
	time.Sleep(3 * time.Second)
	defer c.startWorker(childQueue).Stop()
	time.Sleep(time.Until(deadline.Add(time.Second)))
	rejected := <-c.respond(id, time.Now())
	var d engine.Decision
	if err := run.Get(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	if !d.TimedOut {
		t.Errorf("a response after the inbox's deadline became the decision: %+v", d)
	}
	if rejected == nil {
		t.Error("a response after the inbox's deadline was accepted")
	}
}

func TestResponseBeforeTheDeadlineCountsWhenTheTaskStartsLate(t *testing.T) {
	c := dialTemporal(t)
	stamp := time.Now().Format("150405.000")
	childQueue := "child-" + stamp
	run, id := c.humanTaskParent(stamp, childQueue, 3*time.Second)
	deadline := c.awaitInboxDeadline(id)
	got := c.respond(id, time.Now())
	time.Sleep(time.Until(deadline.Add(time.Second)))
	defer c.startWorker(childQueue).Stop()
	if err := <-got; err != nil {
		t.Errorf("response sent before the deadline was refused: %v", err)
	}
	var d engine.Decision
	if err := run.Get(t.Context(), &d); err != nil {
		t.Fatal(err)
	}
	if d.TimedOut || d.Responder != "alice" {
		t.Errorf("decision = %+v, want alice's", d)
	}
}

// Alice decides, the inbox tells her so, and the parent cancels the task before Audit
// finishes, or before the notification does. Her decision stands and gets its audit line.
func TestADecisionCancelledBeforeAuditStands(t *testing.T) {
	for _, tt := range []struct {
		name          string
		notify, audit time.Duration
	}{
		{"during the notification", 3 * time.Minute, 0},
		{"during the audit", 0, time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, nil)
			var a *engine.Activities
			env.OnActivity(a.Notify, mock.Anything, mock.Anything, mock.Anything).After(tt.notify).Return(nil)
			audited := false
			env.OnActivity(a.Audit, mock.Anything, mock.Anything, mock.Anything).After(tt.audit).Return(func(context.Context, engine.TaskInput, engine.Decision) error {
				audited = true
				return nil
			})
			alice := respond(env, time.Minute, engine.Response{Responder: "alice", Approved: true})
			env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute+time.Second)
			env.ExecuteWorkflow(engine.HumanTaskWorkflowName, approvalTask(time.Hour))
			if alice.decision == nil || alice.decision.Responder != "alice" {
				t.Fatalf("alice was not told her decision stood: %+v, %v", alice.decision, alice.rejected)
			}
			var d engine.Decision
			if err := env.GetWorkflowResult(&d); err != nil || d.Responder != "alice" || !d.Approved {
				t.Errorf("the task returned %+v, %v, want alice's approval", d, err)
			}
			if !audited {
				t.Error("alice was told her decision stood, and no audit line was written")
			}
		})
	}
}

func TestAnAuditOutageEndsACancelledTaskAfterItsBound(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.Notify, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.Audit, mock.Anything, mock.Anything, mock.Anything).After(24 * time.Hour).Return(nil)
	respond(env, time.Minute, engine.Response{Responder: "alice", Approved: true})
	start := env.Now()
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute+time.Second)
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, approvalTask(time.Hour))
	var d engine.Decision
	if err := env.GetWorkflowResult(&d); err != nil || !d.Approved {
		t.Errorf("the task returned %+v, %v, want alice's approval", d, err)
	}
	if took := env.Now().Sub(start); took > 10*time.Minute {
		t.Errorf("the cancelled task stayed open %s waiting for its audit", took)
	}
}

type workflowsOnly struct{ w worker.Worker }

func (r workflowsOnly) RegisterWorkflowWithOptions(w any, o workflow.RegisterOptions) {
	r.w.RegisterWorkflowWithOptions(w, o)
}

// Alice decides, and Audit holds until the test releases it. In the cancelled case, the
// parent cancels the task while it waits. Either way the task returns her decision and writes its audit line. With
// KW_E2E_RECORD_DIR set, it keeps each history for TestReplayRecordedHistories.
func TestAPersonsDecisionIsAuditedOnTheDevServer(t *testing.T) {
	c := dialTemporal(t)
	for name, cancel := range map[string]bool{"human_task_audited_v1": false, "human_task_cancelled_mid_audit_v1": true} {
		t.Run(name, func(t *testing.T) {
			queue := testutil.Queue(t)
			auditing, release := make(chan struct{}, 1), make(chan struct{})
			audited := make(chan engine.Decision, 1)
			w := testutil.Worker(c.Client, queue, worker.Options{})
			engine.Register(workflowsOnly{w}, nil, inboxkey.Keys)
			w.RegisterActivityWithOptions(func(context.Context, engine.TaskInput, string) error { return nil }, activity.RegisterOptions{Name: "Notify"})
			w.RegisterActivityWithOptions(func(_ context.Context, _ engine.TaskInput, d engine.Decision) error {
				auditing <- struct{}{}
				<-release
				audited <- d
				return nil
			}, activity.RegisterOptions{Name: "Audit"})
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			defer w.Stop()
			run, id, _ := c.startTask(queue, time.Hour)
			responded := c.respond(id, time.Now())
			<-auditing
			if err := <-responded; err != nil {
				t.Fatal(err)
			}
			if cancel {
				if err := c.CancelWorkflow(t.Context(), id, ""); err != nil {
					t.Fatal(err)
				}
				c.awaitTimer(id, 5*time.Minute)
			}
			close(release)
			var got engine.Decision
			if err := run.Get(t.Context(), &got); err != nil || got.Responder != "alice" {
				t.Fatalf("the task returned %+v, %v, want alice's decision", got, err)
			}
			if d := <-audited; d.Responder != "alice" {
				t.Errorf("audit line for %+v, want alice's decision", d)
			}
			c.record(id, name)
		})
	}
}

func (c liveTemporal) history(id string) *historypb.History {
	return c.runHistory(id, "")
}

func (c liveTemporal) runHistory(id, run string) *historypb.History {
	iter := c.GetWorkflowHistory(c.t.Context(), id, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	h := &historypb.History{}
	for iter.HasNext() {
		e, err := iter.Next()
		if err != nil {
			c.t.Fatal(err)
		}
		h.Events = append(h.Events, e)
	}
	return h
}

func (c liveTemporal) awaitTimer(id string, d time.Duration) {
	for range 100 {
		for _, e := range c.history(id).Events {
			if e.GetTimerStartedEventAttributes().GetStartToFireTimeout().AsDuration() == d {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.t.Fatalf("%s started no %s timer", id, d)
}

func (c liveTemporal) record(id, name string) {
	c.recordHistory(c.history(id), id, name)
}

func (c liveTemporal) recordHistory(h *historypb.History, id, name string) {
	dir := os.Getenv("KW_E2E_RECORD_DIR")
	if dir == "" {
		return
	}
	data, err := protojson.MarshalOptions{Indent: "  "}.Marshal(h)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".json"), data, 0o644); err != nil {
		c.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".workflowid"), []byte(id), 0o644); err != nil {
		c.t.Fatal(err)
	}
}

// The test environment can't hold an activity in a task queue and caps unlimited retries at
// ten, so it checks the bound the server enforces. An activity with no ScheduleToClose of
// its own may wait as long as its workflow runs, however long no worker polls.
func TestAuditHasNoScheduleToCloseOfItsOwn(t *testing.T) {
	env := newEnv(t, nil)
	const lifetime = 30 * 24 * time.Hour
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{WorkflowRunTimeout: lifetime})
	var got time.Duration
	env.SetOnActivityStartedListener(func(ai *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if ai.ActivityType.Name == "Audit" {
			got = ai.ScheduleToCloseTimeout
		}
	})
	respond(env, time.Minute, engine.Response{Responder: "alice", Approved: true})
	env.ExecuteWorkflow(engine.HumanTaskWorkflowName, engine.TaskInput{
		Namespace: "ns", Workflow: "wf", Step: "s", Kind: engine.KindApproval, Title: "T",
		Policy: ir.Policy{Users: []string{"alice"}}, Deadline: 48 * time.Hour,
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if got != lifetime {
		t.Errorf("Audit may wait %s for a worker, want the workflow's %s", got, lifetime)
	}
}

// An update that passed validation in the task of another decision gets that decision's refusal, and a click
// that wasn't first never counts. This is the handler alone, because the SDK runs a handler right after its
// validator, so no dev server run reaches it (TestAClickInTheTaskOfAMessageIsRefused).
func TestASecondAnswerFromTheSamePersonCountsOnce(t *testing.T) {
	now := time.Now()
	for name, tt := range map[string]struct {
		before  *engine.Decision
		by      string
		refusal string
	}{
		"no decision yet": {nil, "alice", ""},
		"the same person": {&engine.Decision{Responder: "alice", Approved: true}, "alice", ""},
		"someone else":    {&engine.Decision{Responder: "bob", Approved: true}, "alice", "already decided by bob"},
		"a message":       {&engine.Decision{Responder: "alice", Replied: true}, "alice", engine.MessageFirst},
		"a deadline":      {&engine.Decision{TimedOut: true}, "alice", "the deadline passed"},
	} {
		t.Run(name, func(t *testing.T) {
			d, err := engine.Settle(&tt.before, engine.Response{Responder: tt.by, Approved: true}, now)
			if tt.refusal == "" && (err != nil || d == nil || d.Responder != tt.by) {
				t.Errorf("got %+v, %v, want alice's decision", d, err)
			}
			if tt.refusal != "" && (d != nil || err == nil || !strings.Contains(err.Error(), tt.refusal)) {
				t.Errorf("got %+v, %v, want the refusal %q", d, err, tt.refusal)
			}
		})
	}
}
