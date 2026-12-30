package engine_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func excludingApproval() ir.Step {
	step := approvalStep(false)
	step.Approval.Policy.ExcludeInitiator = true
	return step
}

// startRun runs in and reports how many human tasks it started and the run's error.
func startRun(t *testing.T, fake *fakea2a.Server, in engine.RunInput) (int, error) {
	t.Helper()
	env := newEnv(t, fake)
	tasks := 0
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(
		func(_ workflow.Context, _ engine.TaskInput) (*engine.Decision, error) {
			tasks++
			return &engine.Decision{Responder: "alice", Approved: true}, nil
		})
	in.Event, in.Input = map[string]any{"id": "start"}, map[string]any{"v": "1"}
	env.ExecuteWorkflow(engine.RunWorkflowName, in)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	return tasks, env.GetWorkflowError()
}

func TestATaskThatExcludesAnUnmappedInitiatorFailsWhenItIsCreated(t *testing.T) {
	tests := []struct {
		name string
		in   engine.RunInput
		want string
	}{
		{"github initiator the inbox maps", engine.RunInput{Initiator: "octocat", InitiatorSystem: engine.SystemGitHub}, ""},
		{"github initiator the inbox doesn't map", engine.RunInput{Initiator: "octocat", InitiatorSystem: engine.SystemGitHub, InitiatorUnmapped: true}, "github user \"octocat\""},
		{"initiator the sender chose", engine.RunInput{Initiator: "alice", InitiatorUnmapped: true}, "doesn't verify who sent it"},
		{"sender that named no initiator", engine.RunInput{InitiatorUnmapped: true}, "doesn't verify who sent it"},
		{"run nobody caused", engine.RunInput{}, ""},
		{"run from before initiators had systems", engine.RunInput{Initiator: "bob"}, "started before"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.Definition = definition(excludingApproval())
			tasks, err := startRun(t, nil, tt.in)
			if tt.want == "" {
				if err != nil || tasks != 1 {
					t.Fatalf("error = %v with %d tasks, want one task", err, tasks)
				}
				return
			}
			if engine.ErrorType(err) != engine.ErrInitiatorUnmapped || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "step ok") {
				t.Errorf("error = %v, want %s naming step ok and %q", err, engine.ErrInitiatorUnmapped, tt.want)
			}
			if tasks != 0 {
				t.Errorf("%d human tasks started, want none", tasks)
			}
		})
	}
}

func TestAPolicyThatDoesNotExcludeTheInitiatorNeedsNoMapping(t *testing.T) {
	tasks, err := startRun(t, nil, engine.RunInput{Definition: definition(approvalStep(false)), Initiator: "alice", InitiatorUnmapped: true})
	if err != nil || tasks != 1 {
		t.Fatalf("error = %v with %d tasks, want one task", err, tasks)
	}
}

func TestAnAgentsQuestionThatExcludesAnUnmappedInitiatorFailsTheStep(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}))
	step := agentStep("a", "go")
	step.Agent.Policy.ExcludeInitiator = true
	step.MaxAttempts = 2
	tasks, err := startRun(t, fake, engine.RunInput{Definition: definition(step), Initiator: "octocat", InitiatorSystem: engine.SystemGitHub, InitiatorUnmapped: true})
	if engine.ErrorType(err) != engine.ErrInitiatorUnmapped || tasks != 0 {
		t.Fatalf("error = %v with %d tasks, want %s and none", err, tasks, engine.ErrInitiatorUnmapped)
	}
	if opens := len(fake.Opens()); opens != 1 {
		t.Errorf("%d agent sessions, want 1: the failure must not be retried", opens)
	}
}

func TestAnAgentsQuestionAndAnApprovalKnowTheInitiatorsGitHubID(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(
		fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")},
		fakea2a.Stage{State: completed, Text: "ok"},
	)))
	tasks := people(env)
	env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: definition(agentStep("a", "go"), excludingApproval()),
		Input: map[string]any{"v": "1"}, Initiator: "octocat", InitiatorSystem: engine.SystemGitHub,
		InitiatorAccounts: []string{"githubID:583231", "slack:T1/U1"}})
	var got [][2]string
	for _, task := range *tasks {
		got = append(got, [2]string{task.Kind, strings.Join(task.InitiatorAccounts, " ")})
	}
	if want := [][2]string{{engine.KindQuestion, "githubID:583231 slack:T1/U1"}, {engine.KindApproval, "githubID:583231 slack:T1/U1"}}; !slices.Equal(got, want) {
		t.Errorf("tasks and the ID they have = %v, want %v (%v)", got, want, env.GetWorkflowError())
	}
}

func TestAWorkflowReadsWhichSystemVerifiedItsInitiator(t *testing.T) {
	tests := []struct {
		name string
		in   engine.RunInput
		want string
	}{
		{"github sender", engine.RunInput{Initiator: "octocat", InitiatorSystem: engine.SystemGitHub}, "octocat in github"},
		{"kubernetes caller", engine.RunInput{Initiator: "system:serviceaccount:ci:deploy", InitiatorSystem: engine.SystemKubernetes}, "system:serviceaccount:ci:deploy in kubernetes"},
		{"initiator the sender chose", engine.RunInput{Initiator: "alice", InitiatorUnmapped: true}, "alice in "},
		{"run nobody caused", engine.RunInput{}, " in "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.Definition = definition(skippedStep())
			tt.in.Definition.Output = map[string]string{"initiator": "${{ run.initiator + ' in ' + run.initiatorSystem }}"}
			tt.in.Event = map[string]any{"id": "start"}
			env := newEnv(t, nil)
			env.ExecuteWorkflow(engine.RunWorkflowName, tt.in)
			var res runResult
			if err := env.GetWorkflowResult(&res); err != nil {
				t.Fatal(err)
			}
			if res.Output["initiator"] != tt.want {
				t.Errorf("output = %q, want %q", res.Output["initiator"], tt.want)
			}
		})
	}
}

// TestTheJSONOfAStarterStaysTheSame has the JSON from before Starter existed. Histories and open runs
// hold it, and a worker of one release reads what another wrote.
func TestTheJSONOfAStarterStaysTheSame(t *testing.T) {
	const (
		alice    = `"Initiator":"alice","InitiatorSystem":"inbox","InitiatorUnmapped":true,"InitiatorAccounts":["githubID:1","slack:T1/U1"]`
		run      = `{"Definition":{"Version":0,"Namespace":"","Name":"","Digest":"","Steps":null,"Output":null},"Input":null,"Event":null,%s}`
		step     = `{"Namespace":"","Workflow":"","Step":"","Agent":"","Message":"","Data":null,"Policy":null,%s,"Timeout":0}`
		task     = `{"Namespace":"","Workflow":"","Step":"","Kind":"","Title":"","Questions":null,"Tools":null,"Policy":{"Users":null,"Groups":null,"ExcludeInitiator":false,"Deadline":0,"FailOnDeadline":false},"Deadline":0,%s}`
		response = `{"responder":"alice","chats":["githubID:1","slack:T1/U1"],"approved":false}`
		sender   = `{"user":"alice","chats":["githubID:1","slack:T1/U1"]}`
	)
	accounts := []string{"githubID:1", "slack:T1/U1"}
	starter := engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorUnmapped: true, InitiatorAccounts: accounts}
	same(t, fmt.Sprintf(run, alice), engine.RunInput{Starter: starter})
	same(t, fmt.Sprintf(step, alice), engine.AgentStepInput{Starter: starter})
	same(t, fmt.Sprintf(task, alice), engine.TaskInput{Starter: starter})
	same(t, fmt.Sprintf(run, `"Initiator":""`), engine.RunInput{})
	same(t, fmt.Sprintf(step, `"Initiator":""`), engine.AgentStepInput{})
	same(t, fmt.Sprintf(task, `"Initiator":""`), engine.TaskInput{})
	same(t, `{"EventID":"e","Initiator":"alice","InitiatorAccounts":["githubID:1","slack:T1/U1"],"InitiatorSystem":"inbox","InitiatorUnmapped":true}`,
		engine.DispatchInput{EventID: "e", Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorUnmapped: true, InitiatorAccounts: accounts})
	same(t, `{"EventID":"e"}`, engine.DispatchInput{EventID: "e"})
	same(t, response, engine.Response{Responder: "alice", CheckedAccounts: accounts})
	same(t, sender, engine.Sender{User: "alice", CheckedAccounts: accounts})
}

// same checks that old decodes to want, and that want encodes to the bytes of old.
func same[T any](t *testing.T, old string, want T) {
	t.Helper()
	var got T
	if err := json.Unmarshal([]byte(old), &got); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("%s decodes to %+v (%v), want %+v", old, got, err, want)
	}
	if b, err := json.Marshal(want); err != nil || string(b) != old {
		t.Errorf("%T encodes to\n%s (%v), want\n%s", want, b, err, old)
	}
}
