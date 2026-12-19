package engine_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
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

// A run that opened an excluding task before the check replays that task, and must still
// fail the next one. Only the first task's check reports the version from before it.
func TestARunThatOpenedATaskBeforeTheCheckFailsItsNextTask(t *testing.T) {
	first, second := excludingApproval(), excludingApproval()
	first.Name, second.Name = "first", "second"
	env := newEnv(t, nil)
	env.OnGetVersion("initiator-unmapped/default-test-workflow-id/s/first/h", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	var opened []string
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(
		func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
			opened = append(opened, in.Step)
			return &engine.Decision{Responder: "alice", Approved: true}, nil
		})
	env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: definition(first, second), Initiator: "octocat", Input: map[string]any{"v": "1"}, Event: map[string]any{"id": "start"}})
	err := env.GetWorkflowError()
	if engine.ErrorType(err) != engine.ErrInitiatorUnmapped || !strings.Contains(err.Error(), "step second") {
		t.Errorf("error = %v, want %s naming step second", err, engine.ErrInitiatorUnmapped)
	}
	if !slices.Equal(opened, []string{"first"}) {
		t.Errorf("tasks opened for %v, want only first", opened)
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
			var res engine.RunResult
			if err := env.GetWorkflowResult(&res); err != nil {
				t.Fatal(err)
			}
			if res.Output["initiator"] != tt.want {
				t.Errorf("output = %q, want %q", res.Output["initiator"], tt.want)
			}
		})
	}
}
