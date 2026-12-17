package engine_test

import (
	"bufio"
	"bytes"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/compiler"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/ir"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

// regressionWorkflow compiles the Workflow in examples/agentevals-regression/workflow.yaml.
func regressionWorkflow(t *testing.T) ir.Definition {
	t.Helper()
	raw, err := os.ReadFile("../../examples/agentevals-regression/workflow.yaml")
	if err != nil {
		t.Fatal(err)
	}
	doc, err := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw))).Read()
	if err != nil {
		t.Fatal(err)
	}
	var wf v1alpha1.Workflow
	if err := yaml.UnmarshalStrict(doc, &wf); err != nil {
		t.Fatal(err)
	}
	def, err := compiler.Compile(&wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *def
}

// regressionEnv runs the example with every human task approved, and records the tasks.
func regressionEnv(t *testing.T, fake *fakea2a.Server) (*testsuite.TestWorkflowEnvironment, func() []engine.TaskInput) {
	env := newEnv(t, fake)
	var a *engine.Activities
	env.OnActivity(a.Subscribe, mock.Anything, mock.Anything).Return(nil)
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", engine.UnsubscribeSignal, mock.Anything).Return(nil)
	var mu sync.Mutex
	var tasks []engine.TaskInput
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		mu.Lock()
		defer mu.Unlock()
		tasks = append(tasks, in)
		return &engine.Decision{Responder: "alice", Approved: true}, nil
	})
	return env, func() []engine.TaskInput {
		mu.Lock()
		defer mu.Unlock()
		return tasks
	}
}

func regressionVerdict(passed bool, threshold float64) engine.WaitEvent {
	status, score := "FAILED", 0.0
	if passed {
		status, score = "PASSED", 1
	}
	return engine.WaitEvent{Step: "verdict", Event: map[string]any{
		"id": "ctx-0/cluster-check", "type": "agentevals.verdict", "source": "agentevals-scorer", "subject": "ctx-0",
		"data": map[string]any{
			"session_id": "ctx-0", "agent": "kagent/cluster-check", "eval_set": "cluster-check",
			"thresholds": map[string]any{"tool_trajectory_avg_score": threshold},
			"passed":     passed, "scores": map[string]any{"tool_trajectory_avg_score": score},
			"details": map[string]any{"tool_trajectory_avg_score": map[string]any{"status": status, "threshold": threshold}},
		},
	}}
}

func TestAgentevalsRegressionExample(t *testing.T) {
	answered := []fakea2a.Stage{{State: completed, Text: "default, kagent, kube-system"}}
	asks := []fakea2a.Stage{
		{State: paused, Request: fakea2a.AskUser("q1", "Which namespaces?", "A", "B")},
		{State: completed, Text: "default, kagent, kube-system"},
	}
	summary := []fakea2a.Stage{{State: completed, Text: "the trajectory changed"}}
	passing, failing := regressionVerdict(true, 1), regressionVerdict(false, 1)
	for _, tc := range []struct {
		name     string
		run      []fakea2a.Stage
		explain  []fakea2a.Stage
		verdict  *engine.WaitEvent
		statuses map[string]string
		alert    []string
	}{
		{name: "passing verdict", run: answered, verdict: &passing,
			statuses: map[string]string{"run": "succeeded", "verdict": "succeeded", "explain": "skipped", "alert": "skipped"}},
		{name: "regression", run: answered, explain: summary, verdict: &failing,
			statuses: map[string]string{"run": "succeeded", "verdict": "succeeded", "explain": "succeeded", "alert": "succeeded"},
			alert:    []string{"Session ctx-0. Verdict: ", `"status":"FAILED"`, "Summary: the trajectory changed"}},
		{name: "no verdict", run: answered,
			statuses: map[string]string{"run": "succeeded", "verdict": "timed_out", "explain": "skipped", "alert": "succeeded"},
			alert:    []string{"No verdict arrived from the scorer in 10 minutes for session ctx-0."}},
		{name: "verdict for other thresholds", run: answered, verdict: new(regressionVerdict(true, 0.5)),
			statuses: map[string]string{"run": "succeeded", "verdict": "timed_out", "explain": "skipped", "alert": "succeeded"},
			alert:    []string{"No verdict arrived"}},
		{name: "explainer fails", run: answered, explain: []fakea2a.Stage{{State: failed, Text: "model error"}}, verdict: &failing,
			statuses: map[string]string{"run": "succeeded", "verdict": "succeeded", "explain": "succeeded", "alert": "succeeded"},
			alert:    []string{"Verdict: "}},
		{name: "explainer asks a question", run: answered, explain: asks, verdict: &failing,
			statuses: map[string]string{"run": "succeeded", "verdict": "succeeded", "explain": "succeeded", "alert": "succeeded"},
			alert:    []string{"Verdict: "}},
		{name: "agent under test asks a question", run: asks, verdict: &passing,
			statuses: map[string]string{"run": "succeeded", "verdict": "skipped", "explain": "skipped", "alert": "succeeded"},
			alert:    []string{"The agent under test ended failed, so there is no session to score."}},
		{name: "agent under test fails", run: []fakea2a.Stage{{State: failed, Text: "model error"}},
			statuses: map[string]string{"run": "succeeded", "verdict": "skipped", "explain": "skipped", "alert": "succeeded"},
			alert:    []string{"The agent under test ended failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			fake.PlanText = func(text string) []fakea2a.Stage {
				if strings.HasPrefix(text, "List the namespaces") {
					return tc.run
				}
				return tc.explain
			}
			env, tasks := regressionEnv(t, fake)
			if tc.verdict != nil {
				env.RegisterDelayedCallback(func() { env.SignalWorkflow(engine.WaitEventSignal, *tc.verdict) }, time.Minute)
			}
			start := env.Now()
			res, err := run(t, env, regressionWorkflow(t), map[string]any{
				"evalSet": "cluster-check", "thresholds": map[string]any{"tool_trajectory_avg_score": 1.0},
			})
			if err != nil {
				t.Fatalf("the run failed: %v", err)
			}
			for step, want := range tc.statuses {
				if got := res.Steps[step].Status; string(got) != want {
					t.Errorf("step %s = %s, want %s", step, got, want)
				}
			}
			var titles []string
			for _, task := range tasks() {
				if task.Step != "alert" {
					t.Errorf("a %s task opened for step %s; only the alert may ask a person", task.Kind, task.Step)
					continue
				}
				titles = append(titles, task.Title)
			}
			wantAlert := tc.statuses["alert"] == "succeeded"
			if wantAlert != (len(titles) == 1) || len(titles) > 1 {
				t.Fatalf("alert titles %q, want an alert: %v", titles, wantAlert)
			}
			for _, want := range tc.alert {
				if !strings.Contains(titles[0], want) {
					t.Errorf("alert title %q lacks %q", titles[0], want)
				}
			}
			if wantAlert == (res.Output["passed"] == true) {
				t.Errorf("output passed = %v with an alert: %v", res.Output["passed"], wantAlert)
			}
			if tc.statuses["verdict"] == "skipped" && env.Now().Sub(start) > time.Minute {
				t.Errorf("the alert opened %v after the start, want no wait for a verdict", env.Now().Sub(start))
			}
		})
	}
}
