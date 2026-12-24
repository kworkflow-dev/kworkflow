package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func renamed(name string, d ir.Definition) ir.Definition {
	d.Name = name
	return d
}

// callable is d as the Workflow name, which callers may call.
func callable(name string, d ir.Definition, callers ...string) ir.Definition {
	d.Name, d.Starters = name, &ir.Senders{Workflows: callers}
	return d
}

func callStep(name, target string, keepGoing bool, input map[string]string) ir.Step {
	return ir.Step{Name: name, Kind: ir.KindWorkflow, MaxAttempts: 1, Timeout: time.Hour,
		Workflow: &ir.WorkflowStep{Workflow: target, Input: input, ContinueOnFailure: keepGoing}}
}

// Each case but the first breaks one rule of a call that is otherwise allowed.
func TestWhoMayCall(t *testing.T) {
	excluding := ir.Policy{Users: []string{"bob"}, ExcludeInitiator: true}
	gate := approvalStep(false)
	gate.Approval.Policy = excluding
	asks := agentStep("work", "go")
	asks.Agent.Policy = &excluding
	open := definition(agentStep("work", "go"), approvalStep(false))
	silent := agentStep("work", "go")
	silent.Agent.Policy = nil

	alice := func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "alice", engine.SystemInbox }
	nobody := map[string]func(*engine.LoadInput){
		"no initiator":                  func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "", "" },
		"an unmapped initiator":         func(in *engine.LoadInput) { alice(in); in.InitiatorUnmapped = true },
		"an initiator the sender chose": func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "alice", "" },
		"an agent":                      func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "coder", engine.SystemAgent },
	}
	type testCase struct {
		name    string
		target  ir.Definition
		edit    func(*engine.LoadInput)
		refusal string
	}
	same := func(*engine.LoadInput) {}
	callers := func(names ...string) func(*engine.LoadInput) {
		return func(in *engine.LoadInput) { in.Call.Ancestors = names }
	}
	agentWritten := callable("child", open, "wave")
	agentWritten.AgentWritten = true
	people := renamed("child", open)
	people.Starters = &ir.Senders{Users: []string{"wave"}, Groups: []string{"wave"}, Agents: []string{"wave"}}
	cases := []testCase{
		{"listed", callable("child", open, "other", "wave"), same, ""},
		{"three runs above", callable("child", open, "wave"), callers("a", "b", "wave"), ""},
		{"four runs above", callable("child", open, "wave"), callers("a", "b", "c", "wave"), "more than the 3 allowed"},
		{"no caller", callable("child", open, "wave"), callers(), "names no caller"},
		{"itself", callable("child", open, "child"), callers("child"), "already running above"},
		{"a cycle", callable("child", open, "wave"), callers("child", "wave"), "already running above"},
		{"no allowedStarters", renamed("child", open), same, "doesn't list"},
		{"allowedStarters without workflows", people, same, "doesn't list"},
		{"another workflow listed", callable("child", open, "other"), same, "doesn't list"},
		{"only the caller's caller listed", callable("child", open, "refactor"), callers("refactor", "wave"), "doesn't list"},
		{"an agent wrote the caller", callable("child", open, "wave"), func(in *engine.LoadInput) { in.Call.CallerAgentWritten = true }, `an agent wrote workflow "wave"`},
		{"an agent wrote the target", agentWritten, same, `an agent wrote workflow "child"`},
	}
	excludes := map[string]ir.Definition{
		"an approval":                 definition(gate),
		"an agent step":               definition(asks),
		"an approval in a parallel":   definition(parallelStep(false, []ir.Step{silent}, []ir.Step{gate})),
		"an agent step in a parallel": definition(parallelStep(false, []ir.Step{asks})),
		"an approval in a forEach":    definition(forEachStep(1, false, gate)),
		"an agent step in a forEach":  definition(forEachStep(1, false, asks)),
		"a stage":                     graph("work", stage(silent, 1, to("ok")), stage(gate, 1, to(ir.End))),
	}
	for where, def := range excludes {
		target := callable("child", def, "wave")
		cases = append(cases, testCase{"alice, with excludeInitiator on " + where, target, alice, ""})
		for who, edit := range nobody {
			cases = append(cases, testCase{who + ", with excludeInitiator on " + where, target, edit, "excludeInitiator"})
		}
	}
	for who, edit := range nobody {
		cases = append(cases, testCase{who + ", without excludeInitiator", callable("child", open, "wave"), edit, ""})
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			suite := newSuite()
			suite.SetLogger(sdklog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
			env := suite.NewTestActivityEnvironment()
			a := &engine.Activities{LoadWorkflow: func(_ context.Context, ns, name string, budget time.Duration) (*ir.Definition, error) {
				if ns != "ns" || name != "child" || budget != time.Hour {
					t.Errorf("loaded %s/%s with budget %s", ns, name, budget)
				}
				return &tt.target, nil
			}}
			env.RegisterActivity(a)
			in := engine.LoadInput{Namespace: "ns", Workflow: "child", SessionIdleBudget: time.Hour, Parent: "run/ns/wave/1",
				Initiator: "alice", InitiatorSystem: engine.SystemInbox, Call: engine.Call{Ancestors: []string{"wave"}}}
			tt.edit(&in)
			got, err := env.ExecuteActivity(a.LoadDefinition, in)
			want := map[string]any{"msg": "called run loaded", "parent": "run/ns/wave/1", "initiator": in.Initiator, "system": in.InitiatorSystem}
			if tt.refusal == "" {
				if err != nil {
					t.Fatal(err)
				}
				var def ir.Definition
				if err := got.Get(&def); err != nil || def.Name != "child" || len(def.AllSteps()) == 0 {
					t.Errorf("definition = %+v, %v", def, err)
				}
			} else {
				want["msg"] = "call refused"
				app, ok := errors.AsType[*temporal.ApplicationError](err)
				if !ok || app.Type() != engine.ErrCallRefused || !app.NonRetryable() || !strings.Contains(app.Message(), tt.refusal) {
					t.Errorf("error = %v, want a final CallRefused that says %q", err, tt.refusal)
				}
			}
			var line map[string]any
			for raw := range bytes.SplitSeq(logs.Bytes(), []byte("\n")) {
				var l map[string]any
				if json.Unmarshal(raw, &l) == nil && l["msg"] == want["msg"] {
					line = l
				}
			}
			for k, v := range want {
				if line[k] != v {
					t.Errorf("logged %s = %v, want %v", k, line[k], v)
				}
			}
			if run, _ := line["run"].(string); run == "" {
				t.Error("the log line names no run")
			}
		})
	}
}

// A target that doesn't compile is still refused at once when it may not be called.
func TestABrokenTargetIsRefusedFirst(t *testing.T) {
	const secret = "undeclared reference to 'token'"
	gated := callable("child", ir.Definition{}, "wave")
	gated.AgentWritten = true
	for name, tt := range map[string]struct {
		target ir.Definition
		want   string
	}{
		"unlisted": {callable("child", ir.Definition{}, "other"), engine.ErrCallRefused},
		"gated":    {gated, engine.ErrCallRefused},
		"listed":   {callable("child", ir.Definition{}, "wave"), engine.ErrWorkflowUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			a := &engine.Activities{LoadWorkflow: func(context.Context, string, string, time.Duration) (*ir.Definition, error) {
				return &tt.target, errors.New(secret)
			}}
			_, err := activityEnv(a).ExecuteActivity(a.LoadDefinition, engine.LoadInput{Namespace: "ns", Workflow: "child", Call: engine.Call{Ancestors: []string{"wave"}}})
			app, ok := errors.AsType[*temporal.ApplicationError](err)
			if !ok || app.Type() != tt.want || app.NonRetryable() != (tt.want == engine.ErrCallRefused) {
				t.Errorf("error = %v, want %s", err, tt.want)
			}
			if strings.Contains(fmt.Sprintf("%+v %v", err, errors.Unwrap(app)), secret) {
				t.Errorf("%v shows the compile error", err)
			}
		})
	}
}

func TestAWorkflowThatCantBeLoadedIsRetried(t *testing.T) {
	for name, load := range map[string]func(context.Context, string, string, time.Duration) (*ir.Definition, error){
		"no Kubernetes client": nil,
		"not found or broken": func(context.Context, string, string, time.Duration) (*ir.Definition, error) {
			return nil, errors.New("not found")
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := &engine.Activities{LoadWorkflow: load}
			_, err := activityEnv(a).ExecuteActivity(a.LoadDefinition, engine.LoadInput{Namespace: "ns", Workflow: "child", Call: engine.Call{Ancestors: []string{"wave"}}})
			app, ok := errors.AsType[*temporal.ApplicationError](err)
			if !ok || app.Type() != engine.ErrWorkflowUnavailable || app.NonRetryable() {
				t.Errorf("error = %v, want a retryable WorkflowUnavailable", err)
			}
		})
	}
}
