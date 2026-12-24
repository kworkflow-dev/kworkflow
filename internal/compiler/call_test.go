package compiler

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func workflowOf(t *testing.T, spec string) *v1alpha1.Workflow {
	t.Helper()
	wf := &v1alpha1.Workflow{Namespace: "team-a", Name: "wave"}
	require.NoError(t, yaml.UnmarshalStrict([]byte("spec: "+spec), wf))
	return wf
}

func TestACallCompilesWhereverAnAgentStepDoes(t *testing.T) {
	const call = `workflow: {workflowRef: {name: change}, input: {pr: "${{ input.pr }}"}, onFailure: continue}`
	want := ir.Step{Name: "call", Kind: ir.KindWorkflow, Timeout: defaultStepTimeout, MaxAttempts: 1,
		Workflow: &ir.WorkflowStep{Workflow: "change", Input: map[string]string{"pr": "${{ input.pr }}"}, ContinueOnFailure: true}}
	for name, spec := range map[string]string{
		"a step":        `{steps: [{name: call, ` + call + `}]}`,
		"in a forEach":  `{steps: [{name: each, forEach: {items: "${{ [1] }}", steps: [{name: call, ` + call + `}]}}]}`,
		"in a parallel": `{steps: [{name: both, parallel: {branches: [{steps: [{name: call, ` + call + `}]}]}}]}`,
		"a stage":       `{start: call, stages: {call: {` + call + `, next: [{to: end}]}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			def, err := Compile(workflowOf(t, spec), 0)
			require.NoError(t, err)
			require.Equal(t, []ir.Step{want}, slices.Collect(ir.Leaves(def.AllSteps())))
		})
	}
	t.Run("a failure is not a result by default", func(t *testing.T) {
		def, err := Compile(workflowOf(t, `{steps: [{name: call, workflow: {workflowRef: {name: change}}}]}`), 0)
		require.NoError(t, err)
		require.False(t, def.Steps[0].Workflow.ContinueOnFailure)
	})
}

func TestTheCompilerRefusesACall(t *testing.T) {
	steps := func(step string) string { return `{steps: [{name: call, ` + step + `}]}` }
	for name, tt := range map[string]struct{ spec, want string }{
		"with retry":        {steps(`retry: {maxAttempts: 2}, workflow: {workflowRef: {name: change}}`), `step "call": retry is not allowed on a workflow step`},
		"to itself":         {steps(`workflow: {workflowRef: {name: wave}}`), `step "call": workflowRef.name is this Workflow, and a Workflow can't run below itself; loop a stage instead`},
		"with a later step": {steps(`workflow: {workflowRef: {name: change}, input: {ok: "1", pr: "${{ steps.later.output.text }}"}}`), `step "call": input.pr: "steps.later.output.text"`},
		"with an event no caller has": {`{allowedStarters: {workflows: [refactor]}, steps: [{name: call, workflow: {workflowRef: {name: change}, input: {pr: "${{ event.data.pr }}"}}}]}`,
			`a run started through the inbox or by another Workflow has no event`},
		"with an onFailure nobody knows": {steps(`workflow: {workflowRef: {name: change}, onFailure: ignore}`), `unknown onFailure "ignore"`},
		"beside a parallel":              {steps(`workflow: {workflowRef: {name: change}}, parallel: {branches: []}`), "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Compile(workflowOf(t, tt.spec), 0)
			require.ErrorContains(t, err, tt.want)
		})
	}
	for name, mark := range agentMarks {
		t.Run("from a Workflow an agent wrote, marked "+name, func(t *testing.T) {
			wf := workflowOf(t, `{steps: [{name: each, forEach: {items: "${{ [1] }}", steps: [{name: call, workflow: {workflowRef: {name: change}}}]}}]}`)
			mark(wf)
			_, err := Compile(wf, 0)
			require.ErrorContains(t, err, `step "call": an agent wrote this Workflow, so it can't call another`)
		})
	}
}

// Only the names in workflows are callers. A policy, a user, a group or an agent isn't one.
func TestStartersKeepTheirCallersApart(t *testing.T) {
	const ask = `, humanPolicies: {leads: {users: [bob], groups: [leads]}}, steps: [{name: ask, agent: {agentRef: {name: a}, message: m}}]}`
	for spec, want := range map[string]*ir.Senders{
		`{allowedStarters: {workflows: [wave, refactor]}`:                       {Workflows: []string{"wave", "refactor"}},
		`{allowedStarters: {policies: [leads], agents: [a], workflows: [wave]}`: {Users: []string{"bob"}, Groups: []string{"leads"}, Agents: []string{"a"}, Workflows: []string{"wave"}},
		`{allowedStarters: {policies: [leads], users: [alice]}`:                 {Users: []string{"alice", "bob"}, Groups: []string{"leads"}},
	} {
		def, err := Compile(workflowOf(t, spec+ask), 0)
		require.NoError(t, err)
		require.Equal(t, want, def.Starters)
	}
	_, err := Compile(workflowOf(t, `{allowedStarters: {workflows: []}`+ask), 0)
	require.ErrorContains(t, err, "allowedStarters: name at least one")
}

var agentMarks = map[string]func(*v1alpha1.Workflow){
	"authored-by":    func(wf *v1alpha1.Workflow) { wf.Labels = map[string]string{v1alpha1.AuthoredByLabel: ""} },
	"approval-gated": func(wf *v1alpha1.Workflow) { wf.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: ""} },
}

func TestADefinitionSaysThatAnAgentWroteIt(t *testing.T) {
	person, err := Compile(valid(), 0)
	require.NoError(t, err)
	require.False(t, person.AgentWritten)
	for name, mark := range agentMarks {
		t.Run(name, func(t *testing.T) {
			wf := valid()
			mark(wf)
			def, err := Compile(wf, 0)
			require.NoError(t, err)
			require.True(t, def.AgentWritten)
			require.Equal(t, person.Digest, def.Digest)
		})
	}
}

func TestLoad(t *testing.T) {
	broken := valid()
	broken.Name, broken.Spec.Output = "broken", map[string]string{"x": "${{ nope.a }}"}
	broken.Labels = map[string]string{v1alpha1.AuthoredByLabel: "factory"}
	broken.Spec.AllowedStarters = &v1alpha1.Starters{Agents: []string{"factory"}, Workflows: []string{"wave"}}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(valid(), broken).Build()
	def, err := Load(t.Context(), kube, "team-a", "review", time.Hour)
	require.NoError(t, err)
	require.Equal(t, [2]string{"team-a", "review"}, [2]string{def.Namespace, def.Name})
	require.Equal(t, time.Hour, def.SessionIdleBudget)
	_, err = Load(t.Context(), kube, "team-b", "review", 0)
	require.True(t, apierrors.IsNotFound(err), err)
	def, err = Load(t.Context(), kube, "team-a", "broken", 0)
	require.ErrorContains(t, err, `output "x"`)
	// Enough to refuse a call before the compile error matters.
	require.Equal(t, &ir.Definition{Namespace: "team-a", Name: "broken", AgentWritten: true, Starters: &ir.Senders{Agents: []string{"factory"}, Workflows: []string{"wave"}}}, def)
}
