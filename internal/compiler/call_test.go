package compiler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// The engine runs a workflow step, and no Workflow that a person or an agent writes can hold
// one yet, or list a caller. The change that adds the CRD fields replaces this test.
func TestNoWorkflowCanCallAnother(t *testing.T) {
	const call = `{name: call, workflow: {workflowRef: {name: child}, input: {n: "1"}}}`
	const ask = `{name: ask, agent: {agentRef: {name: a}, message: m}}`
	for name, spec := range map[string]string{
		"a step":               `{steps: [` + call + `]}`,
		"a step in a forEach":  `{steps: [{name: each, forEach: {items: "${{ [1] }}", steps: [` + call + `]}}]}`,
		"a step in a parallel": `{steps: [{name: both, parallel: {branches: [{steps: [` + call + `]}]}}]}`,
		"a stage":              `{start: call, stages: {call: {workflow: {workflowRef: {name: child}}, next: [{to: end}]}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var wf v1alpha1.Workflow
			require.ErrorContains(t, yaml.UnmarshalStrict([]byte("spec: "+spec), &wf), `unknown field`)
			// The API server drops a field that the CRD lacks.
			require.NoError(t, yaml.Unmarshal([]byte("spec: "+spec), &wf))
			_, err := Compile(&wf, 0)
			require.ErrorContains(t, err, "set exactly one of")
		})
	}
	t.Run("a list of callers", func(t *testing.T) {
		var wf v1alpha1.Workflow
		spec := `spec: {allowedStarters: {users: [alice], workflows: [parent]}, steps: [` + ask + `]}`
		require.ErrorContains(t, yaml.UnmarshalStrict([]byte(spec), &wf), `unknown field "workflows"`)
		require.NoError(t, yaml.Unmarshal([]byte(spec), &wf))
		def, err := Compile(&wf, 0)
		require.NoError(t, err)
		require.Equal(t, &ir.Senders{Users: []string{"alice"}}, def.Starters)
	})
}

func TestADefinitionSaysThatAnAgentWroteIt(t *testing.T) {
	person, err := Compile(valid(), 0)
	require.NoError(t, err)
	require.False(t, person.AgentWritten)
	for name, mark := range map[string]func(*v1alpha1.Workflow){
		"authored-by":    func(wf *v1alpha1.Workflow) { wf.Labels = map[string]string{v1alpha1.AuthoredByLabel: ""} },
		"approval-gated": func(wf *v1alpha1.Workflow) { wf.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: ""} },
	} {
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
	broken.Spec.AllowedStarters = &v1alpha1.Starters{Agents: []string{"factory"}}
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
	require.Equal(t, &ir.Definition{Namespace: "team-a", Name: "broken", AgentWritten: true, Starters: &ir.Senders{Agents: []string{"factory"}}}, def)
}
