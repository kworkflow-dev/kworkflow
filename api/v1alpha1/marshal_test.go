package v1alpha1_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
)

// An unset duration must not appear when an object is written back out, as GitOps
// authoring does: "timeout: 0s" reads as no time at all, though it means the default.
func TestUnsetDurationsAreOmitted(t *testing.T) {
	wf := v1alpha1.Workflow{Spec: v1alpha1.WorkflowSpec{
		HumanPolicies: map[string]v1alpha1.HumanPolicy{"me": {Users: []string{"jay"}}},
		Steps:         []v1alpha1.Step{{Name: "ask", Approval: &v1alpha1.ApprovalStep{Policy: "me", Title: "ok?"}}},
	}}
	src := v1alpha1.EventSource{Spec: v1alpha1.EventSourceSpec{Correlation: &v1alpha1.Correlation{}}}
	for _, obj := range []any{wf, src} {
		out, err := yaml.Marshal(obj)
		require.NoError(t, err)
		for _, key := range []string{"timeout:", "deadline:", "retention:"} {
			require.NotContains(t, string(out), key)
		}
	}
}
