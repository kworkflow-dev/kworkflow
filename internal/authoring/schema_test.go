package authoring_test

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestAdmitIsLinear checks Admit on objects with an error in each of 50,000 list items. The
// schema validator's cost grows with the square of the errors it holds at once, so the
// whole object took minutes.
func TestAdmitIsLinear(t *testing.T) {
	const n = 50000
	nulls := make([]any, n)
	sources := make([]any, n)
	for i := range sources {
		sources[i] = map[string]any{"eventSourceRef": map[string]any{"name": "Bad_Name"}}
	}
	for _, tc := range []struct {
		kind string
		spec map[string]any
	}{
		{"EventSource", map[string]any{"direct": map[string]any{"secretRef": map[string]any{"name": "tok", "keys": nulls}}}},
		{"WorkflowTrigger", map[string]any{"workflowRef": map[string]any{"name": "hello"}, "sources": sources}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			u := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "kworkflow.dev/v1alpha1", "kind": tc.kind,
				"metadata": map[string]any{"name": "x", "namespace": "default"},
				"spec":     tc.spec,
			}}
			start := time.Now()
			if err := authoring.Admit(u); err == nil {
				t.Fatalf("Admit accepted %d invalid items", n)
			}
			if took, limit := time.Since(start), testutil.Scale(5*time.Second); took > limit {
				t.Errorf("Admit took %v, want at most %v", took, limit)
			}
		})
	}
}
