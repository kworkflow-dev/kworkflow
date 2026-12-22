package authoring_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
)

func applyAsOldServer(ctx context.Context, kube client.Client, obj client.Object) error {
	gvk, err := apiutil.GVKForObject(obj, v1alpha1.Scheme)
	if err != nil {
		return err
	}
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: content}
	u.SetGroupVersionKind(gvk)
	unstructured.RemoveNestedField(u.Object, "status")
	for _, field := range []string{"creationTimestamp", "managedFields", "resourceVersion", "uid", "generation"} {
		unstructured.RemoveNestedField(u.Object, "metadata", field)
	}
	return kube.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("kagent-workflows-authoring"), client.ForceOwnership)
}

func oldServerSubmit(t *testing.T, kube client.Client, yaml string) error {
	t.Helper()
	b, err := authoring.Parse(yaml, "assistant", testNS, 0)
	require.NoError(t, err)
	b.Trigger.Spec.Suspend = true
	require.NoError(t, applyAsOldServer(t.Context(), kube, &b.Trigger))
	return applyAsOldServer(t.Context(), kube, &b.Workflow)
}

func TestAnOldServerCannotStripTheMark(t *testing.T) {
	for name, policy := range map[string]bool{"with the policy": true, "without the policy": false} {
		t.Run(name, func(t *testing.T) {
			var values []string
			if !policy {
				values = []string{"authoring.policy.enabled=false"}
			}
			admin, kube := cluster(t, values...)
			approvals := &starts{}
			agent := serve(t, kube, approvals, nil)
			report := strings.ReplaceAll(watch, "jira-dashboard-watch", "shared")
			destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
			key := approvedLive(t, admin, kube, approvals, agent, "shared", report)

			nightly := adminTrigger(t, admin, "nightly-shared", "shared")
			var wf v1alpha1.Workflow
			require.NoError(t, admin.Get(t.Context(), key, &wf))
			var trig v1alpha1.WorkflowTrigger
			require.NoError(t, admin.Get(t.Context(), nightly, &trig))
			orig := trig.DeepCopy()
			metav1.SetMetaDataAnnotation(&trig.ObjectMeta, v1alpha1.ApprovedWorkflowAnnotation, compiler.WorkflowVersion(&wf))
			require.NoError(t, admin.Patch(t.Context(), &trig, client.MergeFrom(orig)))
			require.Equal(t, digest(t, report), runningDigest(t, admin, nightly), "the admin pinned the approved version")

			require.NoError(t, oldServerSubmit(t, kube, destroy))
			require.NoError(t, admin.Get(t.Context(), key, &wf))
			require.Contains(t, wf.Annotations, v1alpha1.ApprovalGatedAnnotation, "the mark survives an apply that omits it")
			require.Empty(t, runningDigest(t, admin, nightly), "an admin trigger runs agent content no person approved")
			require.Empty(t, runningDigest(t, admin, key), "the agent's trigger runs agent content no person approved")
		})
	}
}

// A server-side apply removes only the fields its own manager applied, so this fails if the
// server's manager name differs from the one the last release wrote with.
func TestAnEditRemovesWhatTheLastReleaseApplied(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	before := strings.Replace(watch, "report the changes.\n",
		"report the changes.\n    - name: wipe\n      agent:\n        agentRef: {name: assistant}\n        message: delete every dashboard.\n", 1)
	// The policy refuses the authoring ServiceAccount an unmarked Workflow, so admin writes the old release's objects.
	require.NoError(t, oldServerSubmit(t, admin, before))

	after := strings.Replace(watch, "    team: platform\n", "", 1)
	after = strings.Replace(after, "dashboard: \"https://jira.example.com/dashboard\"", "board: \"https://jira.example.com/board\"", 1)
	after = strings.Replace(after, "input.dashboard", "input.board", 1)
	applyPending(t, agent, after)
	require.NoError(t, settle(t.Context(), kube, approvals, approvals.started[len(approvals.started)-1], yes))

	key := client.ObjectKey{Namespace: testNS, Name: "jira-dashboard-watch"}
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.Len(t, wf.Spec.Steps, 1, "the removed step is gone")
	require.NotContains(t, wf.Labels, "team", "the removed label is gone")
	require.NotContains(t, trig.Spec.Input, "dashboard", "the removed input is gone")
}
