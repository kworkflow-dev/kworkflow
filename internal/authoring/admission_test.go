package authoring_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
)

const offList = "humanPolicies may name only these users: alice; and these groups: oidc:platform"

// authored returns the labelled Workflow and suspended trigger the server would write for
// watch, under name, with policy as the Workflow's only humanPolicy.
func authored(t *testing.T, name string, policy *v1alpha1.HumanPolicy) (*v1alpha1.Workflow, *v1alpha1.WorkflowTrigger) {
	t.Helper()
	b, err := authoring.Parse(watch, "assistant", testNS, 0)
	require.NoError(t, err)
	wf, trig := b.Workflow.DeepCopy(), b.Trigger.DeepCopy()
	wf.Name, trig.Name, trig.Spec.WorkflowRef.Name = name, name, name
	wf.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
	trig.Spec.Suspend = true
	if policy != nil {
		wf.Spec.HumanPolicies = map[string]v1alpha1.HumanPolicy{"reviewers": *policy}
	}
	return wf, trig
}

// The chart's admission policy decides what an authored Workflow or trigger may name,
// whoever writes it: the authoring ServiceAccount, a person, or a GitOps tool.
func TestAdmissionOfAuthoredObjects(t *testing.T) {
	admin, kube := cluster(t)
	ctx := t.Context()

	t.Run("a labelled trigger runs only the Workflow of the same name, whoever writes it", func(t *testing.T) {
		persons, _ := authored(t, "a-persons-watch", &v1alpha1.HumanPolicy{Users: []string{"mallory"}})
		persons.Labels = nil
		require.NoError(t, admin.Create(ctx, persons), "a person's Workflow is not the policy's business")
		_, trig := authored(t, "runs-a-persons-watch", nil)
		trig.Spec.WorkflowRef.Name = persons.Name
		for who, c := range map[string]client.Client{"the authoring ServiceAccount": kube, "a person": admin} {
			require.ErrorContains(t, c.Create(ctx, trig.DeepCopy()), "an authored WorkflowTrigger may run only the Workflow of the same name", who)
		}
		_, trig = authored(t, "runs-its-namesake", nil)
		require.NoError(t, kube.Create(ctx, trig))
	})

	t.Run("only a listed agent answers in the thread of a labelled Workflow's runs", func(t *testing.T) {
		wf, _ := authored(t, "answered", nil)
		wf.Spec.Conversation = &v1alpha1.Conversation{Agent: &v1alpha1.LocalRef{Name: "root-agent"}}
		require.ErrorContains(t, admin.Create(ctx, wf, client.DryRunAll), "an authored Workflow may use only these agents")
		wf.Spec.Conversation.Agent.Name = "assistant"
		require.NoError(t, admin.Create(ctx, wf, client.DryRunAll))
	})

	t.Run("a labelled Workflow names only listed assignees, whoever writes it, label or not after the write", func(t *testing.T) {
		mallory := &v1alpha1.HumanPolicy{Users: []string{"mallory"}}
		wf, _ := authored(t, "names-mallory", mallory)
		require.ErrorContains(t, admin.Create(ctx, wf), offList)

		wf, _ = authored(t, "names-mallory", nil)
		require.NoError(t, admin.Create(ctx, wf))
		wf.Labels = nil
		wf.Spec.HumanPolicies = map[string]v1alpha1.HumanPolicy{"reviewers": *mallory}
		require.ErrorContains(t, admin.Update(ctx, wf), offList, "the label it had before the write still counts")
	})

	t.Run("assignees match the lists exactly", func(t *testing.T) {
		for _, p := range []v1alpha1.HumanPolicy{
			{Users: []string{" alice"}}, {Users: []string{"Alice"}}, {Users: []string{"аlice"}}, {Users: []string{"alice "}},
			{Users: []string{"alice", "mallory"}}, {Groups: []string{"OIDC:platform"}}, {Groups: []string{"platform"}},
			{Users: []string{"alice"}, Groups: []string{"everyone"}},
		} {
			wf, _ := authored(t, "exact", &p)
			require.ErrorContains(t, kube.Create(ctx, wf, client.DryRunAll), offList, p)
		}
		for _, p := range []v1alpha1.HumanPolicy{
			{Users: []string{"alice"}}, {Groups: []string{"oidc:platform"}}, {Users: []string{"alice"}, Groups: []string{"oidc:platform"}},
		} {
			wf, _ := authored(t, "exact", &p)
			require.NoError(t, kube.Create(ctx, wf, client.DryRunAll), p)
		}
	})

	t.Run("a labelled Workflow calls no other, whoever writes it", func(t *testing.T) {
		const refused = "an authored Workflow may not call another Workflow"
		call := v1alpha1.LeafStep{Name: "call", Workflow: &v1alpha1.WorkflowStep{WorkflowRef: v1alpha1.LocalRef{Name: "deploy"}}}
		ask := v1alpha1.LeafStep{Name: "ask", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "assistant"}, Message: "hi"}}
		bodies := map[string]v1alpha1.Step{
			"on its own":    {LeafStep: call},
			"in a parallel": {LeafStep: v1alpha1.LeafStep{Name: "both"}, Parallel: &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{{Steps: []v1alpha1.LeafStep{ask}}, {Steps: []v1alpha1.LeafStep{call}}}}},
			"in a forEach":  {LeafStep: v1alpha1.LeafStep{Name: "each"}, ForEach: &v1alpha1.ForEachStep{Items: "${{ [1] }}", Steps: []v1alpha1.LeafStep{ask, call}}},
		}
		for where, step := range bodies {
			for kind, spec := range map[string]v1alpha1.WorkflowSpec{
				"a step": {Steps: []v1alpha1.Step{{LeafStep: ask}, step}},
				"a stage": {Start: "s", Stages: map[string]v1alpha1.Stage{
					"s": {LeafBody: step.LeafBody, Parallel: step.Parallel, ForEach: step.ForEach, Next: []v1alpha1.Transition{{To: "end"}}}}},
			} {
				wf, _ := authored(t, "calls", nil)
				wf.Spec = spec
				for who, c := range map[string]client.Client{"the authoring ServiceAccount": kube, "a person": admin} {
					require.ErrorContains(t, c.Create(ctx, wf.DeepCopy(), client.DryRunAll), refused, "%s, %s, by %s", kind, where, who)
				}
				wf.Labels = nil
				require.NoError(t, admin.Create(ctx, wf, client.DryRunAll), "%s, %s, by a person without the label", kind, where)
			}
		}
		wf, _ := authored(t, "calls-later", nil)
		require.NoError(t, admin.Create(ctx, wf))
		wf.Labels, wf.Spec.Steps = nil, []v1alpha1.Step{bodies["on its own"]}
		require.ErrorContains(t, admin.Update(ctx, wf), refused, "the label it had before the write still counts")
	})

	t.Run("the authoring ServiceAccount can't remove the label from what it authored", func(t *testing.T) {
		wf, _ := authored(t, "keeps-its-label", nil)
		require.NoError(t, kube.Create(ctx, wf))
		for _, patch := range []string{`{"metadata":{"labels":{"kworkflow.dev/authored-by":null}}}`, `{"metadata":{"labels":null}}`} {
			require.ErrorContains(t, kube.Patch(ctx, wf.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(patch))),
				"write only objects labelled with the agent that authored them", patch)
		}
	})

	t.Run("the authoring ServiceAccount can't hand what an agent authored to another agent", func(t *testing.T) {
		wf, trig := authored(t, "keeps-its-author", nil)
		require.NoError(t, kube.Create(ctx, wf))
		require.NoError(t, kube.Create(ctx, trig))
		tool := remoteMCPServer(t, "keeps-its-author", "  labels:\n    kworkflow.dev/authored-by: assistant\nspec:\n  description: x\n  url: https://mcp.example.com/mcp\n")
		require.NoError(t, kube.Create(ctx, tool))
		for _, obj := range []client.Object{wf, trig, tool} {
			patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"kworkflow.dev/authored-by":"another-agent"}}}`))
			require.ErrorContains(t, kube.Patch(ctx, obj, patch), "may not change which agent authored an object")
		}
	})
}

func TestTheAuthoringServiceAccountCannotGetPastApproval(t *testing.T) {
	_, kube := cluster(t)
	ctx := t.Context()
	wf, trig := authored(t, "stays-gated", nil)
	require.NoError(t, kube.Create(ctx, wf))
	require.NoError(t, kube.Create(ctx, trig))

	live := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+v1alpha1.ApprovedWorkflowAnnotation+`":"`+compiler.WorkflowVersion(wf)+`"}},"spec":{"suspend":false}}`))
	assert.ErrorContains(t, kube.Patch(ctx, trig.DeepCopy(), live), "suspend true", "setting a suspended trigger live")
	unmark := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+v1alpha1.ApprovalGatedAnnotation+`":null}}}`))
	assert.ErrorContains(t, kube.Patch(ctx, wf.DeepCopy(), unmark), v1alpha1.ApprovalGatedAnnotation, "removing the mark")
}

func TestAdmissionWithNoAssignees(t *testing.T) {
	_, kube := cluster(t, "authoring.policy.assignees=null")
	wf, _ := authored(t, "names-alice", &v1alpha1.HumanPolicy{Users: []string{"alice"}})
	require.ErrorContains(t, kube.Create(t.Context(), wf, client.DryRunAll), "the operator allows no users or groups in an authored Workflow's humanPolicies")
	wf, _ = authored(t, "names-nobody", nil)
	require.NoError(t, kube.Create(t.Context(), wf, client.DryRunAll))

	wf, _ = authored(t, "alice-sends", nil)
	wf.Spec.Conversation = &v1alpha1.Conversation{AllowedSenders: &v1alpha1.Senders{Users: []string{"alice"}}}
	require.ErrorContains(t, kube.Create(t.Context(), wf, client.DryRunAll), "the operator allows no users or groups in an authored Workflow's conversation.allowedSenders")
	wf, _ = authored(t, "alice-starts", nil)
	wf.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
	require.ErrorContains(t, kube.Create(t.Context(), wf, client.DryRunAll), "the operator allows no users or groups in an authored Workflow's allowedStarters")
	wf, _ = authored(t, "starter-sends-agent-starts", nil)
	wf.Spec.Conversation = &v1alpha1.Conversation{AllowedSenders: &v1alpha1.Senders{Starter: true}}
	wf.Spec.AllowedStarters = &v1alpha1.Starters{Agents: []string{"assistant"}}
	require.NoError(t, kube.Create(t.Context(), wf, client.DryRunAll))
}

// The worker settles approvals under the authoring server's rules, and its Role lets it
// only read Workflows and patch triggers and tools.
func TestTheWorkerChangesOnlyWhatAnAgentAuthored(t *testing.T) {
	admin, _, worker := clusterWithWorker(t)
	ctx := t.Context()
	wf, trig := authored(t, "a-persons-watch", nil)
	wf.Labels, trig.Labels = nil, nil
	require.NoError(t, admin.Create(ctx, wf))
	require.NoError(t, admin.Create(ctx, trig))

	live := trig.DeepCopy()
	live.Spec.Suspend = false
	// Both policies refuse this patch, in no set order.
	err := worker.Patch(ctx, live, client.MergeFrom(trig))
	require.Error(t, err)
	require.Regexp(t, "write only objects labelled|may not change or delete an object that no agent authored", err.Error())
	status := trig.DeepCopy()
	status.Status.Conditions = []metav1.Condition{{Type: authoring.ApprovedCondition, Status: metav1.ConditionTrue, Reason: "Approved", LastTransitionTime: metav1.Now()}}
	require.ErrorContains(t, worker.Status().Patch(ctx, status, client.MergeFrom(trig)), "may not change or delete an object that no agent authored")
	require.ErrorContains(t, worker.Create(ctx, remoteMCPServer(t, "unlabelled", "spec:\n  description: x\n  url: https://mcp.example.com/mcp\n"), client.DryRunAll),
		"write only objects labelled with the agent that authored them")

	mine, mineTrig := authored(t, "an-agents-watch", nil)
	require.NoError(t, admin.Create(ctx, mine))
	require.NoError(t, admin.Create(ctx, mineTrig))
	require.True(t, apierrors.IsForbidden(worker.Delete(ctx, mineTrig)), "the worker deletes nothing")
	edited := mine.DeepCopy()
	edited.Annotations = map[string]string{"changed": "true"}
	require.True(t, apierrors.IsForbidden(worker.Patch(ctx, edited, client.MergeFrom(mine))), "the worker only reads Workflows")
}
