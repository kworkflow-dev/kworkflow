package authoring_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func serve(t *testing.T, kube client.Client, approvals authoring.Approvals, auto *authoring.AutoApprove) *mcp.ClientSession {
	t.Helper()
	srv := authoring.NewDirect(kube, approvals, testNS, ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}, auto, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	return connect(t, web.URL, "assistant-token")
}

type triggerWriteFails struct {
	client.Client
	on atomic.Bool
}

func (c *triggerWriteFails) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	o := &client.ApplyOptions{}
	o.ApplyOptions(opts)
	if kind, ok := obj.(interface{ GetKind() string }); ok && kind.GetKind() == "WorkflowTrigger" && len(o.DryRun) == 0 && c.on.Load() {
		return errors.New("the API server went away")
	}
	return c.Client.Apply(ctx, obj, opts...)
}

func liveBeforePins(t *testing.T, admin client.Client, agent *mcp.ClientSession, name, yaml string) client.ObjectKey {
	t.Helper()
	applyPending(t, agent, yaml)
	key := client.ObjectKey{Namespace: testNS, Name: name}
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	orig := trig.DeepCopy()
	trig.Spec.Suspend = false
	trig.Annotations = nil
	require.NoError(t, admin.Patch(t.Context(), &trig, client.MergeFrom(orig)))
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	origWf := wf.DeepCopy()
	wf.Annotations = nil
	require.NoError(t, admin.Patch(t.Context(), &wf, client.MergeFrom(origWf)))
	require.Equal(t, digest(t, yaml), runningDigest(t, admin, key), "alice approved it before the upgrade")
	return key
}

func TestALegacyLiveTriggerRunsNothingNewBetweenTheWrites(t *testing.T) {
	admin, gate, _, agent := gatedDirect(t)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "window")
	destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
	key := liveBeforePins(t, admin, agent, "window", report)

	between := "unset"
	gate.afterNextWrite(func() { between = runningDigest(t, admin, key) })
	applyPending(t, agent, destroy)
	require.Empty(t, between, "a live trigger ran a Workflow nobody approved")
	require.Equal(t, authoring.StatePending, list(t, agent).Items[0].State)
}

func TestALegacyLiveTriggerRunsNothingNewWhenTheTriggerWriteFails(t *testing.T) {
	admin, kube := cluster(t)
	failing := &triggerWriteFails{Client: kube}
	agent := serve(t, failing, &starts{}, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "legacy")
	destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
	key := liveBeforePins(t, admin, agent, "legacy", report)

	failing.on.Store(true)
	_, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": destroy})
	require.Contains(t, msg, "the API server went away")
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	require.Contains(t, wf.Spec.Steps[0].Agent.Message, "delete every dashboard", "the Workflow write landed")
	require.Empty(t, runningDigest(t, admin, key), "a live trigger ran a Workflow nobody approved")

	failing.on.Store(false)
	applyPending(t, agent, destroy)
	require.Empty(t, runningDigest(t, admin, key))
}

func TestAnAutoLandedTriggerRunsNothingUnapprovedInDirectMode(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "was-auto")
	destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
	key := client.ObjectKey{Namespace: testNS, Name: "was-auto"}
	approvals := &starts{}
	autoAgent := serve(t, kube, approvals, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute})
	r, msg := call(t, autoAgent, "applyWorkflow", map[string]any{"yaml": report})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
	require.Equal(t, digest(t, report), runningDigest(t, admin, key))

	failing := &triggerWriteFails{Client: kube}
	directAgent := serve(t, failing, approvals, nil)
	failing.on.Store(true)
	_, msg = call(t, directAgent, "applyWorkflow", map[string]any{"yaml": destroy})
	require.Contains(t, msg, "the API server went away")
	require.Empty(t, runningDigest(t, admin, key), "a live trigger ran a Workflow nobody approved")

	failing.on.Store(false)
	applyPending(t, directAgent, destroy)
	require.Empty(t, runningDigest(t, admin, key))
	require.NoError(t, settle(t.Context(), kube, approvals, approvals.started[0], yes))
	require.Equal(t, digest(t, destroy), runningDigest(t, admin, key))
}

func TestAutoModeClosesTheApprovalOfAWatchItLandsLive(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "to-auto")
	key := client.ObjectKey{Namespace: testNS, Name: "to-auto"}
	approvals := &starts{}
	directAgent := serve(t, kube, approvals, nil)
	applyPending(t, directAgent, report)

	autoAgent := serve(t, kube, approvals, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute})
	r, msg := call(t, autoAgent, "applyWorkflow", map[string]any{"yaml": report})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
	require.Equal(t, digest(t, report), runningDigest(t, admin, key))
	require.False(t, approvals.open["approve/"+testNS+"/to-auto"], "the open approval was closed")

	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.NotContains(t, trig.Annotations, authoring.ApprovalAnnotation)
	require.NotEmpty(t, trig.Annotations[v1alpha1.ApprovedWorkflowAnnotation])
}

type slowGet struct {
	client.Client
	started, release chan struct{}
	once             sync.Once
}

func (c *slowGet) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.once.Do(func() { close(c.started); <-c.release })
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestTheDecisionOnTheApprovalTheInboxOffersLastStands(t *testing.T) {
	admin, gate, approvals, agent := gatedDirect(t)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "stale")
	key := client.ObjectKey{Namespace: testNS, Name: "stale"}
	applyPending(t, agent, report)
	a1 := approvals.started[len(approvals.started)-1]

	slow := &slowGet{Client: gate.Client, started: make(chan struct{}), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- settle(context.Background(), slow, approvals, a1, yes)
	}()
	<-slow.started

	applyPending(t, agent, report)
	a2 := approvals.started[len(approvals.started)-1]
	require.NotEqual(t, a1.ID, a2.ID, "each approval has its own identity")
	require.Equal(t, a1.TriggerSpecHash, a2.TriggerSpecHash)
	require.NoError(t, settle(t.Context(), gate.Client, approvals, a2, engine.Decision{Responder: "alice", Reason: "no"}))
	close(slow.release)
	require.NoError(t, <-done)

	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.True(t, trig.Spec.Suspend, "alice rejected the approval the inbox offered")
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateRejected, item.State)
	require.Equal(t, "rejected by alice: no", item.Detail)
}

func TestADecisionOnAnApprovalFromBeforeTheUpgradeTellsTheAgentToApplyAgain(t *testing.T) {
	admin, gate, approvals, agent := gatedDirect(t)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "old-approval")
	key := client.ObjectKey{Namespace: testNS, Name: "old-approval"}
	applyPending(t, agent, report)
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	orig := trig.DeepCopy()
	trig.Annotations = nil
	require.NoError(t, admin.Patch(t.Context(), &trig, client.MergeFrom(orig)))
	approvals.runs["approve/"+testNS+"/old-approval"] = ""
	old := fmt.Sprintf(`{"Namespace":%q,"Name":%q,"TriggerGeneration":%d,"WorkflowGeneration":1,"Agent":"assistant","Policy":{"Users":["alice"]}}`,
		testNS, "old-approval", trig.Generation)
	var req authoring.ApprovalRequest
	require.NoError(t, json.Unmarshal([]byte(old), &req))

	require.NoError(t, settle(t.Context(), gate.Client, approvals, req, yes))
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.True(t, trig.Spec.Suspend)
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateSuperseded, item.State)
	require.Contains(t, item.Detail, "apply it again to ask for approval")

	applyPending(t, agent, report)
	require.Equal(t, authoring.StatePending, list(t, agent).Items[0].State)
}

func TestATriggerTheServerNeverWroteRunsWithoutAPin(t *testing.T) {
	admin, _ := cluster(t)
	b, err := authoring.Parse(strings.ReplaceAll(watch, "jira-dashboard-watch", "merged"), "gitops-author", testNS, 0)
	require.NoError(t, err)
	b.Trigger.Spec.Suspend = false
	require.NoError(t, admin.Create(t.Context(), &b.Workflow))
	require.NoError(t, admin.Create(t.Context(), &b.Trigger))
	key := client.ObjectKey{Namespace: testNS, Name: "merged"}
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.Equal(t, "gitops-author", trig.Labels[authoring.AuthoredBy])
	require.NotContains(t, trig.Annotations, v1alpha1.ApprovedWorkflowAnnotation)
	require.Equal(t, b.Digest, runningDigest(t, admin, key))
	require.Nil(t, meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition))
}

func TestTheApprovalLeftOpenByCrossedAppliesTakesEffect(t *testing.T) {
	for _, tc := range []struct {
		name     string
		decision engine.Decision
	}{
		{"approved", yes},
		{"rejected", engine.Decision{Responder: "alice", Reason: "no"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin, gate, approvals, agent := gatedDirect(t)
			report := strings.ReplaceAll(watch, "jira-dashboard-watch", "crossed")
			key := client.ObjectKey{Namespace: testNS, Name: "crossed"}
			applyPending(t, agent, report)

			gate.afterNextWrite(func() {
				gate.afterNextWrite(func() {
					r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": report})
					assert.Empty(t, msg)
					assert.Equal(t, authoring.StatePending, r.State)
				})
			})
			applyPending(t, agent, report)
			var trig v1alpha1.WorkflowTrigger
			require.NoError(t, admin.Get(t.Context(), key, &trig))
			replaced, open := approvals.started[len(approvals.started)-2], approvals.started[len(approvals.started)-1]
			require.Equal(t, replaced.ID, trig.Annotations[authoring.ApprovalAnnotation], "the trigger names the approval that opened first")
			require.Equal(t, open.ID, approvals.runs["approve/"+testNS+"/crossed"], "and the other is the one left open")

			other := engine.Decision{Approved: !tc.decision.Approved, Responder: "alice"}
			require.NoError(t, settle(t.Context(), gate.Client, approvals, replaced, other))
			require.Equal(t, authoring.StatePending, list(t, agent).Items[0].State, "a decision on the replaced approval changes nothing")

			require.NoError(t, settle(t.Context(), gate.Client, approvals, open, tc.decision))
			if !tc.decision.Approved {
				require.Equal(t, authoring.StateRejected, list(t, agent).Items[0].State)
				return
			}
			require.Equal(t, digest(t, report), runningDigest(t, admin, key), "alice approved the approval the inbox offered")
		})
	}
}

func TestListMineReportsALiveTriggerThatRunsNothingAsSuperseded(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	g := &gate{Client: kube}
	agent := serve(t, g, &starts{}, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute})
	rollout := serve(t, g, &starts{}, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute})
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "crossed")
	other := strings.Replace(report, "report the changes.", "report the changes to #platform.", 1)
	key := client.ObjectKey{Namespace: testNS, Name: "crossed"}

	g.afterNextWrite(func() {
		r, msg := call(t, rollout, "applyWorkflow", map[string]any{"yaml": other})
		assert.Empty(t, msg)
		assert.Equal(t, authoring.StateLive, r.State)
	})
	r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": report})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
	require.Empty(t, runningDigest(t, admin, key), "the pin names a version no longer in place")
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateSuperseded, item.State, item.Detail)
	require.Contains(t, item.Detail, "apply it again")
}

func TestListMineSaysThatATriggerOnAPersonsWorkflowRunsNothing(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	key := approvedLive(t, admin, kube, approvals, agent, "relabelled", strings.ReplaceAll(watch, "jira-dashboard-watch", "relabelled"))
	require.Equal(t, authoring.StateLive, list(t, agent).Items[0].State)

	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	orig := wf.DeepCopy()
	delete(wf.Labels, authoring.AuthoredBy)
	require.NoError(t, admin.Patch(t.Context(), &wf, client.MergeFrom(orig)))
	got := list(t, agent).Items[0]
	require.Equal(t, authoring.StateSuperseded, got.State)
	require.Contains(t, got.Detail, "live, but it runs nothing: the trigger was authored by agent")
}

func TestAnIdenticalApplyToALegacyWatchMarksIt(t *testing.T) {
	admin, kube := cluster(t)
	agent := serve(t, kube, &starts{}, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "legacy-same")
	key := liveBeforePins(t, admin, agent, "legacy-same", report)

	applyPending(t, agent, report)
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), key, &wf))
	require.Contains(t, wf.Annotations, v1alpha1.ApprovalGatedAnnotation)
}
