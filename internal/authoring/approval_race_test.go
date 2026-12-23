package authoring_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/controller"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

func TestAnApprovalNeverSetsLiveAWatchCreatedAgain(t *testing.T) {
	admin, gate, approvals, agent := gatedDirect(t)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "recreated")
	destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
	key := client.ObjectKey{Namespace: testNS, Name: "recreated"}

	applyPending(t, agent, report)
	first := approvals.started[len(approvals.started)-1]
	_, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "recreated"})
	require.Empty(t, msg)
	applyPending(t, agent, destroy)

	gate.afterNextWrite(func() {
		assert.NoError(t, settle(t.Context(), gate.Client, approvals, first, yes))
		assert.Empty(t, runningDigest(t, admin, key), "a live trigger runs a Workflow nobody approved")
	})
	applyPending(t, agent, report)
	require.Empty(t, runningDigest(t, admin, key), "a live trigger runs a Workflow nobody approved")
}

func TestTheApprovalForTheWatchInPlaceTakesEffectAfterConcurrentApplies(t *testing.T) {
	for _, tc := range []struct {
		name     string
		decision engine.Decision
	}{
		{"approved", yes},
		{"rejected", engine.Decision{Responder: "alice", Reason: "no"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin, gate, approvals, agent := gatedDirect(t)
			rollout := serve(t, gate, approvals, nil)
			report := strings.ReplaceAll(watch, "jira-dashboard-watch", "raced")
			destroy := strings.Replace(report, "report the changes.", "delete every dashboard.", 1)
			key := client.ObjectKey{Namespace: testNS, Name: "raced"}
			applyPending(t, agent, report)
			first := approvals.started[len(approvals.started)-1]

			reportPaused, resumeReport, reportDone := make(chan struct{}), make(chan struct{}), make(chan string, 1)
			gate.afterNextWrite(func() {
				gate.afterNextWrite(func() {
					close(reportPaused)
					<-resumeReport
				})
				go func() {
					_, msg := call(t, rollout, "applyWorkflow", map[string]any{"yaml": report})
					reportDone <- msg
				}()
				<-reportPaused
				assert.NoError(t, settle(t.Context(), gate.Client, approvals, first, yes))
			})
			applyPending(t, agent, destroy)
			close(resumeReport)
			require.Empty(t, <-reportDone)

			open := approvals.started[len(approvals.started)-1]
			require.NoError(t, settle(t.Context(), gate.Client, approvals, open, tc.decision))
			var trig v1alpha1.WorkflowTrigger
			require.NoError(t, admin.Get(t.Context(), key, &trig))
			if !tc.decision.Approved {
				require.True(t, trig.Spec.Suspend, "alice rejected the watch in place")
				require.Equal(t, authoring.StateRejected, list(t, agent).Items[0].State)
				return
			}
			require.Equal(t, digest(t, report), runningDigest(t, admin, key), "alice approved the watch in place, so the trigger runs it")
		})
	}
}

var yes = engine.Decision{Approved: true, Responder: "alice"}

// settle carries out d as the worker does, decided now when d has no DecidedAt.
func settle(ctx context.Context, kube client.Client, approvals *starts, req authoring.ApprovalRequest, d engine.Decision) error {
	if d.DecidedAt.IsZero() {
		d.DecidedAt = time.Now()
	}
	if worker, ok := workers.Load(kube); ok {
		kube = worker.(client.Client)
	}
	err := (&authoring.Activities{Kube: kube, Temporal: approvals, Namespace: testNS}).Settle(ctx, req, d, req.ID)
	if id := "approve/" + req.Namespace + "/" + req.Name; err == nil && approvals.runs[id] == req.ID {
		delete(approvals.open, id)
	}
	return err
}

// It reports with assert, so a hook in the server's goroutine can call it.
func runningDigest(t *testing.T, admin client.Client, key client.ObjectKey) string {
	var trig v1alpha1.WorkflowTrigger
	if !assert.NoError(t, admin.Get(t.Context(), key, &trig)) || trig.Spec.Suspend {
		return ""
	}
	def, err := compiler.CompileRef(t.Context(), admin, &trig, 0)
	if err != nil {
		return ""
	}
	return def.Digest
}

func digest(t *testing.T, yaml string) string {
	t.Helper()
	b, err := authoring.Parse(yaml, "assistant", testNS, 0)
	require.NoError(t, err)
	return b.Digest
}

func applyPending(t *testing.T, agent *mcp.ClientSession, yaml string) {
	t.Helper()
	r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": yaml})
	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, r.State)
}

func gatedDirect(t *testing.T) (client.Client, *gate, *starts, *mcp.ClientSession) {
	admin, kube := cluster(t)
	approvals := &starts{}
	g := &gate{Client: kube}
	return admin, g, approvals, serve(t, g, approvals, nil)
}

type gate struct {
	client.Client
	mu   sync.Mutex
	hook func()
}

func (g *gate) afterNextWrite(hook func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hook = hook
}

func (g *gate) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	err := g.Client.Apply(ctx, obj, opts...)
	o := &client.ApplyOptions{}
	o.ApplyOptions(opts)
	if len(o.DryRun) == 0 {
		g.fire()
	}
	return err
}

func (g *gate) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	err := g.Client.Create(ctx, obj, opts...)
	o := &client.CreateOptions{}
	o.ApplyOptions(opts)
	if len(o.DryRun) == 0 {
		g.fire()
	}
	return err
}

func (g *gate) fire() {
	g.mu.Lock()
	hook := g.hook
	g.hook = nil
	g.mu.Unlock()
	if hook != nil {
		hook()
	}
}

type deleteHook struct {
	client.Client
	once sync.Once
	hook func()
}

func (d *deleteHook) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	err := d.Client.Delete(ctx, obj, opts...)
	if _, ok := obj.(*v1alpha1.Workflow); ok {
		d.once.Do(d.hook)
	}
	return err
}

func TestDeleteLeavesTheApprovalOfAnApplyThatLandsMeanwhile(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	hooked := &deleteHook{Client: kube}
	agent := serve(t, hooked, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "deleted")
	key := client.ObjectKey{Namespace: testNS, Name: "deleted"}
	applyPending(t, agent, report)
	hooked.hook = func() { applyPending(t, agent, report) }

	r, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "deleted"})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateDeleted, r.State)
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.True(t, approvals.open["approve/"+testNS+"/deleted"], "the new apply's approval is open")
	require.Equal(t, authoring.StatePending, list(t, agent).Items[0].State)
	require.NoError(t, settle(t.Context(), kube, approvals, approvals.started[len(approvals.started)-1], yes))
	require.Equal(t, digest(t, report), runningDigest(t, admin, key))
}

func TestADecisionSettledDuringAnApplyLeavesTheNewApprovalPending(t *testing.T) {
	admin, gate, approvals, agent := gatedDirect(t)
	for _, tc := range []struct{ name, change string }{
		{"changed", "delete every dashboard."},
		{"identical", "report the changes."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := strings.ReplaceAll(watch, "jira-dashboard-watch", "mid-apply-"+tc.name)
			again := strings.Replace(report, "report the changes.", tc.change, 1)
			key := client.ObjectKey{Namespace: testNS, Name: "mid-apply-" + tc.name}
			applyPending(t, agent, report)
			first := approvals.started[len(approvals.started)-1]

			gate.afterNextWrite(func() {
				gate.afterNextWrite(func() {
					assert.NoError(t, settle(t.Context(), gate.Client, approvals, first, yes))
				})
			})
			applyPending(t, agent, again)
			require.Empty(t, runningDigest(t, admin, key), "the decision on the replaced approval set the watch live")
			second := approvals.started[len(approvals.started)-1]
			require.NotEqual(t, first.ID, second.ID)
			items := list(t, agent).Items
			i := slices.IndexFunc(items, func(r authoring.Receipt) bool { return r.Name == key.Name })
			require.Equal(t, authoring.StatePending, items[i].State, "the second apply's approval is open: %s", items[i].Detail)

			require.NoError(t, settle(t.Context(), gate.Client, approvals, second, yes))
			require.Equal(t, digest(t, again), runningDigest(t, admin, key))
		})
	}
}

// With auto-approve turned on while an approval is open, an apply sets the watch live and
// then closes that approval. A rejection settled in between leaves the watch live, as the
// agent was told.
func TestARejectionSettledDuringAnAutoApplyLeavesTheWatchLive(t *testing.T) {
	admin, kube := cluster(t, "authoring.autoApprove=true")
	approvals := &starts{}
	g := &gate{Client: kube}
	direct := serve(t, g, approvals, nil)
	auto := serve(t, g, approvals, &authoring.AutoApprove{MaxTriggers: 5, MinInterval: time.Minute})
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "turned-auto")
	key := client.ObjectKey{Namespace: testNS, Name: "turned-auto"}
	applyPending(t, direct, report)
	open := approvals.started[len(approvals.started)-1]

	g.afterNextWrite(func() {
		g.afterNextWrite(func() {
			assert.NoError(t, settle(t.Context(), g.Client, approvals, open, engine.Decision{Responder: "bob", Reason: "no"}))
		})
	})
	r, msg := call(t, auto, "applyWorkflow", map[string]any{"yaml": report})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateLive, r.State)
	require.Equal(t, digest(t, report), runningDigest(t, admin, key), "the rejection of the closed approval suspended the watch")
}

type beforeDelete struct {
	client.Client
	once sync.Once
	hook func()
}

func (d *beforeDelete) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	d.once.Do(d.hook)
	return d.Client.Delete(ctx, obj, opts...)
}

func TestADecisionOnTheApprovalOfAWatchDeletedUnderItIsDropped(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	hooked := &beforeDelete{Client: kube}
	agent := serve(t, hooked, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "gone")
	key := client.ObjectKey{Namespace: testNS, Name: "gone"}
	applyPending(t, agent, report)
	hooked.hook = func() { applyPending(t, agent, report) }

	r, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "gone"})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateDeleted, r.State)
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{})))
	require.True(t, approvals.open["approve/"+testNS+"/gone"], "the delete read the first approval, so the second stays open")
	require.Empty(t, list(t, agent).Items)

	var logs bytes.Buffer
	settler := &authoring.Activities{Kube: kube, Temporal: approvals, Logger: slog.New(slog.NewTextHandler(&logs, nil)), Namespace: testNS}
	second := approvals.started[len(approvals.started)-1]
	require.NoError(t, settler.Settle(t.Context(), second, yes, second.ID))
	require.Contains(t, logs.String(), "decision ignored: the trigger no longer exists")
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{})))
}

func TestAnApprovalForAnotherTriggerChangesNothing(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "recreated")
	key := client.ObjectKey{Namespace: testNS, Name: "recreated"}
	applyPending(t, agent, report)
	req := approvals.started[len(approvals.started)-1]
	req.TriggerUID = "the-deleted-trigger"

	var logs bytes.Buffer
	settler := &authoring.Activities{Kube: kube, Temporal: approvals, Logger: slog.New(slog.NewTextHandler(&logs, nil)), Namespace: testNS}
	require.NoError(t, settler.Settle(t.Context(), req, yes, req.ID))
	require.Contains(t, logs.String(), "decision ignored: the trigger is not the one the approval was opened for")
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.True(t, trig.Spec.Suspend)
	require.Nil(t, meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition))
}

type terminateFails struct {
	*starts
	fail bool
}

func (s *terminateFails) TerminateWorkflow(ctx context.Context, id, run, reason string, details ...any) error {
	if s.fail {
		s.fail = false
		return errors.New("connection refused")
	}
	return s.starts.TerminateWorkflow(ctx, id, run, reason, details...)
}

func TestAFailedTerminateLeavesTheWatchForARetry(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &terminateFails{starts: &starts{}}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "strand")
	key := client.ObjectKey{Namespace: testNS, Name: "strand"}
	applyPending(t, agent, report)

	approvals.fail = true
	_, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "strand"})
	require.Contains(t, msg, "connection refused")
	require.NoError(t, admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{}))
	require.NoError(t, admin.Get(t.Context(), key, &v1alpha1.Workflow{}))
	require.True(t, approvals.open["approve/"+testNS+"/strand"])

	r, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "strand"})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateDeleted, r.State)
	require.False(t, approvals.open["approve/"+testNS+"/strand"], "the retry closed the approval")
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{})))
}

func TestSettlingADecisionAgainChangesNothing(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "twice")
	key := approvedLive(t, admin, kube, approvals, agent, "twice", report)
	req := approvals.started[len(approvals.started)-1]
	approvals.open["approve/"+testNS+"/twice"] = true

	require.NoError(t, settle(t.Context(), kube, approvals, req, yes))
	require.Equal(t, digest(t, report), runningDigest(t, admin, key))
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	require.Equal(t, "Approved", meta.FindStatusCondition(trig.Status.Conditions, authoring.ApprovedCondition).Reason)
}

type noSchedules struct{}

func (noSchedules) Create(context.Context, temporalclient.ScheduleOptions) error { return nil }
func (noSchedules) Update(context.Context, temporalclient.ScheduleOptions) error { return nil }
func (noSchedules) Pause(context.Context, string) error                          { return nil }
func (noSchedules) Delete(context.Context, string) error                         { return nil }
func (noSchedules) LastAction(context.Context, string) (time.Time, error)        { return time.Time{}, nil }

func reconcileTrigger(t *testing.T, admin client.Client, key client.ObjectKey) {
	t.Helper()
	rec := &controller.WorkflowTriggerReconciler{Client: admin, APIReader: admin, Schedules: noSchedules{}}
	_, err := rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
}

func TestDeleteOfAScheduledWatchClosesItsApproval(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "sched")
	key := client.ObjectKey{Namespace: testNS, Name: "sched"}
	applyPending(t, agent, report)
	reconcileTrigger(t, admin, key)

	r, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "sched"})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateDeleted, r.State)
	reconcileTrigger(t, admin, key)
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{})))
	require.False(t, approvals.open["approve/"+testNS+"/sched"], "an approval is open in the inbox for a watch that does not exist")
}

func TestAnApplyIntoATriggerBeingDeletedIsRefused(t *testing.T) {
	admin, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "again")
	key := client.ObjectKey{Namespace: testNS, Name: "again"}
	applyPending(t, agent, report)
	reconcileTrigger(t, admin, key)
	_, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "again"})
	require.Empty(t, msg)

	r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": report})
	require.Contains(t, msg, "is being deleted", "the apply reported %q", r.State)
	reconcileTrigger(t, admin, key)
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{})))
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.Workflow{})))
	require.False(t, approvals.open["approve/"+testNS+"/again"], "an approval is open in the inbox for a watch that does not exist")
}

func TestADeleteBetweenTheTwoWritesOfALaterApplyLeavesNothing(t *testing.T) {
	admin, kube := cluster(t, "authoring.policy.enabled=false")
	approvals := &starts{}
	g := &gate{Client: kube}
	agent := serve(t, g, approvals, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "between")
	key := client.ObjectKey{Namespace: testNS, Name: "between"}
	applyPending(t, agent, report)

	g.afterNextWrite(func() {
		r, msg := call(t, agent, "deleteWorkflow", map[string]any{"name": "between"})
		assert.Empty(t, msg)
		assert.Equal(t, authoring.StateDeleted, r.State)
	})
	r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": report})
	require.NotEmpty(t, msg, "the apply reported %q for a watch that was deleted under it", r.State)
	var wf v1alpha1.Workflow
	err := admin.Get(t.Context(), key, &wf)
	require.True(t, apierrors.IsNotFound(err), "a Workflow holds the name: labels=%v annotations=%v steps=%d", wf.Labels, wf.Annotations, len(wf.Spec.Steps))
	require.True(t, apierrors.IsNotFound(admin.Get(t.Context(), key, &v1alpha1.WorkflowTrigger{})))
	require.False(t, approvals.open["approve/"+testNS+"/between"])
}

// On a first apply the trigger is new, so nothing refuses it when its Workflow is gone.
// listMine says so in both modes, an approval sets nothing live, and applying again fixes it.
func TestADeleteBetweenTheTwoWritesOfAFirstApplyIsReported(t *testing.T) {
	for _, mode := range []struct {
		name   string
		values []string
		auto   *authoring.AutoApprove
		state  authoring.State
	}{
		{"approval", nil, nil, authoring.StatePending},
		{"auto-approve", []string{"authoring.autoApprove=true"}, &authoring.AutoApprove{MaxTriggers: 2, MinInterval: time.Minute}, authoring.StateLive},
	} {
		t.Run(mode.name, func(t *testing.T) {
			admin, kube := cluster(t, mode.values...)
			approvals := &starts{}
			key := client.ObjectKey{Namespace: testNS, Name: "between-first"}
			yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", key.Name)
			agent := serve(t, &racer{Client: kube, kind: "Workflow", patches: map[int]func(){1: func() {
				assert.NoError(t, admin.Delete(t.Context(), &v1alpha1.Workflow{Namespace: key.Namespace, Name: key.Name}))
			}}}, approvals, mode.auto)
			apply := func() {
				t.Helper()
				r, msg := call(t, agent, "applyWorkflow", map[string]any{"yaml": yaml})
				require.Empty(t, msg)
				require.Equal(t, mode.state, r.State)
			}
			gone := []authoring.Receipt{{Name: key.Name, State: authoring.StateSuperseded, Detail: "its Workflow is gone; apply it again, or delete it"}}

			apply()
			require.Equal(t, gone, list(t, agent).Items)
			require.Empty(t, runningDigest(t, admin, key))
			if mode.auto == nil {
				require.NoError(t, settle(t.Context(), kube, approvals, approvals.started[0], yes))
				var trig v1alpha1.WorkflowTrigger
				require.NoError(t, admin.Get(t.Context(), key, &trig))
				require.True(t, trig.Spec.Suspend)
				require.Equal(t, gone, list(t, agent).Items)
			}

			apply()
			require.Equal(t, mode.state, list(t, agent).Items[0].State)
		})
	}
}

func TestListMineLabelsAWorkflowWithNoTrigger(t *testing.T) {
	admin, kube := cluster(t)
	agent := serve(t, kube, &starts{}, nil)
	report := strings.ReplaceAll(watch, "jira-dashboard-watch", "alone")
	applyPending(t, agent, report)
	require.NoError(t, admin.Delete(t.Context(), &v1alpha1.WorkflowTrigger{Namespace: testNS, Name: "alone"}))

	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateSuperseded, item.State)
	require.Contains(t, item.Detail, "its trigger is gone")
}

// refusing refuses every patch of an object's spec, as an admission policy does.
type refusing struct{ client.Client }

func (r refusing) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	return apierrors.NewForbidden(schema.GroupResource{Group: "kworkflow.dev", Resource: "workflowtriggers"}, obj.GetName(),
		errors.New("ValidatingAdmissionPolicy 'kw-authoring' denied request: an authored WorkflowTrigger may use only these event sources: github"))
}

// A decision the cluster refuses fails the approval at once, instead of retrying for a day,
// and listMine tells the agent why its watch stays suspended.
func TestADecisionTheClusterRefusesFailsAtOnce(t *testing.T) {
	admin, kube, worker := clusterWithWorker(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	applyPending(t, agent, watch)

	err := settle(t.Context(), refusing{worker}, approvals, approvals.started[0], yes)
	var app *temporal.ApplicationError
	require.ErrorAs(t, err, &app)
	require.True(t, app.NonRetryable())
	require.Equal(t, "Refused", app.Type())
	// listMine reports a failed approval by its failure, so the failure carries the decision.
	require.Contains(t, app.Error(), "approved by alice, but the cluster refused the change")
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "jira-dashboard-watch"}, &trig))
	require.True(t, trig.Spec.Suspend)
	delete(approvals.open, "approve/"+testNS+"/jira-dashboard-watch")
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateRejected, item.State)
	require.Contains(t, item.Detail, "approved by alice, but the cluster refused the change")
	require.Contains(t, item.Detail, "may use only these event sources")
}

// recordFailsOnce is refusing, and fails the first status write, like a brief API server
// outage.
type recordFailsOnce struct {
	refusing
	failed *atomic.Bool
}

func (r recordFailsOnce) Status() client.SubResourceWriter {
	if r.failed.Swap(true) {
		return r.refusing.Status()
	}
	return failingStatus{r.refusing.Status()}
}

type failingStatus struct{ client.SubResourceWriter }

func (failingStatus) Patch(context.Context, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
	return apierrors.NewServiceUnavailable("etcd leader changed")
}

// A refused decision whose Refused condition fails to land is tried again, so listMine
// still says why the watch stays suspended.
func TestARefusedDecisionWhoseRecordFailsIsTriedAgain(t *testing.T) {
	_, kube, worker := clusterWithWorker(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	applyPending(t, agent, watch)
	kc := recordFailsOnce{refusing{worker}, &atomic.Bool{}}

	err := settle(t.Context(), kc, approvals, approvals.started[0], yes)
	var app *temporal.ApplicationError
	require.Error(t, err)
	require.False(t, errors.As(err, &app) && app.NonRetryable(), "a retry must record why: %v", err)
	err = settle(t.Context(), kc, approvals, approvals.started[0], yes)
	require.ErrorAs(t, err, &app)
	require.True(t, app.NonRetryable())
	delete(approvals.open, "approve/"+testNS+"/jira-dashboard-watch")
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateRejected, item.State)
	require.Contains(t, item.Detail, "the cluster refused the change")
}

// The worker carries out a decision only on a trigger the requesting agent authored, and
// writes nothing to another.
func TestADecisionOnATriggerNoAgentAuthoredWritesNothing(t *testing.T) {
	admin, _, worker := clusterWithWorker(t)
	key := adminTrigger(t, admin, "admin-owned", "admin-owned")
	var trig v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &trig))
	approvals := &starts{open: map[string]bool{"approve/" + testNS + "/admin-owned": true}, runs: map[string]string{"approve/" + testNS + "/admin-owned": "run-1"}}

	require.NoError(t, settle(t.Context(), worker, approvals, authoring.ApprovalRequest{ID: "run-1", Namespace: testNS, Name: "admin-owned", TriggerUID: trig.UID, Agent: "mallory"}, yes))
	var after v1alpha1.WorkflowTrigger
	require.NoError(t, admin.Get(t.Context(), key, &after))
	require.Equal(t, trig.ResourceVersion, after.ResourceVersion)
}

// terminateHook runs after once the first TerminateWorkflow returns.
type terminateHook struct {
	*starts
	after func()
}

func (h *terminateHook) TerminateWorkflow(ctx context.Context, id, run, reason string, details ...any) error {
	err := h.starts.TerminateWorkflow(ctx, id, run, reason, details...)
	if f := h.after; f != nil {
		h.after = nil
		f()
	}
	return err
}

// patchHold holds the first trigger patch until release closes, and closes reached when it
// starts.
type patchHold struct {
	client.Client
	once             sync.Once
	reached, release chan struct{}
}

func (p *patchHold) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*v1alpha1.WorkflowTrigger); ok {
		p.once.Do(func() { close(p.reached); <-p.release })
	}
	return p.Client.Patch(ctx, obj, patch, opts...)
}

// A decision whose Settle read the approval as open before an apply closed it can still set
// the trigger live, but only with the spec the person approved, and only until the apply's
// trigger write suspends it. The new spec never runs on it.
func TestADecisionReadBeforeAnApplyClosedItsApprovalRunsOnlyTheApprovedSpec(t *testing.T) {
	for _, tc := range []struct{ name, from, to string }{
		{"identical", "", ""},
		{"workflow changed", "report the changes.", "delete every dashboard."},
		{"trigger changed", "*/10 * * * *", "*/30 * * * *"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin, kube, worker := clusterWithWorker(t)
			approvals := &starts{}
			hook := &terminateHook{starts: approvals}
			agent := serve(t, kube, hook, nil)
			report := strings.ReplaceAll(watch, "jira-dashboard-watch", "straddle")
			again := strings.Replace(report, tc.from, tc.to, 1)
			key := client.ObjectKey{Namespace: testNS, Name: "straddle"}
			applyPending(t, agent, report)
			first := approvals.started[len(approvals.started)-1]

			hold := &patchHold{Client: worker, reached: make(chan struct{}), release: make(chan struct{})}
			settled := make(chan error, 1)
			go func() {
				settled <- (&authoring.Activities{Kube: hold, Temporal: approvals, Namespace: testNS}).Settle(context.Background(), first, yes, first.ID)
			}()
			<-hold.reached
			var inWindow string
			hook.after = func() {
				close(hold.release)
				assert.NoError(t, <-settled)
				inWindow = runningDigest(t, admin, key)
			}
			applyPending(t, agent, again)

			require.Contains(t, []string{"", digest(t, report)}, inWindow, "a spec no one approved ran")
			if tc.name == "identical" {
				require.Equal(t, digest(t, report), inWindow, "the decision never set the trigger live")
			}
			require.Empty(t, runningDigest(t, admin, key), "the trigger stayed live after the apply")
			items := list(t, agent).Items
			require.Equal(t, authoring.StatePending, items[0].State, items[0].Detail)
		})
	}
}
