package controller

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

type fakeSchedules struct {
	mu                             sync.Mutex
	stored                         map[string]client.ScheduleOptions
	fired                          map[string]time.Time
	calls                          []string
	createErr, pauseErr, deleteErr error
	lastActionErr                  error
}

func (f *fakeSchedules) Create(_ context.Context, o client.ScheduleOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "create "+o.ID)
	if f.createErr != nil {
		return f.createErr
	}
	f.stored[o.ID] = o
	return nil
}

func (f *fakeSchedules) Update(_ context.Context, o client.ScheduleOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "update "+o.ID)
	if _, ok := f.stored[o.ID]; !ok {
		return serviceerror.NewNotFound("schedule not found")
	}
	f.stored[o.ID] = o
	return nil
}

func (f *fakeSchedules) Pause(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "pause "+id)
	if f.pauseErr != nil {
		return f.pauseErr
	}
	o, ok := f.stored[id]
	if !ok {
		return serviceerror.NewNotFound("schedule not found")
	}
	o.Paused = true
	f.stored[id] = o
	return nil
}

func (f *fakeSchedules) Delete(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "delete "+id)
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if _, ok := f.stored[id]; !ok {
		return serviceerror.NewNotFound("schedule not found")
	}
	delete(f.stored, id)
	return nil
}

func (f *fakeSchedules) LastAction(_ context.Context, id string) (time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lastActionErr != nil {
		return time.Time{}, f.lastActionErr
	}
	if _, ok := f.stored[id]; !ok {
		return time.Time{}, serviceerror.NewNotFound("schedule not found")
	}
	return f.fired[id], nil
}

func (f *fakeSchedules) count(verb string) int {
	n := 0
	for _, c := range f.calls {
		if strings.HasPrefix(c, verb+" ") {
			n++
		}
	}
	return n
}

type triggerHarness struct {
	kube      ctrlclient.WithWatch
	schedules *fakeSchedules
	r         *WorkflowTriggerReconciler
	key       ctrlclient.ObjectKey
}

func newTriggerHarness(t *testing.T, wf *v1alpha1.Workflow, trig *v1alpha1.WorkflowTrigger) *triggerHarness {
	t.Helper()
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf, trig).WithStatusSubresource(wf, trig).Build()
	schedules := &fakeSchedules{stored: map[string]client.ScheduleOptions{}, fired: map[string]time.Time{}}
	return &triggerHarness{kube: kube, schedules: schedules, r: &WorkflowTriggerReconciler{Client: kube, APIReader: kube, Schedules: schedules}, key: ctrlclient.ObjectKeyFromObject(trig)}
}

// reconcile runs three reconciles, enough for the finalizer, the schedules and one
// pass that must change nothing, and returns the trigger, or nil once it is gone.
func (h *triggerHarness) reconcile(t *testing.T) *v1alpha1.WorkflowTrigger {
	t.Helper()
	for range 3 {
		if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
			t.Fatal(err)
		}
	}
	var got v1alpha1.WorkflowTrigger
	err := h.kube.Get(context.Background(), h.key, &got)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return &got
}

// reconcileFrom reconciles once with the reconciler reading stale for the trigger.
func (h *triggerHarness) reconcileFrom(stale *v1alpha1.WorkflowTrigger) error {
	r := h.reading(servingStale(h.kube, stale))
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
	return err
}

// reading returns a reconciler like the harness's that reads and writes through c.
func (h *triggerHarness) reading(c ctrlclient.Client) *WorkflowTriggerReconciler {
	return &WorkflowTriggerReconciler{Client: c, APIReader: h.r.APIReader, Schedules: h.r.Schedules}
}

func (h *triggerHarness) get(t *testing.T) *v1alpha1.WorkflowTrigger {
	t.Helper()
	var got v1alpha1.WorkflowTrigger
	if err := h.kube.Get(context.Background(), h.key, &got); err != nil {
		t.Fatal(err)
	}
	return &got
}

func (h *triggerHarness) edit(t *testing.T, obj ctrlclient.Object, mutate func()) {
	t.Helper()
	if err := h.kube.Get(context.Background(), ctrlclient.ObjectKeyFromObject(obj), obj); err != nil {
		t.Fatal(err)
	}
	mutate()
	if err := h.kube.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

func (h *triggerHarness) stored(t *testing.T, id string) (client.ScheduleOptions, engine.RunInput) {
	t.Helper()
	o, ok := h.schedules.stored[id]
	if !ok {
		t.Fatalf("schedule %s missing, have %v", id, h.schedules.stored)
	}
	return o, o.Action.(*client.ScheduleWorkflowAction).Args[0].(engine.RunInput)
}

var (
	tenMinutes   = ir.Schedule{Cron: "*/10 * * * *", TimeZone: "Europe/Paris"}
	tenMinutesID = scheduleID(trigger(""), tenMinutes)
	nineID       = scheduleID(trigger(""), ir.Schedule{Cron: "0 9 * * *", TimeZone: "Europe/Paris"})
)

func atID(at time.Time) string { return scheduleID(trigger(""), ir.Schedule{At: at}) }

func scheduledTrigger(crons ...string) *v1alpha1.WorkflowTrigger {
	trig := trigger("")
	for _, c := range crons {
		trig.Spec.Sources = append(trig.Spec.Sources, v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{Cron: c, TimeZone: "Europe/Paris"}})
	}
	trig.Spec.Input = map[string]string{"who": "${{ event.source }}", "cron": "${{ event.data.cron }}"}
	return trig
}

func wantCondition(t *testing.T, trig *v1alpha1.WorkflowTrigger, kind string, status metav1.ConditionStatus, message string) {
	t.Helper()
	cond := meta.FindStatusCondition(trig.Status.Conditions, kind)
	if cond == nil || cond.Status != status || !strings.Contains(cond.Message, message) {
		t.Errorf("%s = %+v, want %s with %q", kind, cond, status, message)
	}
}

func TestScheduleSourceCreatesAPinnedSchedule(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	got := h.reconcile(t)
	if !controllerutil.ContainsFinalizer(got, finalizer) {
		t.Error("no finalizer")
	}
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "1 schedules")
	if h.schedules.count("create") != 1 {
		t.Errorf("one create, got %v", h.schedules.calls)
	}
	o, run := h.stored(t, tenMinutesID)
	if o.Spec.CronExpressions[0] != "*/10 * * * *" || o.Spec.TimeZoneName != "Europe/Paris" || o.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP || o.CatchupWindow != catchupWindow || o.Paused {
		t.Errorf("options = %+v", o)
	}
	action := o.Action.(*client.ScheduleWorkflowAction)
	if action.ID != "run/ns/t/sched"+tenMinutes.Key() || action.Workflow != engine.RunWorkflowName || action.TaskQueue != engine.TaskQueue {
		t.Errorf("action = %+v", action)
	}
	def, err := compiler.Compile(workflow("p"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if run.Definition.Digest != def.Digest || run.Event["type"] != "schedule.tick" || run.Event["source"] != "t" || run.Initiator != "" {
		t.Errorf("run = %+v", run)
	}
	if run.Input["who"] != "t" || run.Input["cron"] != "*/10 * * * *" {
		t.Errorf("inputs were not evaluated against the tick: %v", run.Input)
	}
}

func TestScheduleDriftIsReverted(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	drift := func(mutate func(*client.ScheduleOptions)) {
		o := h.schedules.stored[tenMinutesID]
		mutate(&o)
		h.schedules.stored[tenMinutesID] = o
	}
	drift(func(o *client.ScheduleOptions) { o.Spec.CronExpressions = []string{"*/5 * * * *"} })
	h.reconcile(t)
	if o, _ := h.stored(t, tenMinutesID); o.Spec.CronExpressions[0] != "*/10 * * * *" {
		t.Errorf("a changed cron was not reverted: %+v", o)
	}
	drift(func(o *client.ScheduleOptions) { o.Paused = true })
	h.reconcile(t)
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Errorf("a hand pause was not reverted: %+v", o)
	}
	drift(func(o *client.ScheduleOptions) { o.Spec.TimeZoneName = "UTC" })
	h.reconcile(t)
	if o, _ := h.stored(t, tenMinutesID); o.Spec.TimeZoneName != "Europe/Paris" {
		t.Errorf("a changed time zone was not reverted: %+v", o)
	}
}

func TestSuspendPausesTheSchedule(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	trig := h.reconcile(t)
	h.edit(t, trig, func() { trig.Spec.Suspend = true })
	h.reconcile(t)
	if o, _ := h.stored(t, tenMinutesID); !o.Paused {
		t.Error("suspend must pause the schedule")
	}
	h.edit(t, trig, func() { trig.Spec.Suspend = false })
	h.reconcile(t)
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Error("unsuspend must unpause the schedule")
	}
}

func TestBrokenWorkflowPausesTheSchedule(t *testing.T) {
	wf := workflow("p")
	h := newTriggerHarness(t, wf, scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Policy = "missing" })
	got := h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, `workflow "wf": `)
	wantCondition(t, got, "Scheduled", metav1.ConditionFalse, "1 schedules paused")
	if o, _ := h.stored(t, tenMinutesID); !o.Paused || len(h.schedules.stored) != 1 {
		t.Errorf("a broken workflow pauses, never deletes: %+v %v", o, h.schedules.stored)
	}
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Policy = "p" })
	got = h.reconcile(t)
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "1 schedules")
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Error("fixing the workflow must unpause the schedule")
	}
}

func TestADeletedWorkflowPausesTheSchedule(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	if err := h.kube.Delete(context.Background(), workflow("p")); err != nil {
		t.Fatal(err)
	}
	got := h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, `workflow "wf": `)
	wantCondition(t, got, "Scheduled", metav1.ConditionFalse, "1 schedules paused")
	if o, _ := h.stored(t, tenMinutesID); !o.Paused {
		t.Error("a deleted workflow must pause the schedule")
	}
}

func TestAnUnapprovedWorkflowPausesOnlyALiveTrigger(t *testing.T) {
	wf := workflow("p")
	wf.UID = "wf-uid"
	wf.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
	trig := scheduledTrigger("*/10 * * * *")
	trig.Annotations = map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "wf-uid/2"}
	trig.Spec.Suspend = true
	h := newTriggerHarness(t, wf, trig)
	got := h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "compiled")
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "1 schedules")
	if o, _ := h.stored(t, tenMinutesID); !o.Paused {
		t.Error("suspend must pause the schedule")
	}
	h.edit(t, got, func() { got.Spec.Suspend = false })
	got = h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, "approved for version wf-uid/2")
	wantCondition(t, got, "Scheduled", metav1.ConditionFalse, "1 schedules paused")
	if o, _ := h.stored(t, tenMinutesID); !o.Paused {
		t.Error("a Workflow nobody approved must pause the schedule")
	}
}

func TestRemovingTheMarkResumesTheSchedule(t *testing.T) {
	wf := workflow("p")
	wf.UID = "wf-uid"
	wf.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
	trig := scheduledTrigger("*/10 * * * *")
	trig.Spec.Suspend = true
	h := newTriggerHarness(t, wf, trig)
	got := h.reconcile(t)
	h.edit(t, got, func() { got.Spec.Suspend = false })
	got = h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, "has no "+v1alpha1.ApprovedWorkflowAnnotation)
	if o, _ := h.stored(t, tenMinutesID); !o.Paused {
		t.Fatal("a Workflow nobody approved must pause the schedule")
	}

	before := wf.DeepCopy()
	h.edit(t, wf, func() { delete(wf.Annotations, v1alpha1.ApprovalGatedAnnotation) })
	wf.Generation = before.Generation
	if !workflowChanged.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: wf}) {
		t.Error("removing the mark must enqueue the Workflow's triggers")
	}
	got = h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "compiled")
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Error("an unmarked Workflow runs under its live trigger")
	}
}

func TestTheScheduleFollowsTheWorkflowsAuthorLabel(t *testing.T) {
	wf := workflow("p")
	wf.Labels = map[string]string{v1alpha1.AuthoredByLabel: "assistant"}
	trig := scheduledTrigger("*/10 * * * *")
	trig.Labels = map[string]string{v1alpha1.AuthoredByLabel: "assistant"}
	h := newTriggerHarness(t, wf, trig)
	wantCondition(t, h.reconcile(t), "Compiled", metav1.ConditionTrue, "compiled")

	relabel := func(edit func()) *v1alpha1.WorkflowTrigger {
		t.Helper()
		before := wf.DeepCopy()
		h.edit(t, wf, edit)
		wf.Generation = before.Generation
		if !workflowChanged.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: wf}) {
			t.Error("a changed author label must enqueue the Workflow's triggers")
		}
		return h.reconcile(t)
	}
	got := relabel(func() { delete(wf.Labels, v1alpha1.AuthoredByLabel) })
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, `authored by agent "assistant"`)
	if o, _ := h.stored(t, tenMinutesID); !o.Paused {
		t.Error("an agent's trigger on a Workflow without its label must pause the schedule")
	}
	got = relabel(func() { wf.Labels = map[string]string{v1alpha1.AuthoredByLabel: "assistant"} })
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "compiled")
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Error("putting the label back must resume the schedule")
	}
}

func TestPauseFailureKeepsTheCompileError(t *testing.T) {
	wf := workflow("p")
	h := newTriggerHarness(t, wf, scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Policy = "missing" })
	h.schedules.pauseErr = errors.New("temporal down")
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err == nil || !strings.Contains(err.Error(), "temporal down") {
		t.Errorf("a failed pause must be retried, got %v", err)
	}
	var got v1alpha1.WorkflowTrigger
	if err := h.kube.Get(context.Background(), h.key, &got); err != nil {
		t.Fatal(err)
	}
	wantCondition(t, &got, "Scheduled", metav1.ConditionFalse, "unknown policy")
	wantCondition(t, &got, "Scheduled", metav1.ConditionFalse, "temporal down")
}

func TestInputThatCannotReadTheTickFails(t *testing.T) {
	trig := scheduledTrigger("*/10 * * * *")
	trig.Spec.Input["pr"] = "${{ event.data.number }}"
	h := newTriggerHarness(t, workflow("p"), trig)
	got := h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "")
	wantCondition(t, got, "Scheduled", metav1.ConditionFalse, "input.pr")
	if len(h.schedules.stored) != 0 {
		t.Errorf("no schedule may start with a failing input: %v", h.schedules.stored)
	}
}

// A wrong input pauses the schedule until the trigger gives what the Workflow declares.
func TestAScheduleGivesTheDeclaredInputs(t *testing.T) {
	wf, trig := workflow("p"), scheduledTrigger("*/10 * * * *")
	h := newTriggerHarness(t, wf, trig)
	h.reconcile(t)
	h.edit(t, wf, func() { wf.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "who"}, {Name: "every"}} })
	got := h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, `input for workflow "wf": the input "every" is missing; there is no input "cron", only who, every`)
	wantCondition(t, got, "Scheduled", metav1.ConditionFalse, "1 schedules paused")
	h.edit(t, wf, func() {
		wf.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "who"}, {Name: "cron", Type: v1alpha1.InputNumber}}
	})
	got = h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "")
	wantCondition(t, got, "Scheduled", metav1.ConditionFalse, `1 schedules paused: the input "cron" is of type string, not number`)
	h.edit(t, wf, func() {
		wf.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "who"}, {Name: "cron"}, {Name: "every", Default: &apiextensionsv1.JSON{Raw: []byte(`"day"`)}}}
	})
	got = h.reconcile(t)
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "1 schedules")
	o, run := h.stored(t, tenMinutesID)
	if want := map[string]any{"who": "t", "cron": "*/10 * * * *", "every": "day"}; o.Paused || !maps.Equal(run.Input, want) {
		t.Errorf("paused = %v, input = %v, want %v", o.Paused, run.Input, want)
	}
}

func TestRemovedSourcesDeleteTheirSchedules(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *", "0 9 * * *"))
	trig := h.reconcile(t)
	wantCondition(t, trig, "Scheduled", metav1.ConditionTrue, "2 schedules")
	if !slices.Equal(trig.Status.Schedules, []string{tenMinutesID, nineID}) {
		t.Errorf("status.schedules = %v", trig.Status.Schedules)
	}
	h.edit(t, trig, func() { trig.Spec.Sources = trig.Spec.Sources[:2] })
	trig = h.reconcile(t)
	if _, ok := h.schedules.stored[nineID]; ok || len(h.schedules.stored) != 1 || !slices.Equal(trig.Status.Schedules, []string{tenMinutesID}) {
		t.Errorf("stored = %v, status.schedules = %v", h.schedules.stored, trig.Status.Schedules)
	}
	h.edit(t, trig, func() { trig.Spec.Sources = trig.Spec.Sources[:1] })
	trig = h.reconcile(t)
	if len(h.schedules.stored) != 0 || controllerutil.ContainsFinalizer(trig, finalizer) || meta.FindStatusCondition(trig.Status.Conditions, "Scheduled") != nil || trig.Status.Schedules != nil {
		t.Errorf("an event-only trigger keeps no schedule, finalizer, condition or ID: %v %v %+v", h.schedules.stored, trig.Finalizers, trig.Status)
	}
}

func TestAHandDeletedScheduleDoesNotHideTheOthers(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *", "0 9 * * *"))
	trig := h.reconcile(t)
	delete(h.schedules.stored, tenMinutesID)
	if err := h.kube.Delete(context.Background(), trig); err != nil {
		t.Fatal(err)
	}
	if h.reconcile(t) != nil || len(h.schedules.stored) != 0 {
		t.Errorf("stored = %v", h.schedules.stored)
	}
}

func TestDeletingTheTriggerDeletesItsSchedules(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	trig := h.reconcile(t)
	if err := h.kube.Delete(context.Background(), trig); err != nil {
		t.Fatal(err)
	}
	if h.reconcile(t) != nil {
		t.Error("the trigger must be gone once its finalizer is removed")
	}
	if len(h.schedules.stored) != 0 {
		t.Errorf("stored = %v", h.schedules.stored)
	}
}

func TestWorkflowEditRepinsTheSchedule(t *testing.T) {
	wf := workflow("p")
	h := newTriggerHarness(t, wf, scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	_, before := h.stored(t, tenMinutesID)
	reqs := h.r.triggersOf(context.Background(), wf)
	if len(reqs) != 1 || reqs[0].NamespacedName != h.key {
		t.Errorf("a Workflow edit must enqueue its triggers, got %v", reqs)
	}
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Title = "Changed" })
	h.reconcile(t)
	_, after := h.stored(t, tenMinutesID)
	if after.Definition.Digest == before.Definition.Digest {
		t.Errorf("digest %s -> %s", before.Definition.Digest, after.Definition.Digest)
	}
}

func TestOverlapAllowLetsTicksRunTogether(t *testing.T) {
	trig := scheduledTrigger("*/10 * * * *")
	trig.Spec.Sources[1].Schedule.Overlap = v1alpha1.OverlapAllow
	h := newTriggerHarness(t, workflow("p"), trig)
	h.reconcile(t)
	if o, _ := h.stored(t, tenMinutesID); o.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL {
		t.Errorf("overlap = %v", o.Overlap)
	}
}

func TestAFailedCreateIsRetriedWithItsIDAlreadyRecorded(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.schedules.createErr = errors.New("temporal down")
	for range 2 {
		_, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
		if err != nil && !strings.Contains(err.Error(), "temporal down") {
			t.Fatal(err)
		}
	}
	var got v1alpha1.WorkflowTrigger
	if err := h.kube.Get(context.Background(), h.key, &got); err != nil {
		t.Fatal(err)
	}
	wantCondition(t, &got, "Scheduled", metav1.ConditionFalse, "temporal down")
	if !slices.Equal(got.Status.Schedules, []string{tenMinutesID}) {
		t.Errorf("status.schedules = %v, want the ID recorded before the create, so a create that did land is still owned", got.Status.Schedules)
	}
	h.schedules.createErr = nil
	wantCondition(t, h.reconcile(t), "Scheduled", metav1.ConditionTrue, "1 schedules")
	h.stored(t, tenMinutesID)
}

func TestAFailedScheduleDeleteKeepsTheTriggerUntilItSucceeds(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	trig := h.reconcile(t)
	if err := h.kube.Delete(context.Background(), trig); err != nil {
		t.Fatal(err)
	}
	h.schedules.deleteErr = errors.New("temporal down")
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err == nil {
		t.Error("a failed delete must be retried")
	}
	var got v1alpha1.WorkflowTrigger
	if err := h.kube.Get(context.Background(), h.key, &got); err != nil || !controllerutil.ContainsFinalizer(&got, finalizer) {
		t.Fatalf("the trigger must keep its finalizer while its schedule exists: %v %v", err, got.Finalizers)
	}
	h.schedules.deleteErr = nil
	if h.reconcile(t) != nil || len(h.schedules.stored) != 0 {
		t.Errorf("stored = %v", h.schedules.stored)
	}
}

func oneShotTrigger(at time.Time) *v1alpha1.WorkflowTrigger {
	trig := trigger("")
	trig.Spec.Sources = append(trig.Spec.Sources, v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{At: &metav1.Time{Time: at}}})
	trig.Spec.Input = map[string]string{"at": "${{ event.data.at }}"}
	return trig
}

func TestAtSourceFiresOnceAndReportsIt(t *testing.T) {
	at := time.Now().Add(time.Hour).Truncate(time.Second)
	h := newTriggerHarness(t, workflow("p"), oneShotTrigger(at))
	got := h.reconcile(t)
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "1 schedules")
	wantCondition(t, got, "Fired", metav1.ConditionFalse, "waiting for "+at.UTC().Format(time.RFC3339))
	o, run := h.stored(t, atID(at))
	if want := at.UTC().Format("5 4 15 2 1 * 2006"); !slices.Equal(o.Spec.CronExpressions, []string{want}) || o.Spec.TimeZoneName != "" {
		t.Errorf("spec = %+v, want only %q in UTC", o.Spec, want)
	}
	if run.Input["at"] != at.UTC().Format(time.RFC3339) {
		t.Errorf("the tick carries at: %v", run.Input)
	}
	wait := time.Until(at.Add(missedAfter))
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter > wait || res.RequeueAfter < wait-time.Minute {
		t.Errorf("requeue after %v, want when it would be missed, %v", res.RequeueAfter, wait)
	}

	h.schedules.fired[atID(at)] = at
	got = h.reconcile(t)
	wantCondition(t, got, "Fired", metav1.ConditionTrue, "fired at "+at.UTC().Format(time.RFC3339))
	if res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil || res.RequeueAfter != 0 {
		t.Errorf("a fired one-shot needs no recheck: %+v %v", res, err)
	}
	if h.schedules.count("create") != 1 {
		t.Errorf("the fired schedule is kept, not recreated: %v", h.schedules.calls)
	}
}

func TestAtPastItsCatchupWindowIsMissed(t *testing.T) {
	at := time.Now().Add(-missedAfter - time.Second)
	h := newTriggerHarness(t, workflow("p"), oneShotTrigger(at))
	got := h.reconcile(t)
	wantCondition(t, got, "Fired", metav1.ConditionFalse, "missed "+at.UTC().Format(time.RFC3339))
	if cond := meta.FindStatusCondition(got.Status.Conditions, "Fired"); cond.Reason != "Missed" {
		t.Errorf("Fired = %+v", cond)
	}
	h.edit(t, got, func() {
		got.Spec.Sources[1].Schedule = &v1alpha1.ScheduleSource{Cron: "*/10 * * * *"}
		got.Spec.Input = nil
	})
	if got = h.reconcile(t); meta.FindStatusCondition(got.Status.Conditions, "Fired") != nil {
		t.Errorf("a trigger without at has no Fired condition: %+v", got.Status.Conditions)
	}
}

func TestFiredCountsOnlyAnActionForTheCurrentAt(t *testing.T) {
	t1 := time.Now().Add(time.Hour).Truncate(time.Second)
	t2 := t1.Add(24 * time.Hour)
	past := time.Now().Add(-missedAfter - time.Minute).Truncate(time.Second)
	for name, tc := range map[string]struct {
		before  []v1alpha1.ScheduleSource
		action  time.Time
		at      time.Time
		reason  string
		message string
		recheck time.Duration
	}{
		"at moved later":          {action: t1, at: t2, reason: "Waiting", message: "waiting for " + t2.UTC().Format(time.RFC3339), recheck: time.Until(t2.Add(missedAfter))},
		"at moved to a past time": {action: t1, at: past, reason: "Missed", message: "missed " + past.UTC().Format(time.RFC3339)},
		"at, then cron, then a past at": {
			before:  []v1alpha1.ScheduleSource{{Cron: "* * * * *"}},
			action:  past.Add(30 * time.Second),
			at:      past,
			reason:  "Missed",
			message: "missed " + past.UTC().Format(time.RFC3339),
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newTriggerHarness(t, workflow("p"), oneShotTrigger(t1))
			trig := h.reconcile(t)
			for _, s := range tc.before {
				h.edit(t, trig, func() { trig.Spec.Sources[1].Schedule = &s })
				trig = h.reconcile(t)
			}
			for id := range h.schedules.stored {
				h.schedules.fired[id] = tc.action
			}
			h.edit(t, trig, func() { trig.Spec.Sources[1].Schedule = &v1alpha1.ScheduleSource{At: &metav1.Time{Time: tc.at}} })
			res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
			if err != nil {
				t.Fatal(err)
			}
			got := h.get(t)
			wantCondition(t, got, "Fired", metav1.ConditionFalse, tc.message)
			if cond := meta.FindStatusCondition(got.Status.Conditions, "Fired"); cond == nil || cond.Reason != tc.reason {
				t.Errorf("Fired = %+v, want reason %s", cond, tc.reason)
			}
			if res.RequeueAfter > tc.recheck || res.RequeueAfter < tc.recheck-time.Minute {
				t.Errorf("requeue after %v, want %v, when the new at would be missed", res.RequeueAfter, tc.recheck)
			}
		})
	}
}

func TestMovingAnAtOntoAnotherSourcesTimeStopsCompiling(t *testing.T) {
	a := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	b := a.Add(5 * time.Minute)
	trig := trigger("")
	trig.Spec.Sources = []v1alpha1.TriggerSource{atSource(a), atSource(b)}
	h := newTriggerHarness(t, workflow("p"), trig)
	h.reconcile(t)
	h.schedules.fire(a)
	h.schedules.fire(b)
	got := h.reconcile(t)
	wantCondition(t, got, "Fired", metav1.ConditionTrue, "fired at "+b.UTC().Format(time.RFC3339))
	h.edit(t, got, func() {
		got.Spec.Sources[0] = atSource(b)
		got.Generation++
	})
	got = h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionFalse, "sources[1].schedule: fires at the same times as sources[0].schedule")
	if cond := meta.FindStatusCondition(got.Status.Conditions, "Fired"); cond == nil || cond.Status != metav1.ConditionUnknown || cond.ObservedGeneration != got.Generation {
		t.Errorf("Fired = %+v, want Unknown for generation %d, whose sources share a fire", cond, got.Generation)
	}
}

// servingStale wraps c so a Get of stale's kind returns stale, as an informer cache that
// has not caught up with the latest write would.
func servingStale[E any, T interface {
	*E
	ctrlclient.Object
}](c ctrlclient.WithWatch, stale T) ctrlclient.Client {
	return interceptor.NewClient(c, interceptor.Funcs{Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
		if o, ok := obj.(T); ok {
			*o = *stale.DeepCopyObject().(T)
			return nil
		}
		return c.Get(ctx, key, obj, opts...)
	}})
}

// TestAStaleReadWritesNoStatus reconciles from a read taken before the one-shot fired
// and checks that the newer status on the server survives it.
func TestAStaleReadWritesNoStatus(t *testing.T) {
	at := time.Now().Add(time.Hour).Truncate(time.Second)
	for name, since := range map[string]func(*testing.T, *triggerHarness, *v1alpha1.WorkflowTrigger){
		// Fired moves to True within the second, so backdate it to see a rewrite.
		"Fired's transition time": func(t *testing.T, h *triggerHarness, got *v1alpha1.WorkflowTrigger) {
			meta.FindStatusCondition(got.Status.Conditions, "Fired").LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
			if err := h.kube.Status().Update(context.Background(), got); err != nil {
				t.Fatal(err)
			}
		},
		// As the authoring server records a decision.
		"another writer's condition": func(t *testing.T, h *triggerHarness, got *v1alpha1.WorkflowTrigger) {
			before := got.DeepCopy()
			meta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{Type: "Approved", Status: metav1.ConditionFalse, Reason: "Rejected", ObservedGeneration: got.Generation})
			if err := h.kube.Status().Patch(context.Background(), got, ctrlclient.MergeFromWithOptions(before, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
				t.Fatal(err)
			}
		},
		// Scheduled turns False, so nothing recomputes Fired.
		"Fired once the Workflow is gone": func(t *testing.T, h *triggerHarness, _ *v1alpha1.WorkflowTrigger) {
			if err := h.kube.Delete(context.Background(), workflow("p")); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newTriggerHarness(t, workflow("p"), oneShotTrigger(at))
			stale := h.reconcile(t)
			h.schedules.fired[atID(at)] = at
			since(t, h, h.reconcile(t))
			want := h.get(t).Status
			if err := h.reconcileFrom(stale); err != nil {
				t.Fatalf("a stale read must not fail the reconcile: %v", err)
			}
			if got := h.get(t).Status; !reflect.DeepEqual(got, want) {
				t.Errorf("a stale read rewrote status\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

// A reconcile from a read taken before the delete, which a new leader's lagging cache can
// serve, runs after the schedule and the trigger are gone. It must not create the schedule
// again.
func TestAStaleReadNeverRecreatesTheScheduleOfADeletedTrigger(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	stale := h.reconcile(t)
	if err := h.kube.Delete(context.Background(), stale.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if got := h.reconcile(t); got != nil {
		t.Fatalf("the trigger should be gone: %v", got.Finalizers)
	}
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read must not fail the reconcile: %v", err)
	}
	if len(h.schedules.stored) != 0 {
		t.Errorf("the trigger is gone, but Temporal holds %v (calls %v)", slices.Collect(maps.Keys(h.schedules.stored)), h.schedules.calls)
	}
}

// Same, for an edit that changes when the source fires: the old schedule must not come back
// beside the new one, where no status lists it and deleting the trigger would leave it.
func TestAStaleReadNeverRecreatesAScheduleTheEditReplaced(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	stale := h.reconcile(t)
	edited := h.get(t)
	h.edit(t, edited, func() {
		for _, src := range edited.Spec.Sources {
			if src.Schedule != nil {
				src.Schedule.Cron = "0 9 * * *"
			}
		}
	})
	h.reconcile(t)
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read must not fail the reconcile: %v", err)
	}
	got := h.reconcile(t)
	if ids := slices.Collect(maps.Keys(h.schedules.stored)); len(ids) != 1 || !slices.Equal(got.Status.Schedules, ids) {
		t.Errorf("Temporal holds %v, status.schedules = %v", ids, got.Status.Schedules)
	}
}

// A read taken after an edit dropped the schedule source, and before the controller removed
// its finalizer, arrives after the user put the source back. It must not delete the
// schedule that status reports as Scheduled.
func TestAStaleReadNeverDeletesALiveSchedule(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	dropped := h.get(t)
	h.edit(t, dropped, func() { dropped.Spec.Sources = dropped.Spec.Sources[:1] })
	stale := h.get(t)
	h.reconcile(t)
	back := h.get(t)
	h.edit(t, back, func() {
		back.Spec.Sources = append(back.Spec.Sources, v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{Cron: "*/10 * * * *", TimeZone: "Europe/Paris"}})
	})
	wantCondition(t, h.reconcile(t), "Scheduled", metav1.ConditionTrue, "1 schedules")
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read must not fail the reconcile: %v", err)
	}
	if _, ok := h.schedules.stored[tenMinutesID]; !ok {
		t.Errorf("the stale read deleted the live schedule %s (calls %v)", tenMinutesID, h.schedules.calls)
	}
}

// Same, for a read taken while the trigger named a missing Workflow: it must not pause the
// schedule of the fixed trigger.
func TestAStaleReadNeverPausesALiveSchedule(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	broken := h.get(t)
	h.edit(t, broken, func() { broken.Spec.WorkflowRef.Name = "missing" })
	stale := h.get(t)
	h.reconcile(t)
	fixed := h.get(t)
	h.edit(t, fixed, func() { fixed.Spec.WorkflowRef.Name = "wf" })
	wantCondition(t, h.reconcile(t), "Scheduled", metav1.ConditionTrue, "1 schedules")
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read must not fail the reconcile: %v", err)
	}
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Errorf("the stale read paused the live schedule (calls %v)", h.schedules.calls)
	}
}

// A stale read of a suspended trigger whose Workflow read fails must not pause the schedule
// that the newer, resumed spec runs.
func TestAStaleSuspendedReadWithAFailedWorkflowReadNeverPauses(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	suspended := h.get(t)
	h.edit(t, suspended, func() { suspended.Spec.Suspend = true })
	stale := h.get(t)
	h.reconcile(t)
	resumed := h.get(t)
	h.edit(t, resumed, func() { resumed.Spec.Suspend = false })
	wantCondition(t, h.reconcile(t), "Scheduled", metav1.ConditionTrue, "1 schedules")
	pauses := h.schedules.count("pause")
	r := h.reading(servingStale(h.kube, stale))
	r.APIReader = interceptor.NewClient(h.kube, interceptor.Funcs{Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
		return apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
	}})
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err == nil {
		t.Error("the reconcile hid the failed read, so nothing retries it")
	}
	if o, _ := h.stored(t, tenMinutesID); o.Paused || h.schedules.count("pause") != pauses {
		t.Errorf("the stale suspended read paused the live schedule (calls %v)", h.schedules.calls)
	}
}

// The trigger read is current, and only the Workflow comes from a lagging cache, as a new
// leader's can be. It read the Workflow while it didn't compile, so it must not pause the
// schedule of the fixed one.
func TestAStaleWorkflowReadNeverPausesALiveSchedule(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	wf := &v1alpha1.Workflow{}
	wf.Namespace, wf.Name = "ns", "wf"
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Policy = "nope" })
	stale := wf.DeepCopy()
	h.reconcile(t)
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Policy = "p" })
	wantCondition(t, h.reconcile(t), "Scheduled", metav1.ConditionTrue, "1 schedules")
	r := h.reading(servingStale(h.kube, stale))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
		t.Fatal(err)
	}
	if o, _ := h.stored(t, tenMinutesID); o.Paused {
		t.Errorf("the stale Workflow read paused the live schedule (calls %v)", h.schedules.calls)
	}
}

// Same, for a Workflow edit that compiles: the schedule must keep the newer definition.
func TestAStaleWorkflowReadNeverRollsBackTheDefinition(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	h.reconcile(t)
	wf := &v1alpha1.Workflow{}
	if err := h.kube.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "ns", Name: "wf"}, wf); err != nil {
		t.Fatal(err)
	}
	stale := wf.DeepCopy()
	h.edit(t, wf, func() { wf.Spec.Steps[0].Approval.Title = "T2" })
	h.reconcile(t)
	_, want := h.stored(t, tenMinutesID)
	r := h.reading(servingStale(h.kube, stale))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
		t.Fatal(err)
	}
	if _, got := h.stored(t, tenMinutesID); !reflect.DeepEqual(got, want) {
		t.Errorf("the stale Workflow read rolled the schedule back to the old definition")
	}
}

// TestAStaleReadNeverDropsAScheduleID races a reconcile that read the trigger before an
// edit removed a source against one that read the edit but not the first one's writes.
// If both wrote, the second would replace status.schedules with a list missing a
// schedule the first created, and nothing would ever delete that schedule.
func TestAStaleReadNeverDropsAScheduleID(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *", "0 9 * * *"))
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
		t.Fatal(err)
	}
	beforeEdit := h.get(t)
	afterEdit := beforeEdit.DeepCopy()
	h.edit(t, afterEdit, func() { afterEdit.Spec.Sources = afterEdit.Spec.Sources[:2] })
	if err := h.reconcileFrom(beforeEdit); err != nil {
		t.Errorf("the edit's event reconciles again, so a stale read is no error: %v", err)
	}
	if err := h.reconcileFrom(afterEdit); err != nil {
		t.Fatal(err)
	}
	recorded := h.get(t).Status.Schedules
	for id := range h.schedules.stored {
		if !slices.Contains(recorded, id) {
			t.Errorf("schedule %s is missing from status.schedules %v, so nothing would delete it", id, recorded)
		}
	}
	got := h.reconcile(t)
	if _, ok := h.schedules.stored[tenMinutesID]; !ok || len(h.schedules.stored) != 1 || !slices.Equal(got.Status.Schedules, []string{tenMinutesID}) {
		t.Errorf("stored = %v, status.schedules = %v", h.schedules.stored, got.Status.Schedules)
	}
}

// bump writes the trigger so any earlier read of it goes stale.
func (h *triggerHarness) bump(t *testing.T) {
	t.Helper()
	trig := h.get(t)
	h.edit(t, trig, func() { trig.Annotations = map[string]string{"bumped": "true"} })
}

func TestAStaleReadBeforeTheFinalizerAddWritesNothing(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	stale := h.get(t)
	h.bump(t)
	want := h.get(t)
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read must not fail the reconcile: %v", err)
	}
	if got := h.get(t); !reflect.DeepEqual(got, want) {
		t.Errorf("a stale read changed the trigger\n got %+v\nwant %+v", got, want)
	}
	if got := h.reconcile(t); !controllerutil.ContainsFinalizer(got, finalizer) {
		t.Errorf("the next fresh reconcile must add the finalizer: %v", got.Finalizers)
	}
}

func TestAStaleReadOfTheControllersOwnFinalizerAddWritesNothing(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	stale := h.get(t)
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
		t.Fatal(err)
	}
	want := h.get(t)
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a read from before the controller's own finalizer add must not fail the reconcile: %v", err)
	}
	if got := h.get(t); !reflect.DeepEqual(got, want) {
		t.Errorf("a stale read changed the trigger\n got %+v\nwant %+v", got, want)
	}
}

// A read taken after the delete but before the finalizer removal that deleted the trigger
// finds it gone when it writes. That is as benign as a conflict.
func TestAStaleReadOfADeletedTriggerWritesNothing(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	if err := h.kube.Delete(context.Background(), h.reconcile(t)); err != nil {
		t.Fatal(err)
	}
	stale := h.get(t)
	if got := h.reconcile(t); got != nil {
		t.Fatalf("the trigger should be gone: %v", got.Finalizers)
	}
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read of a deleted trigger must not fail the reconcile: %v", err)
	}
}

// A trigger deleted before the controller added its finalizer is gone at once, so the add
// finds it gone.
func TestAStaleReadBeforeTheFinalizerAddOfADeletedTriggerWritesNothing(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
	stale := h.get(t)
	if err := h.kube.Delete(context.Background(), stale.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read of a deleted trigger must not fail the reconcile: %v", err)
	}
}

// TestAStaleReadOfAFinalizerRemovalIsRetried covers the case where a write lands between the
// status write and the finalizer removal. The swallowed conflict on removal leaves the
// schedules deleted and the finalizer set: the next reconcile must repeat the deletion,
// which finds nothing, and then remove the finalizer.

func TestAStaleReadOfAFinalizerRemovalIsRetried(t *testing.T) {
	for name, remove := range map[string]func(*testing.T, *triggerHarness, *v1alpha1.WorkflowTrigger){
		"the trigger is deleted": func(t *testing.T, h *triggerHarness, trig *v1alpha1.WorkflowTrigger) {
			if err := h.kube.Delete(context.Background(), trig); err != nil {
				t.Fatal(err)
			}
		},
		"its schedule sources are removed": func(t *testing.T, h *triggerHarness, trig *v1alpha1.WorkflowTrigger) {
			h.edit(t, trig, func() { trig.Spec.Sources = nil })
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
			remove(t, h, h.reconcile(t))
			r := h.reading(interceptor.NewClient(h.kube, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c ctrlclient.Client, sub string, obj ctrlclient.Object, opts ...ctrlclient.SubResourceUpdateOption) error {
				if err := c.SubResource(sub).Update(ctx, obj, opts...); err != nil {
					return err
				}
				h.bump(t)
				return nil
			}}))
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
				t.Fatalf("a conflict on the finalizer removal must not fail the reconcile: %v", err)
			}
			if got := h.get(t); !controllerutil.ContainsFinalizer(got, finalizer) || len(h.schedules.stored) != 0 {
				t.Fatalf("the swallowed conflict must leave the finalizer set and the schedules deleted: %v %v", got.Finalizers, h.schedules.stored)
			}
			deletes := h.schedules.count("delete")
			got := h.reconcile(t)
			if h.schedules.count("delete") == deletes {
				t.Error("the retry must repeat the schedule deletion")
			}
			if got != nil && controllerutil.ContainsFinalizer(got, finalizer) {
				t.Errorf("the retry must remove the finalizer: %v", got.Finalizers)
			}
			if len(h.schedules.stored) != 0 {
				t.Errorf("stored = %v", h.schedules.stored)
			}
		})
	}
}

// A trigger with no finalizer, deleted while it reconciles, is gone when the status is
// written.
func TestAStaleReadOfADeletedTriggerWritesNoStatus(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), trigger(""))
	stale := h.get(t)
	if err := h.kube.Delete(context.Background(), stale.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if err := h.reconcileFrom(stale); err != nil {
		t.Fatalf("a stale read of a deleted trigger must not fail the reconcile: %v", err)
	}
}

func (f *fakeSchedules) fire(at time.Time) {
	for id, o := range f.stored {
		if slices.Equal(o.Spec.CronExpressions, spec(ir.Schedule{At: at.UTC()}).CronExpressions) {
			f.fired[id] = at
		}
	}
}

func atSource(at time.Time) v1alpha1.TriggerSource {
	return v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{At: &metav1.Time{Time: at}}}
}

func TestFiredFollowsTheSourceAcrossEdits(t *testing.T) {
	a := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	b := a.Add(5 * time.Minute)
	cron := v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{Cron: "*/10 * * * *"}}
	fired := func(ts ...time.Time) string {
		var s []string
		for _, at := range ts {
			s = append(s, "fired at "+at.UTC().Format(time.RFC3339))
		}
		return strings.Join(s, "; ")
	}
	for name, tc := range map[string]struct {
		before, after []v1alpha1.TriggerSource
		message       string
	}{
		"two ats swapped":         {before: []v1alpha1.TriggerSource{atSource(a), atSource(b)}, after: []v1alpha1.TriggerSource{atSource(b), atSource(a)}, message: fired(b, a)},
		"the first at deleted":    {before: []v1alpha1.TriggerSource{atSource(a), atSource(b)}, after: []v1alpha1.TriggerSource{atSource(b)}, message: fired(b)},
		"an at swapped with cron": {before: []v1alpha1.TriggerSource{atSource(a), cron}, after: []v1alpha1.TriggerSource{cron, atSource(a)}, message: fired(a)},
	} {
		t.Run(name, func(t *testing.T) {
			trig := trigger("")
			trig.Spec.Sources = tc.before
			h := newTriggerHarness(t, workflow("p"), trig)
			h.reconcile(t)
			h.schedules.fire(a)
			h.schedules.fire(b)
			got := h.reconcile(t)
			wantCondition(t, got, "Fired", metav1.ConditionTrue, fired(a))
			h.edit(t, got, func() { got.Spec.Sources = tc.after })
			got = h.reconcile(t)
			wantCondition(t, got, "Fired", metav1.ConditionTrue, tc.message)
		})
	}
}

func TestFiredIsUnknownWhenTheNewAtCannotBeChecked(t *testing.T) {
	a := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	h := newTriggerHarness(t, workflow("p"), oneShotTrigger(a))
	h.reconcile(t)
	h.schedules.fire(a)
	got := h.reconcile(t)
	wantCondition(t, got, "Fired", metav1.ConditionTrue, "fired at "+a.UTC().Format(time.RFC3339))
	h.edit(t, got, func() {
		got.Spec.Sources = []v1alpha1.TriggerSource{atSource(a.Add(time.Hour))}
		got.Generation++
	})
	h.schedules.lastActionErr = errors.New("temporal down")
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); !errors.Is(err, h.schedules.lastActionErr) {
		t.Fatalf("err = %v, want the failed describe", err)
	}
	got = h.get(t)
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "")
	wantCondition(t, got, "Fired", metav1.ConditionUnknown, "not checked")
}

func TestUpgradeReplacesPositionalSchedules(t *testing.T) {
	at := time.Now().Add(time.Hour).Truncate(time.Second)
	trig := oneShotTrigger(at)
	trig.Spec.Sources = append(trig.Spec.Sources, v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{Cron: "*/10 * * * *", TimeZone: "Europe/Paris"}})
	trig.Spec.Input = nil
	trig.Finalizers = []string{finalizer}
	legacy := []string{"sched/ns/t/0", "sched/ns/t/1"}
	trig.Status.Schedules = legacy
	h := newTriggerHarness(t, workflow("p"), trig)
	h.schedules.stored[legacy[0]] = client.ScheduleOptions{ID: legacy[0], Spec: spec(ir.Schedule{At: at.UTC()})}
	h.schedules.stored[legacy[1]] = client.ScheduleOptions{ID: legacy[1], Spec: spec(tenMinutes)}
	h.schedules.createErr = errors.New("temporal down")
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); !errors.Is(err, h.schedules.createErr) {
		t.Fatalf("err = %v, want the failed create", err)
	}
	if len(h.schedules.stored) != 0 {
		t.Errorf("a positional schedule outlived its failed replacement, so both could fire: %v", h.schedules.stored)
	}
	h.schedules.createErr = nil
	got := h.reconcile(t)
	if want := []string{atID(at), tenMinutesID}; !slices.Equal(got.Status.Schedules, want) || len(h.schedules.stored) != 2 {
		t.Errorf("status.schedules = %v, stored = %v, want only %v", got.Status.Schedules, h.schedules.stored, want)
	}
	h.schedules.fire(at)
	if len(h.schedules.fired) != 1 {
		t.Errorf("at fired on %d schedules, want 1: %v", len(h.schedules.fired), h.schedules.fired)
	}
	wantCondition(t, h.reconcile(t), "Fired", metav1.ConditionTrue, "fired at "+at.UTC().Format(time.RFC3339))
}

// The API server keeps the fraction of an at that kubectl applies with one. Temporal fires
// it at the whole second, the only time a 7-field cron names, and that fire counts.
func TestAFractionalAtCountsTheFireAtItsWholeSecond(t *testing.T) {
	at := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	h := newTriggerHarness(t, workflow("p"), oneShotTrigger(at))
	h.reconcile(t)
	h.schedules.fired[atID(at)] = at
	read := h.get(t)
	read.Spec.Sources[1].Schedule.At = &metav1.Time{Time: at.Add(500 * time.Millisecond)}
	if err := h.reconcileFrom(read); err != nil {
		t.Fatal(err)
	}
	wantCondition(t, h.get(t), "Fired", metav1.ConditionTrue, "fired at "+at.UTC().Format(time.RFC3339))
}

// Temporal accepts a tick until the catch-up window ends, and records the action only once
// the start returns. A reconcile just after the window must wait for that start, not call
// the at missed and stop looking.
func TestAnAtStillStartingWhenItsWindowEndsIsNotMissed(t *testing.T) {
	at := time.Now().Add(-catchupWindow - time.Second).Truncate(time.Second)
	h := newTriggerHarness(t, workflow("p"), oneShotTrigger(at))
	h.reconcile(t)
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
	if err != nil {
		t.Fatal(err)
	}
	wantCondition(t, h.get(t), "Fired", metav1.ConditionFalse, "waiting for "+at.UTC().Format(time.RFC3339))
	if res.RequeueAfter <= 0 {
		t.Errorf("requeue after %v, want a recheck for the start in flight", res.RequeueAfter)
	}
	h.schedules.fired[atID(at)] = at
	wantCondition(t, h.reconcile(t), "Fired", metav1.ConditionTrue, "fired at "+at.UTC().Format(time.RFC3339))
}
