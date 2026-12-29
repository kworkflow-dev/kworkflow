//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/controller"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// TestScheduledTriggerStartsAPinnedRun drives the trigger reconciler against real
// Temporal Schedules, with the Kubernetes side faked: the schedule it creates fires a
// pinned run, overlap skip holds, a hand edit is reverted, and deleting the trigger
// deletes the schedule.
func TestScheduledTriggerStartsAPinnedRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	tc := dial(t)
	withFake(t, tc, func(int) []fakea2a.Stage { return nil })

	suffix := fmt.Sprint(time.Now().UnixNano())
	wf := &v1alpha1.Workflow{
		Namespace: "e2e", Name: "wf-" + suffix,
		Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"alice"}}},
			Steps:         []v1alpha1.Step{{Name: "ok", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "Nightly"}}},
		},
	}
	trig := &v1alpha1.WorkflowTrigger{
		Namespace: "e2e", Name: "nightly-" + suffix,
		Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: wf.Name},
			Sources:     []v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{Cron: "*/10 * * * *", TimeZone: "Europe/Paris"}}},
			Input:       map[string]string{"who": "${{ event.source }}"},
		},
	}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf, trig).WithStatusSubresource(wf, trig).Build()
	r := &controller.WorkflowTriggerReconciler{Client: kube, APIReader: kube, Schedules: controller.TemporalSchedules{ScheduleClient: tc.ScheduleClient()}}
	reconcile := func() {
		t.Helper()
		for range 3 {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(trig)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	key := ir.Schedule{Cron: "*/10 * * * *", TimeZone: "Europe/Paris"}.Key()
	handle := tc.ScheduleClient().GetHandle(ctx, "sched/e2e/"+trig.Name+"/"+key)
	t.Cleanup(func() { _ = handle.Delete(context.Background()) })
	describe := func() *client.ScheduleDescription {
		t.Helper()
		d, err := handle.Describe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	minuteStep := func(d *client.ScheduleDescription) int {
		t.Helper()
		if len(d.Schedule.Spec.Calendars) != 1 || len(d.Schedule.Spec.Calendars[0].Minute) != 1 {
			t.Fatalf("spec = %+v", d.Schedule.Spec)
		}
		return d.Schedule.Spec.Calendars[0].Minute[0].Step
	}

	reconcile()
	d := describe()
	if minuteStep(d) != 10 || d.Schedule.Spec.TimeZoneName != "Europe/Paris" || d.Schedule.State.Paused || d.Schedule.Policy.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP {
		t.Fatalf("created schedule = %+v %+v %+v", d.Schedule.Spec, d.Schedule.State, d.Schedule.Policy)
	}

	err := handle.Update(ctx, client.ScheduleUpdateOptions{DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
		s := in.Description.Schedule
		s.Spec = &client.ScheduleSpec{CronExpressions: []string{"*/5 * * * *"}, TimeZoneName: "Europe/Paris"}
		s.State.Paused = true
		return &client.ScheduleUpdate{Schedule: &s}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if d = describe(); minuteStep(d) != 5 || !d.Schedule.State.Paused {
		t.Fatalf("hand edit did not land: %+v %+v", d.Schedule.Spec, d.Schedule.State)
	}
	reconcile()
	if d = describe(); minuteStep(d) != 10 || d.Schedule.State.Paused {
		t.Errorf("drift was not reverted: %+v %+v", d.Schedule.Spec, d.Schedule.State)
	}

	if err := handle.Trigger(ctx, client.ScheduleTriggerOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "the run to start", func() bool { return len(describe().Info.RunningWorkflows) == 1 })
	runID := describe().Info.RunningWorkflows[0].WorkflowID
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), runID, "", "e2e cleanup") })
	if !strings.HasPrefix(runID, "run/e2e/"+trig.Name+"/sched"+key+"-") {
		t.Errorf("run id = %q", runID)
	}
	in := runInput(t, ctx, tc, runID)
	def, err := compiler.Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if in.Definition.Digest != def.Digest || in.Event["type"] != "schedule.tick" || in.Input["who"] != trig.Name || in.Initiator != "" {
		t.Errorf("run input = %+v", in)
	}

	if err := handle.Trigger(ctx, client.ScheduleTriggerOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "the overlapping tick to be skipped", func() bool { return describe().Info.NumActionsSkippedOverlap == 1 })
	if running := describe().Info.RunningWorkflows; len(running) != 1 {
		t.Errorf("overlap skip let a second run start: %v", running)
	}

	if err := kube.Delete(ctx, trig); err != nil {
		t.Fatal(err)
	}
	reconcile()
	_, err = handle.Describe(ctx)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); !ok {
		t.Errorf("schedule after trigger deletion: %v", err)
	}
}

// TestScheduleFiresThroughTheController runs the controller and worker binaries against a
// Kubernetes API server and real Temporal: the controller turns a trigger's schedule source
// into a Temporal Schedule in its namespace, a tick starts a run that the worker finishes,
// and deleting the trigger deletes the schedule before the trigger goes. It runs in a
// Temporal namespace of its own.
func TestScheduleFiresThroughTheController(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, "kw-e2e-controller-")
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "summary"}}
	})
	t.Cleanup(fake.Close)

	const name = "nightly"
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	trig := &v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
		WorkflowRef: v1alpha1.LocalRef{Name: name},
		// Once a year, so only the test's tick fires it.
		Sources: []v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{Cron: "0 0 1 1 *"}}},
	}}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			Output: map[string]string{"text": "${{ steps.summarize.output.text }}"},
			Steps:  []v1alpha1.Step{{Name: "summarize", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "summarizer"}, Message: "Summarize the night."}}},
		}},
		trig,
	)

	bin := buildBinary(t, t.TempDir())
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	controller := &process{t: t, bin: bin, name: "controller", log: filepath.Join(logs, "schedule-controller.log"), env: []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--leader-election-namespace", testNS}}
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "schedule-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", fake.URL}}
	for _, p := range []*process{controller, worker} {
		p.start()
		t.Cleanup(p.crash)
	}

	handle := tc.ScheduleClient().GetHandle(ctx, "sched/"+testNS+"/"+name+"/"+ir.Schedule{Cron: "0 0 1 1 *"}.Key())
	controller.waitFor(time.Minute, "the controller to create the schedule", func() bool {
		_, err := handle.Describe(ctx)
		return err == nil
	})
	if err := handle.Trigger(ctx, client.ScheduleTriggerOptions{}); err != nil {
		t.Fatal(err)
	}
	var run string
	waitFor(t, 30*time.Second, "the tick to start a run", func() bool {
		d, err := handle.Describe(ctx)
		if err != nil || len(d.Info.RecentActions) == 0 {
			return false
		}
		run = d.Info.RecentActions[0].StartWorkflowResult.WorkflowID
		return true
	})
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, run, "").Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if text, _ := result.Output["text"].(string); text != "summary" {
		t.Errorf("the scheduled run's result is %+v", result)
	}

	if err := kube.Delete(ctx, trig); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Minute, "the trigger to be gone", func() bool {
		return apierrors.IsNotFound(kube.Get(ctx, ctrlclient.ObjectKeyFromObject(trig), &v1alpha1.WorkflowTrigger{}))
	})
	_, err := handle.Describe(ctx)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); !ok {
		t.Errorf("the schedule after the trigger was deleted: %v", err)
	}
}

// TestOneShotScheduleFiresOnce drives the trigger reconciler on envtest against real
// Temporal Schedules: an at source fires one run, which reads its fire time as
// run.scheduledTime, and the trigger reports Fired=True until the at moves later. An at
// already past its catch-up window never fires, and the trigger reports it missed.
func TestOneShotScheduleFiresOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, _ := testCluster(t)
	tc := dial(t)
	withFake(t, tc, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "reminded"}}
	})

	suffix := fmt.Sprint(time.Now().UnixNano())
	wf := &v1alpha1.Workflow{
		Namespace: testNS, Name: "remind",
		Spec: v1alpha1.WorkflowSpec{
			Steps:  []v1alpha1.Step{{Name: "remind", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "assistant"}, Message: "Remind me."}}},
			Output: map[string]string{"window": "${{ string(run.scheduledTime - duration('30m')) }} to ${{ string(run.scheduledTime) }}"},
		},
	}
	oneShot := func(name string, at time.Time) *v1alpha1.WorkflowTrigger {
		return &v1alpha1.WorkflowTrigger{
			Namespace: testNS, Name: name + "-" + suffix,
			Spec: v1alpha1.WorkflowTriggerSpec{
				WorkflowRef: v1alpha1.LocalRef{Name: wf.Name},
				Sources:     []v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{At: &metav1.Time{Time: at}}}},
			},
		}
	}
	at := time.Now().Add(10 * time.Second).Truncate(time.Second).UTC()
	soon, past := oneShot("soon", at), oneShot("past", at.Add(-5*time.Minute))
	apply(t, ctx, kube, &corev1.Namespace{Name: testNS}, wf, soon, past)

	r := &controller.WorkflowTriggerReconciler{Client: kube, APIReader: kube, Schedules: controller.TemporalSchedules{ScheduleClient: tc.ScheduleClient()}}
	reconcile := func(trig *v1alpha1.WorkflowTrigger) *metav1.Condition {
		t.Helper()
		for range 3 {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(trig)}); err != nil {
				t.Fatal(err)
			}
		}
		var got v1alpha1.WorkflowTrigger
		if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(trig), &got); err != nil {
			t.Fatal(err)
		}
		return apimeta.FindStatusCondition(got.Status.Conditions, "Fired")
	}
	later := at.Add(time.Hour)
	handle := func(trig *v1alpha1.WorkflowTrigger, at time.Time) client.ScheduleHandle {
		return tc.ScheduleClient().GetHandle(context.Background(), "sched/"+testNS+"/"+trig.Name+"/"+ir.Schedule{At: at}.Key())
	}
	describe := func(trig *v1alpha1.WorkflowTrigger, at time.Time) *client.ScheduleDescription {
		t.Helper()
		d, err := handle(trig, at).Describe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for _, h := range []client.ScheduleHandle{handle(soon, at), handle(soon, later), handle(past, past.Spec.Sources[0].Schedule.At.Time)} {
		t.Cleanup(func() { _ = h.Delete(context.Background()) })
	}

	if fired := reconcile(soon); fired == nil || fired.Reason != "Waiting" {
		t.Fatalf("Fired before at = %+v", fired)
	}
	if next := describe(soon, at).Info.NextActionTimes; len(next) != 1 || !next[0].Equal(at) {
		t.Fatalf("next actions = %v, want only %v", next, at)
	}
	var run string
	waitFor(t, time.Minute, "the one-shot to fire", func() bool {
		if actions := describe(soon, at).Info.RecentActions; len(actions) > 0 {
			run = actions[0].StartWorkflowResult.WorkflowID
		}
		return run != ""
	})
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, run, "").Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if want := at.Add(-30*time.Minute).Format(time.RFC3339) + " to " + at.Format(time.RFC3339); result.Output["window"] != want {
		t.Errorf("window = %v, want %q", result.Output["window"], want)
	}
	recordHistory(t, ctx, tc, run, "scheduled_run_v1")
	if fired := reconcile(soon); fired == nil || fired.Status != metav1.ConditionTrue || fired.Message != "fired at "+at.Format(time.RFC3339) {
		t.Errorf("Fired after at = %+v", fired)
	}
	if d := describe(soon, at); d.Info.NumActions != 1 || len(d.Info.NextActionTimes) != 0 {
		t.Errorf("a one-shot fires once: %d actions, next %v", d.Info.NumActions, d.Info.NextActionTimes)
	}

	if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(soon), soon); err != nil {
		t.Fatal(err)
	}
	soon.Spec.Sources[0].Schedule.At = &metav1.Time{Time: later}
	if err := kube.Update(ctx, soon); err != nil {
		t.Fatal(err)
	}
	if fired := reconcile(soon); fired == nil || fired.Reason != "Waiting" || fired.Message != "waiting for "+later.Format(time.RFC3339) {
		t.Errorf("Fired after at moved later = %+v", fired)
	}
	if d := describe(soon, later); d.Info.NumActions != 0 || len(d.Info.NextActionTimes) != 1 || !d.Info.NextActionTimes[0].Equal(later) {
		t.Errorf("the moved at's schedule = %d actions, next %v, want only %v ahead", d.Info.NumActions, d.Info.NextActionTimes, later)
	}
	_, err := handle(soon, at).Describe(ctx)
	if _, ok := errors.AsType[*serviceerror.NotFound](err); !ok {
		t.Errorf("the schedule for the old at must be deleted: %v", err)
	}

	if fired := reconcile(past); fired == nil || fired.Reason != "Missed" {
		t.Errorf("Fired for a past at = %+v", fired)
	}
	if d := describe(past, past.Spec.Sources[0].Schedule.At.Time); d.Info.NumActions != 0 || len(d.Info.NextActionTimes) != 0 {
		t.Errorf("a past at must never fire: %d actions, next %v", d.Info.NumActions, d.Info.NextActionTimes)
	}
}

func TestFiredFollowsItsSourceAcrossAReorder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	tc := dial(t)
	withFake(t, tc, func(int) []fakea2a.Stage { return nil })

	suffix := fmt.Sprint(time.Now().UnixNano())
	wf := &v1alpha1.Workflow{
		Namespace: "e2e", Name: "wf-" + suffix,
		Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"alice"}}},
			Steps:         []v1alpha1.Step{{Name: "ok", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "Remind"}}},
		},
	}
	a := time.Now().Add(5 * time.Second).Truncate(time.Second).UTC()
	b := a.Add(2 * time.Second)
	source := func(at time.Time) v1alpha1.TriggerSource {
		return v1alpha1.TriggerSource{Schedule: &v1alpha1.ScheduleSource{At: &metav1.Time{Time: at}}}
	}
	trig := &v1alpha1.WorkflowTrigger{
		Namespace: "e2e", Name: "remind-" + suffix,
		Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: wf.Name},
			Sources:     []v1alpha1.TriggerSource{source(a), source(b)},
		},
	}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf, trig).WithStatusSubresource(wf, trig).Build()
	r := &controller.WorkflowTriggerReconciler{Client: kube, APIReader: kube, Schedules: controller.TemporalSchedules{ScheduleClient: tc.ScheduleClient()}}
	reconcile := func() *metav1.Condition {
		t.Helper()
		for range 3 {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(trig)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(trig), trig); err != nil {
			t.Fatal(err)
		}
		return apimeta.FindStatusCondition(trig.Status.Conditions, "Fired")
	}
	handle := func(at time.Time) client.ScheduleHandle {
		return tc.ScheduleClient().GetHandle(context.Background(), "sched/e2e/"+trig.Name+"/"+ir.Schedule{At: at}.Key())
	}
	for _, at := range []time.Time{a, b} {
		t.Cleanup(func() {
			if d, err := handle(at).Describe(context.Background()); err == nil {
				for _, action := range d.Info.RecentActions {
					_ = tc.TerminateWorkflow(context.Background(), action.StartWorkflowResult.WorkflowID, "", "e2e cleanup")
				}
			}
			_ = handle(at).Delete(context.Background())
		})
	}

	reconcile()
	waitFor(t, 30*time.Second, "both one-shots to fire", func() bool {
		for _, at := range []time.Time{a, b} {
			if d, err := handle(at).Describe(ctx); err != nil || len(d.Info.RecentActions) == 0 {
				return false
			}
		}
		return true
	})
	firedAt := func(at time.Time) string { return "fired at " + at.Format(time.RFC3339) }
	for _, edit := range []struct {
		sources []v1alpha1.TriggerSource
		message string
	}{
		{[]v1alpha1.TriggerSource{source(a), source(b)}, firedAt(a) + "; " + firedAt(b)},
		{[]v1alpha1.TriggerSource{source(b), source(a)}, firedAt(b) + "; " + firedAt(a)},
		{[]v1alpha1.TriggerSource{source(a)}, firedAt(a)},
	} {
		trig.Spec.Sources = edit.sources
		if err := kube.Update(ctx, trig); err != nil {
			t.Fatal(err)
		}
		if fired := reconcile(); fired == nil || fired.Status != metav1.ConditionTrue || fired.Message != edit.message {
			t.Errorf("Fired = %+v, want True with %q", fired, edit.message)
		}
	}
}
