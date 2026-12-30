package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

const unenforced = "SeparationOfDutiesUnenforced"

func excludingWorkflow() *v1alpha1.Workflow {
	wf := workflow("p")
	wf.Spec.HumanPolicies["p"] = v1alpha1.HumanPolicy{Users: []string{"a"}, SeparationOfDuties: v1alpha1.SeparationExcludeInitiator}
	return wf
}

func namedSource(name string, spec v1alpha1.EventSourceSpec) *v1alpha1.EventSource {
	return &v1alpha1.EventSource{Namespace: "ns", Name: name, Spec: spec}
}

var secret = &v1alpha1.SecretRef{Name: "s", Keys: []string{"k"}}

// records are Person records that hold a GitHub ID or not, or that have no answer.
type records struct {
	holds bool
	err   error
	calls chan func() error
}

// noRecords is what a running controller has while there is no Person record.
func noRecords() *records { return &records{calls: make(chan func() error, 1)} }

func (p *records) Holds(_ context.Context, system v1alpha1.AccountSystem) (bool, error) {
	return p.holds && system == v1alpha1.AccountGitHub, p.err
}

func (p *records) Follow(_ context.Context, do func() error) { p.calls <- do }

func reconcileTrigger(t *testing.T, r *WorkflowTriggerReconciler, trig *v1alpha1.WorkflowTrigger, objects ...client.Object) *v1alpha1.WorkflowTrigger {
	t.Helper()
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(append(objects, trig)...).WithStatusSubresource(trig).Build()
	key := client.ObjectKeyFromObject(trig)
	r.Client, r.APIReader = kube, kube
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var got v1alpha1.WorkflowTrigger
	if err := kube.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	return &got
}

func TestSeparationOfDutiesUnenforcedForInitiatorsTheInboxCantMap(t *testing.T) {
	github := v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: secret}}
	kube := v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}}
	shared := v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{SecretRef: secret}}
	tests := []struct {
		name   string
		spec   v1alpha1.EventSourceSpec
		mapped []string
		people personRecords
		want   string
	}{
		{"github webhook, no github accounts", github, []string{"kubernetes"}, &records{}, `"src" (github webhook, no github accounts)`},
		{"github webhook, github accounts", github, []string{"github"}, &records{}, ""},
		{"github webhook, github IDs", github, []string{"githubID"}, &records{}, ""},
		{"github webhook, a record with a GitHub ID", github, nil, &records{holds: true}, ""},
		{"github webhook, no record with a GitHub ID", github, nil, &records{}, `"src" (github webhook, no github accounts)`},
		{"direct with Kubernetes identities only, a record with a GitHub ID", kube, nil, &records{holds: true}, `"src" (direct, no kubernetes accounts)`},
		{"direct with Kubernetes identities only, no kubernetes accounts", kube, []string{"github"}, &records{}, `"src" (direct, no kubernetes accounts)`},
		{"direct with Kubernetes identities only, kubernetes accounts", kube, []string{"kubernetes"}, &records{}, ""},
		{"direct with shared tokens", shared, []string{"github", "kubernetes"}, &records{}, `"src" (direct, shared token)`},
		{"genericHMAC webhook", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGenericHMAC, SecretRef: secret}}, nil, &records{}, `"src" (genericHMAC webhook)`},
		{"nats", v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{URL: "nats://n:4222", Stream: "s", Consumer: "c"}}, nil, &records{}, `"src" (nats)`},
		{"kafka", v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: []string{"k:9092"}, Topic: "t", Group: "g"}}, nil, &records{}, `"src" (kafka)`},
		{"alertmanager with shared tokens", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileAlertmanager, SecretRef: secret}}, nil, &records{}, `"src" (alertmanager webhook)`},
		{"alertmanager with Kubernetes identities only", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileAlertmanager}}, []string{"kubernetes"}, &records{}, `"src" (alertmanager webhook)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := reconcileTrigger(t, &WorkflowTriggerReconciler{MappedSystems: tt.mapped, People: tt.people}, trigger(""), excludingWorkflow(), namedSource("src", tt.spec))
			cond := meta.FindStatusCondition(got.Status.Conditions, unenforced)
			if tt.want == "" {
				if cond != nil {
					t.Errorf("%s = %+v, want none", unenforced, cond)
				}
				return
			}
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.ObservedGeneration != 2 ||
				!strings.Contains(cond.Message, `"p"`) || !strings.Contains(cond.Message, tt.want) {
				t.Errorf("%s = %+v, want True naming policy \"p\" and %s", unenforced, cond, tt.want)
			}
			if compiled := meta.FindStatusCondition(got.Status.Conditions, "Compiled"); compiled == nil || compiled.Status != metav1.ConditionTrue {
				t.Errorf("the warning must leave Compiled alone: %+v", compiled)
			}
		})
	}
}

func TestSeparationOfDutiesUnenforcedNamesOnlyTheSourcesTheInboxCantMap(t *testing.T) {
	trig := trigger("")
	trig.Spec.Sources = []v1alpha1.TriggerSource{
		{EventSourceRef: &v1alpha1.LocalRef{Name: "gh"}},
		{EventSourceRef: &v1alpha1.LocalRef{Name: "kube"}},
		{EventSourceRef: &v1alpha1.LocalRef{Name: "missing"}},
		{EventSourceRef: &v1alpha1.LocalRef{Name: "bus"}},
	}
	got := reconcileTrigger(t, &WorkflowTriggerReconciler{MappedSystems: []string{"kubernetes"}, People: &records{}}, trig, excludingWorkflow(),
		namedSource("gh", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: secret}}),
		namedSource("kube", v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}}),
		namedSource("bus", v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{URL: "nats://n:4222", Stream: "s", Consumer: "c"}}),
	)
	cond := meta.FindStatusCondition(got.Status.Conditions, unenforced)
	if cond == nil {
		t.Fatalf("no %s condition", unenforced)
	}
	want := `human tasks under policy "p" fail for runs from "gh" (github webhook, no github accounts), "bus" (nats): excludeInitiator is set, and the inbox can't map these sources' initiators to its people`
	if cond.Message != want {
		t.Errorf("message = %q\nwant %q", cond.Message, want)
	}
}

// While the records have no answer, a trigger keeps the condition it has, so a controller that
// starts neither warns of what the records solve nor takes back a warning. A source that needs
// no record is reported all the same.
func TestRecordsWithoutAnAnswerLeaveTheConditionAlone(t *testing.T) {
	gh := namedSource("src", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: secret}})
	unknown := &records{err: errors.New("not listed")}
	marked := trigger("")
	marked.Status.Conditions = []metav1.Condition{{Type: unenforced, Status: metav1.ConditionTrue, Reason: "InitiatorUnmapped", Message: "before", LastTransitionTime: metav1.Now()}}
	got := reconcileTrigger(t, &WorkflowTriggerReconciler{People: unknown}, marked, excludingWorkflow(), gh)
	if cond := meta.FindStatusCondition(got.Status.Conditions, unenforced); cond == nil || cond.Message != "before" {
		t.Errorf("%s = %+v, want the condition from before", unenforced, cond)
	}
	got = reconcileTrigger(t, &WorkflowTriggerReconciler{People: unknown}, trigger(""), excludingWorkflow(), gh)
	if cond := meta.FindStatusCondition(got.Status.Conditions, unenforced); cond != nil {
		t.Errorf("%s = %+v, want none", unenforced, cond)
	}
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "compiled")
	bus := namedSource("src", v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{URL: "nats://n:4222", Stream: "s", Consumer: "c"}})
	got = reconcileTrigger(t, &WorkflowTriggerReconciler{People: unknown}, trigger(""), excludingWorkflow(), bus)
	wantCondition(t, got, unenforced, metav1.ConditionTrue, `"src" (nats)`)

	// With two sources, the message from before stays whole until the records answer.
	gh.Name, bus.Name = "gh", "bus"
	for _, names := range [][]string{{"gh", "bus"}, {"bus", "gh"}} {
		trig := trigger("")
		trig.Spec.Sources = nil
		for _, name := range names {
			trig.Spec.Sources = append(trig.Spec.Sources, v1alpha1.TriggerSource{EventSourceRef: &v1alpha1.LocalRef{Name: name}})
		}
		trig.Status.Conditions = marked.Status.Conditions
		got = reconcileTrigger(t, &WorkflowTriggerReconciler{People: unknown}, trig.DeepCopy(), excludingWorkflow(), gh.DeepCopy(), bus.DeepCopy())
		wantCondition(t, got, unenforced, metav1.ConditionTrue, "before")
		got = reconcileTrigger(t, &WorkflowTriggerReconciler{People: &records{}}, trig.DeepCopy(), excludingWorkflow(), gh.DeepCopy(), bus.DeepCopy())
		wantCondition(t, got, unenforced, metav1.ConditionTrue, `"gh" (github webhook, no github accounts)`)
		wantCondition(t, got, unenforced, metav1.ConditionTrue, `"bus" (nats)`)
	}
}

// Every trigger is checked when the records answer otherwise than before, or than a reconcile heard
// in between, and none for any other change of a record. A list of the triggers that fails is tried
// again.
func TestOnlyAnotherAnswerRechecksTheTriggers(t *testing.T) {
	other := trigger("")
	other.Namespace = "other"
	unlisted := errors.New("not listed")
	p := noRecords()
	failing := false
	kube := interceptor.NewClient(fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(trigger(""), other).Build(), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if failing {
				return errors.New("no list")
			}
			return c.List(ctx, list, opts...)
		}})
	r := &WorkflowTriggerReconciler{People: p, Client: kube}
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()
	if err := r.followRecords(t.Context(), queue); err != nil {
		t.Fatal(err)
	}
	changed := <-p.calls
	for _, step := range []struct {
		name string
		// heard is what a reconcile hears before the records say holds, or nil when none asks.
		heard   *records
		holds   bool
		failing bool
		want    int
		again   bool
	}{
		{"no record, and nobody asked", nil, false, false, 0, false},
		{"a reconcile heard nothing", &records{err: unlisted}, false, false, 2, false},
		{"no other answer", &records{}, false, false, 0, false},
		{"a record comes", nil, true, false, 2, false},
		{"another change", &records{holds: true}, true, false, 0, false},
		{"the record goes, and the list fails", nil, false, true, 0, true},
		{"the list works again", nil, false, false, 2, false},
		{"a record comes and goes, and a reconcile saw it", &records{holds: true}, false, false, 2, false},
		{"nothing is left to check", nil, false, false, 0, false},
	} {
		if step.heard != nil {
			p.holds, p.err = step.heard.holds, step.heard.err
			_, _ = r.maps(t.Context(), engine.SystemGitHub)
		}
		p.holds, p.err, failing = step.holds, nil, step.failing
		if err := changed(); (err != nil) != step.again {
			t.Errorf("%s: err = %v, want a retry %t", step.name, err, step.again)
		}
		if queue.Len() != step.want {
			t.Errorf("%s: %d triggers are checked, want %d", step.name, queue.Len(), step.want)
		}
		for queue.Len() > 0 {
			req, _ := queue.Get()
			queue.Done(req)
		}
	}
}

func TestSeparationOfDutiesNeedsAPolicyThatExcludesTheInitiator(t *testing.T) {
	gh := namedSource("src", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: secret}})
	stale := trigger("")
	stale.Status.Conditions = []metav1.Condition{{Type: unenforced, Status: metav1.ConditionTrue, Reason: "InitiatorUnmapped", LastTransitionTime: metav1.Now()}}
	got := reconcileTrigger(t, &WorkflowTriggerReconciler{People: &records{}}, stale, workflow("p"), gh)
	if cond := meta.FindStatusCondition(got.Status.Conditions, unenforced); cond != nil {
		t.Errorf("a workflow with no excludeInitiator policy has nothing to enforce: %+v", cond)
	}
}

func TestAnEventSourceEditRechecksTheTriggersThatNameIt(t *testing.T) {
	other := trigger("")
	other.Name = "other"
	other.Spec.Sources = []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "jira"}}}
	ticks := trigger("")
	ticks.Name = "ticks"
	ticks.Spec.Sources = []v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{Cron: "0 9 * * *"}}}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(trigger(""), other, ticks).Build()
	r := &WorkflowTriggerReconciler{Client: kube}
	reqs := r.triggersOfSource(context.Background(), namedSource("src", v1alpha1.EventSourceSpec{}))
	if len(reqs) != 1 || reqs[0].Name != "t" {
		t.Errorf("requests = %v", reqs)
	}
}

func TestAFailedSeparationCheckNeverHoldsBackScheduling(t *testing.T) {
	h := newTriggerHarness(t, excludingWorkflow(), scheduledTrigger("*/10 * * * *"))
	trig := h.reconcile(t)
	meta.SetStatusCondition(&trig.Status.Conditions, metav1.Condition{Type: unenforced, Status: metav1.ConditionTrue, Reason: "InitiatorUnmapped"})
	if err := h.kube.Status().Update(context.Background(), trig); err != nil {
		t.Fatal(err)
	}
	h.r.Client = interceptor.NewClient(h.kube, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*v1alpha1.Workflow); ok {
			return errors.New("forbidden")
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	got := h.reconcile(t)
	wantCondition(t, got, "Compiled", metav1.ConditionTrue, "compiled")
	wantCondition(t, got, "Scheduled", metav1.ConditionTrue, "1 schedules")
	wantCondition(t, got, unenforced, metav1.ConditionTrue, "")
	if h.schedules.count("pause") != 0 {
		t.Errorf("the failed check paused the schedule (calls %v)", h.schedules.calls)
	}
}
