package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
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

func reconcileTrigger(t *testing.T, mapped []string, trig *v1alpha1.WorkflowTrigger, objects ...client.Object) *v1alpha1.WorkflowTrigger {
	t.Helper()
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(append(objects, trig)...).WithStatusSubresource(trig).Build()
	key := client.ObjectKeyFromObject(trig)
	if _, err := (&WorkflowTriggerReconciler{Client: kube, APIReader: kube, MappedSystems: mapped}).Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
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
		want   string
	}{
		{"github webhook, no github accounts", github, []string{"kubernetes"}, `"src" (github webhook, no github accounts)`},
		{"github webhook, github accounts", github, []string{"github"}, ""},
		{"github webhook, github IDs", github, []string{"githubID"}, ""},
		{"direct with Kubernetes identities only, no kubernetes accounts", kube, []string{"github"}, `"src" (direct, no kubernetes accounts)`},
		{"direct with Kubernetes identities only, kubernetes accounts", kube, []string{"kubernetes"}, ""},
		{"direct with shared tokens", shared, []string{"github", "kubernetes"}, `"src" (direct, shared token)`},
		{"genericHMAC webhook", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGenericHMAC, SecretRef: secret}}, nil, `"src" (genericHMAC webhook)`},
		{"nats", v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{URL: "nats://n:4222", Stream: "s", Consumer: "c"}}, nil, `"src" (nats)`},
		{"kafka", v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: []string{"k:9092"}, Topic: "t", Group: "g"}}, nil, `"src" (kafka)`},
		{"alertmanager with shared tokens", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileAlertmanager, SecretRef: secret}}, nil, `"src" (alertmanager webhook)`},
		{"alertmanager with Kubernetes identities only", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileAlertmanager}}, []string{"kubernetes"}, `"src" (alertmanager webhook)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := reconcileTrigger(t, tt.mapped, trigger(""), excludingWorkflow(), namedSource("src", tt.spec))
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
	got := reconcileTrigger(t, []string{"kubernetes"}, trig, excludingWorkflow(),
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

func TestSeparationOfDutiesNeedsAPolicyThatExcludesTheInitiator(t *testing.T) {
	gh := namedSource("src", v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: secret}})
	stale := trigger("")
	stale.Status.Conditions = []metav1.Condition{{Type: unenforced, Status: metav1.ConditionTrue, Reason: "InitiatorUnmapped", LastTransitionTime: metav1.Now()}}
	got := reconcileTrigger(t, nil, stale, workflow("p"), gh)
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
