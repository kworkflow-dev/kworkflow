//go:build e2e

package e2e

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/controller"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

func TestSeparationOfDutiesUnenforcedFollowsTheSourceAndPolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: v1alpha1.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	if err != nil {
		t.Fatal(err)
	}
	g, watching := errgroup.WithContext(ctx)
	persons, err := people.Watch(watching, g, cfg, testNS, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := (&controller.WorkflowTriggerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), MappedSystems: []string{"kubernetes"}, People: persons}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	go func() { _ = mgr.Start(ctx) }()

	src := &v1alpha1.EventSource{Namespace: testNS, Name: "gh", Spec: v1alpha1.EventSourceSpec{
		Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: "gh", Keys: []string{"k"}}},
	}}
	wf := &v1alpha1.Workflow{Namespace: testNS, Name: "review", Spec: v1alpha1.WorkflowSpec{
		HumanPolicies: map[string]v1alpha1.HumanPolicy{"reviewers": {Users: []string{"alice@example.com"}, SeparationOfDuties: v1alpha1.SeparationExcludeInitiator}},
		Steps:         []v1alpha1.Step{{Name: "approve", Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "Merge?"}}},
	}}
	trig := &v1alpha1.WorkflowTrigger{Namespace: testNS, Name: "on-pr", Spec: v1alpha1.WorkflowTriggerSpec{
		WorkflowRef: v1alpha1.LocalRef{Name: wf.Name},
		Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: src.Name}}},
	}}
	apply(t, ctx, kube, &corev1.Namespace{Name: testNS}, src, wf, trig)

	conditions := func() []metav1.Condition {
		var got v1alpha1.WorkflowTrigger
		if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(trig), &got); err != nil {
			t.Fatal(err)
		}
		return got.Status.Conditions
	}
	unenforced := func() *metav1.Condition {
		return apimeta.FindStatusCondition(conditions(), "SeparationOfDutiesUnenforced")
	}
	edit := func(obj ctrlclient.Object, mutate func()) {
		t.Helper()
		if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(obj), obj); err != nil {
			t.Fatal(err)
		}
		mutate()
		if err := kube.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, time.Minute, "SeparationOfDutiesUnenforced on a github source", func() bool { return unenforced() != nil })
	if c := unenforced(); c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, `"gh" (github webhook, no github accounts)`) || !strings.Contains(c.Message, `policy "reviewers"`) {
		t.Errorf("SeparationOfDutiesUnenforced = %+v", c)
	}
	if !apimeta.IsStatusConditionTrue(conditions(), "Compiled") {
		t.Errorf("the warning must leave Compiled True: %+v", conditions())
	}

	alice := &v1alpha1.Person{Namespace: testNS, Name: "alice", Spec: v1alpha1.PersonSpec{User: "alice", Accounts: []v1alpha1.Account{{System: v1alpha1.AccountGitHub, ID: "42"}}}}
	apply(t, ctx, kube, alice)
	waitFor(t, time.Minute, "the condition to clear once a record lists a GitHub ID", func() bool { return unenforced() == nil })
	if err := kube.Delete(ctx, alice); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Minute, "the condition to return once the record is gone", func() bool { return unenforced() != nil })

	edit(src, func() { src.Spec = v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}} })
	waitFor(t, time.Minute, "the condition to clear once the source takes Kubernetes identities, which the inbox maps", func() bool { return unenforced() == nil })

	edit(src, func() {
		src.Spec = v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: "gh", Keys: []string{"k"}}}}
	})
	waitFor(t, time.Minute, "the condition to return for shared tokens", func() bool { return unenforced() != nil })

	edit(wf, func() {
		wf.Spec.HumanPolicies["reviewers"] = v1alpha1.HumanPolicy{Users: []string{"alice@example.com"}}
	})
	waitFor(t, time.Minute, "the condition to clear once no policy excludes the initiator", func() bool { return unenforced() == nil })
}
