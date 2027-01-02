package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

// reconcileWorkflow reconciles wf once beside objects and returns it as stored.
func reconcileWorkflow(t *testing.T, wf *v1alpha1.Workflow, objects ...client.Object) v1alpha1.Workflow {
	t.Helper()
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(append(objects, wf)...).WithStatusSubresource(wf).Build()
	key := client.ObjectKeyFromObject(wf)
	if _, err := (&WorkflowReconciler{Client: kube}).Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var got v1alpha1.Workflow
	if err := kube.Get(t.Context(), key, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func workflow(policy string) *v1alpha1.Workflow {
	return &v1alpha1.Workflow{
		Namespace: "ns", Name: "wf", Generation: 3,
		Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"a"}}},
			Steps:         []v1alpha1.Step{{Name: "s", Approval: &v1alpha1.ApprovalStep{Policy: policy, Title: "T"}}},
		},
	}
}

func trigger(filter string) *v1alpha1.WorkflowTrigger {
	return &v1alpha1.WorkflowTrigger{
		Namespace: "ns", Name: "t", Generation: 2,
		Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: "wf"},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "src"}}},
			Filter:      filter,
		},
	}
}

func TestValidWorkflowPublishesItsRevision(t *testing.T) {
	got := reconcileWorkflow(t, workflow("p"))
	if !strings.HasPrefix(got.Status.LatestRevision, "sha256:") {
		t.Errorf("revision = %q", got.Status.LatestRevision)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, "Compiled")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.ObservedGeneration != 3 {
		t.Errorf("condition = %+v", cond)
	}
}

func TestInvalidWorkflowReportsWhy(t *testing.T) {
	bad := workflow("missing")
	bad.Status.LatestRevision = "sha256:stale"
	got := reconcileWorkflow(t, bad)
	if got.Status.LatestRevision != "" {
		t.Errorf("a broken workflow must not keep a revision: %q", got.Status.LatestRevision)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, "Compiled")
	if cond == nil || cond.Status != metav1.ConditionFalse || !strings.Contains(cond.Message, "unknown policy") {
		t.Errorf("condition = %+v", cond)
	}
}

func waitingWorkflow() *v1alpha1.Workflow {
	wf := workflow("p")
	wf.Spec.Steps = append(wf.Spec.Steps, v1alpha1.Step{Name: "ci", WaitEvent: &v1alpha1.WaitEventStep{
		SourceRef:   v1alpha1.LocalRef{Name: "github"},
		Correlation: v1alpha1.WaitCorrelation{Key: "commit", Value: "${{ input.sha }}"},
	}})
	return wf
}

// waitingInForEach waits in a forEach body, once per commit.
func waitingInForEach() *v1alpha1.Workflow {
	wf := waitingWorkflow()
	ci := wf.Spec.Steps[1].LeafStep
	ci.WaitEvent.Correlation.Value = "${{ item }}"
	wf.Spec.Steps[1] = v1alpha1.Step{Name: "each", ForEach: &v1alpha1.ForEachStep{Items: "${{ input.shas }}", Steps: []v1alpha1.LeafStep{ci}}}
	return wf
}

// waitingInStage waits in a stage.
func waitingInStage() *v1alpha1.Workflow {
	wf := waitingWorkflow()
	ci := wf.Spec.Steps[1]
	wf.Spec.Steps, wf.Spec.Start = nil, "ci"
	wf.Spec.Stages = map[string]v1alpha1.Stage{"ci": {LeafBody: ci.LeafBody, Next: []v1alpha1.Transition{{To: "end"}}}}
	return wf
}

func source(keys map[string]string) *v1alpha1.EventSource {
	src := &v1alpha1.EventSource{Namespace: "ns", Name: "github", Spec: v1alpha1.EventSourceSpec{
		Webhook: &v1alpha1.WebhookSource{Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: "s", Keys: []string{"k"}}},
	}}
	if keys != nil {
		src.Spec.Correlation = &v1alpha1.Correlation{Keys: keys}
	}
	return src
}

func TestAWaitNeedsItsSourceAndKey(t *testing.T) {
	tests := []struct {
		name    string
		objects []client.Object
		want    string
	}{
		{"source and key exist", []client.Object{source(map[string]string{"commit": "${{ event.subject }}"})}, ""},
		{"no source", nil, `step "ci": EventSource "github" does not exist`},
		{"source without correlation", []client.Object{source(nil)}, `EventSource "github" has no correlation key "commit"`},
		{"source without the key", []client.Object{source(map[string]string{"pr": "${{ event.subject }}"})}, `has no correlation key "commit"`},
		{"key does not compile", []client.Object{source(map[string]string{"commit": "${{ input.sha }}"})}, `step "ci": EventSource "github": keys.commit: `},
		{"only a sibling key fails", []client.Object{source(map[string]string{"commit": "${{ event.subject }}", "pr": "${{ input.pr }}"})}, ""},
	}
	for _, tt := range tests {
		for kind, waiting := range map[string]func() *v1alpha1.Workflow{"step": waitingWorkflow, "forEach": waitingInForEach, "stage": waitingInStage} {
			t.Run(tt.name+" in a "+kind, func(t *testing.T) {
				got := reconcileWorkflow(t, waiting(), tt.objects...)
				cond := meta.FindStatusCondition(got.Status.Conditions, "Compiled")
				switch {
				case tt.want == "" && (cond.Status != metav1.ConditionTrue || got.Status.LatestRevision == ""):
					t.Errorf("condition = %+v, revision %q", cond, got.Status.LatestRevision)
				case tt.want != "" && (cond.Status != metav1.ConditionFalse || !strings.Contains(cond.Message, tt.want) || got.Status.LatestRevision != ""):
					t.Errorf("condition = %+v, revision %q, want a message containing %q", cond, got.Status.LatestRevision, tt.want)
				}
			})
		}
	}
}

func TestAnEventSourceEditRecompilesTheWorkflowsThatWaitOnIt(t *testing.T) {
	other := workflow("p")
	other.Name = "no-wait"
	each := waitingInForEach()
	each.Name = "each"
	stage := waitingInStage()
	stage.Name = "stage"
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(waitingWorkflow(), other, each, stage).Build()
	r := &WorkflowReconciler{Client: kube}
	reqs := r.waitersOf(t.Context(), source(nil))
	if len(reqs) != 3 || reqs[0].Name != "each" || reqs[1].Name != "stage" || reqs[2].Name != "wf" {
		t.Errorf("requests = %v", reqs)
	}
	unrelated := source(nil)
	unrelated.Name = "jira"
	if reqs := r.waitersOf(t.Context(), unrelated); len(reqs) != 0 {
		t.Errorf("requests = %v", reqs)
	}
}

// calling calls the Workflow target in a step.
func calling(name, target string) *v1alpha1.Workflow {
	return &v1alpha1.Workflow{Namespace: "ns", Name: name, Generation: 3, Spec: v1alpha1.WorkflowSpec{Steps: []v1alpha1.Step{
		{Name: "call", Workflow: &v1alpha1.WorkflowStep{WorkflowRef: v1alpha1.LocalRef{Name: target}}},
	}}}
}

func calledBy(callers ...string) *v1alpha1.Workflow {
	wf := workflow("p")
	wf.Name, wf.Spec.AllowedStarters = "change", &v1alpha1.Starters{Workflows: callers}
	return wf
}

func TestACallThatWouldFailIsReported(t *testing.T) {
	const missing, unlisted = `step "call": Workflow "change" does not exist`, `step "call": Workflow "change" does not list "wave" in allowedStarters.workflows`
	inForEach, inStage, twice := calling("wave", "change"), calling("wave", "change"), calling("wave", "chnage")
	call := inForEach.Spec.Steps[0].LeafStep
	inForEach.Spec.Steps = []v1alpha1.Step{{Name: "each", ForEach: &v1alpha1.ForEachStep{Items: "${{ input.prs }}", Steps: []v1alpha1.LeafStep{call}}}}
	inStage.Spec.Start, inStage.Spec.Steps = "call", nil
	inStage.Spec.Stages = map[string]v1alpha1.Stage{"call": {LeafBody: call.LeafBody, Next: []v1alpha1.Transition{{To: "end"}}}}
	twice.Spec.Steps = append(twice.Spec.Steps, calling("wave", "change").Spec.Steps[0])
	twice.Spec.Steps[1].Name = "again"
	many := calling("wave", "change")
	for i := range 11 {
		many.Spec.Steps = append(many.Spec.Steps, many.Spec.Steps[0])
		many.Spec.Steps[i+1].Name = fmt.Sprintf("call-%d", i)
	}
	wantMany := unlisted
	for i := range 9 {
		wantMany += "\n" + strings.Replace(unlisted, `"call"`, fmt.Sprintf(`"call-%d"`, i), 1)
	}
	elsewhere, closed, broken := calledBy("wave"), calledBy(), calledBy("other")
	elsewhere.Namespace, closed.Spec.AllowedStarters = "other", nil
	typo, declares := calling("wave", "change"), calledBy("wave")
	typo.Spec.Steps[0].Workflow.Input = map[string]string{"breef": "${{ input.brief }}"}
	declares.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "brief"}}
	broken.Spec.AllowedStarters.Users, broken.Spec.AllowedStarters.Agents = []string{"wave"}, []string{"wave"}
	for name, tt := range map[string]struct {
		caller, target *v1alpha1.Workflow
		want           string
	}{
		"listed":                 {calling("wave", "change"), calledBy("other", "wave"), ""},
		"in another namespace":   {calling("wave", "change"), elsewhere, missing},
		"no allowedStarters":     {calling("wave", "change"), closed, unlisted},
		"only in other lists":    {calling("wave", "change"), broken, unlisted},
		"in a forEach":           {inForEach, calledBy("other"), unlisted},
		"in a stage":             {inStage, calledBy("other"), unlisted},
		"two calls that fail":    {twice, calledBy("other"), `step "call": Workflow "chnage" does not exist` + "\n" + `step "again": Workflow "change" does not list "wave" in allowedStarters.workflows`},
		"twelve calls that fail": {many, calledBy("other"), wantMany + "\nand 2 more"},
		"a caller with no call":  {workflow("p"), calledBy(), ""},
		"a misspelled input":     {typo, declares, `step "call": input for workflow "change": the input "brief" is missing; there is no input "breef", only brief`},
	} {
		t.Run(name, func(t *testing.T) {
			// What an earlier reconcile left must go when the calls are fine.
			tt.caller.Status.Conditions = []metav1.Condition{{Type: "CallsBlocked", Status: metav1.ConditionTrue, Reason: "NotCallable", Message: "stale"}}
			got := reconcileWorkflow(t, tt.caller, tt.target)
			if !meta.IsStatusConditionTrue(got.Status.Conditions, "Compiled") || got.Status.LatestRevision == "" {
				t.Errorf("a call that would fail must not fail the compile: %+v", got.Status)
			}
			cond := meta.FindStatusCondition(got.Status.Conditions, "CallsBlocked")
			switch {
			case tt.want == "" && cond != nil:
				t.Errorf("condition = %+v, want none", cond)
			case tt.want != "" && (cond == nil || cond.Status != metav1.ConditionTrue || cond.Message != tt.want || cond.ObservedGeneration != 3):
				t.Errorf("condition = %+v, want %q", cond, tt.want)
			}
		})
	}
}

// The API server refuses a status with a longer message, and then no condition shows.
func TestALongConditionIsCut(t *testing.T) {
	_, kube := startAPIServer(t)
	target, wave := calledBy("wave"), calling("wave", "change")
	for i := range 50 {
		target.Spec.Inputs = append(target.Spec.Inputs, v1alpha1.WorkflowInput{Name: fmt.Sprintf("%s%02d", strings.Repeat("a", 61), i)})
	}
	for i := range 9 {
		wave.Spec.Steps = append(wave.Spec.Steps, wave.Spec.Steps[0])
		wave.Spec.Steps[i+1].Name = fmt.Sprintf("call%d", i)
	}
	for _, wf := range []*v1alpha1.Workflow{target, wave} {
		if err := kube.Create(t.Context(), wf); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := (&WorkflowReconciler{Client: kube}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(wave)}); err != nil {
		t.Fatal(err)
	}
	if err := kube.Get(t.Context(), client.ObjectKeyFromObject(wave), wave); err != nil {
		t.Fatal(err)
	}
	blocked := meta.FindStatusCondition(wave.Status.Conditions, "CallsBlocked")
	if !meta.IsStatusConditionTrue(wave.Status.Conditions, "Compiled") || blocked == nil || len(blocked.Message) != maxMessage {
		t.Errorf("the conditions are %.300v, want Compiled and a CallsBlocked of %d bytes", wave.Status.Conditions, maxMessage)
	}
}

// Under a running manager, a caller applied before the Workflow it calls gets a condition that
// follows the called Workflow.
func TestACalledWorkflowsEditReachesItsCallers(t *testing.T) {
	cfg, kube := startAPIServer(t)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: v1alpha1.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Controller: ctrlconfig.Controller{SkipNameValidation: new(true)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := (&WorkflowReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	blocked := func(want string) {
		t.Helper()
		waitFor(t, "CallsBlocked "+cmp.Or(want, "to go"), func() bool {
			var wf v1alpha1.Workflow
			if err := kube.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "wave"}, &wf); err != nil {
				t.Fatal(err)
			}
			cond := meta.FindStatusCondition(wf.Status.Conditions, "CallsBlocked")
			return meta.IsStatusConditionTrue(wf.Status.Conditions, "Compiled") &&
				(want == "") == (cond == nil) && (cond == nil || strings.HasSuffix(cond.Message, want))
		})
	}
	target := calledBy("other")
	for _, step := range []struct {
		do   func() error
		want string
	}{
		{func() error { return kube.Create(t.Context(), calling("wave", "change")) }, "does not exist"},
		{func() error { return kube.Create(t.Context(), target) }, `does not list "wave" in allowedStarters.workflows`},
		{func() error {
			old := target.DeepCopy()
			target.Spec.AllowedStarters.Workflows = []string{"other", "wave"}
			return kube.Patch(t.Context(), target, client.MergeFrom(old))
		}, ""},
		{func() error { return kube.Delete(t.Context(), target) }, "does not exist"},
	} {
		if err := step.do(); err != nil {
			t.Fatal(err)
		}
		blocked(step.want)
	}
}

func TestTriggerCompiledCondition(t *testing.T) {
	h := newTriggerHarness(t, workflow("p"), trigger("event.type == 'x'"))
	ok := h.reconcile(t)
	cond := meta.FindStatusCondition(ok.Status.Conditions, "Compiled")
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.ObservedGeneration != 2 {
		t.Errorf("condition = %+v", cond)
	}
	if meta.FindStatusCondition(ok.Status.Conditions, "Scheduled") != nil {
		t.Error("an event-only trigger has no Scheduled condition")
	}
	if len(h.schedules.calls) != 0 {
		t.Errorf("an event-only trigger must not touch Temporal: %v", h.schedules.calls)
	}

	h = newTriggerHarness(t, workflow("p"), trigger("event.tpye == 'x' &&"))
	bad := h.reconcile(t)
	cond = meta.FindStatusCondition(bad.Status.Conditions, "Compiled")
	if cond == nil || cond.Status != metav1.ConditionFalse || !strings.Contains(cond.Message, "filter:") {
		t.Errorf("condition = %+v", cond)
	}

	h = newTriggerHarness(t, workflow("missing"), trigger(""))
	brokenWorkflow := h.reconcile(t)
	cond = meta.FindStatusCondition(brokenWorkflow.Status.Conditions, "Compiled")
	if cond == nil || cond.Status != metav1.ConditionFalse || !strings.Contains(cond.Message, `workflow "wf": `) {
		t.Errorf("condition = %+v", cond)
	}
}

func TestAStaleWorkflowReadWritesNoStatus(t *testing.T) {
	wf := workflow("p")
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).WithStatusSubresource(wf).Build()
	key := client.ObjectKeyFromObject(wf)
	var stale v1alpha1.Workflow
	if err := kube.Get(t.Context(), key, &stale); err != nil {
		t.Fatal(err)
	}
	r := &WorkflowReconciler{Client: kube}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	// Compiled moves to True within the second, so backdate it to see a rewrite.
	var want v1alpha1.Workflow
	if err := kube.Get(t.Context(), key, &want); err != nil {
		t.Fatal(err)
	}
	meta.FindStatusCondition(want.Status.Conditions, "Compiled").LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	if err := kube.Status().Update(t.Context(), &want); err != nil {
		t.Fatal(err)
	}
	r.Client = servingStale(kube, &stale)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("a stale read must not fail the reconcile: %v", err)
	}
	var got v1alpha1.Workflow
	if err := kube.Get(t.Context(), key, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status, want.Status) {
		t.Errorf("a stale read rewrote status\n got %+v\nwant %+v", got.Status, want.Status)
	}
}

func TestAFailedSourceReadIsRetriedNotReported(t *testing.T) {
	wf := waitingWorkflow()
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf, source(map[string]string{"commit": "${{ event.subject }}"})).WithStatusSubresource(wf).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.EventSource); ok {
				return errors.New("api server down")
			}
			return c.Get(ctx, key, obj, opts...)
		}}).Build()
	if _, err := (&WorkflowReconciler{Client: kube}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(wf)}); err == nil {
		t.Error("a failed read must be retried")
	}
	var got v1alpha1.Workflow
	if err := kube.Get(t.Context(), client.ObjectKeyFromObject(wf), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Conditions != nil {
		t.Errorf("a failed read is not a compile error: %+v", got.Status.Conditions)
	}
}

// A Workflow deleted while it reconciles is gone when the status is written.
func TestAStaleReadOfADeletedWorkflowWritesNoStatus(t *testing.T) {
	wf := workflow("p")
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).WithStatusSubresource(wf).Build()
	key := client.ObjectKeyFromObject(wf)
	var stale v1alpha1.Workflow
	if err := kube.Get(t.Context(), key, &stale); err != nil {
		t.Fatal(err)
	}
	if err := kube.Delete(t.Context(), stale.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	r := &WorkflowReconciler{Client: servingStale(kube, &stale)}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("a stale read of a deleted Workflow must not fail the reconcile: %v", err)
	}
}
