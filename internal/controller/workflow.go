// Package controller compiles Workflow and WorkflowTrigger resources into their status
// and keeps one Temporal Schedule per schedule source.
package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// maxMessage is the longest condition message that the CRDs take.
const maxMessage = 32768

func condition(typ string, generation int64, err error, failReason, okMessage string) metav1.Condition {
	cond := metav1.Condition{Type: typ, ObservedGeneration: generation}
	if err != nil {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, failReason, err.Error()
	} else {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, typ, okMessage
	}
	return cond
}

// setCondition cuts the message to maxMessage, because the API server refuses the whole status for a longer one.
func setCondition(conditions *[]metav1.Condition, cond metav1.Condition) (changed bool) {
	if len(cond.Message) > maxMessage {
		cond.Message = strings.ToValidUTF8(cond.Message[:maxMessage], "")
	}
	return meta.SetStatusCondition(conditions, cond)
}

// ignoreStale drops a conflict or NotFound on a status or finalizer write. The read was
// stale, so the API server rejected the write, though Temporal calls made before it stand.
// The event for the newer write reconciles again, or the object is gone.
func ignoreStale(err error) error {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// WorkflowReconciler compiles each Workflow and publishes the result in its status.
type WorkflowReconciler struct {
	client.Client
	SessionIdleBudget time.Duration
}

// Reconcile compiles one Workflow and checks that every wait's source and key exist.
func (r *WorkflowReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, err error) {
	ctx, end := startReconcile(ctx, "Workflow", req)
	defer end(&err)
	var wf v1alpha1.Workflow
	if err := r.Get(ctx, req.NamespacedName, &wf); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	def, err := compiler.Compile(&wf, r.SessionIdleBudget)
	if err == nil {
		var readErr error
		if err, readErr = r.checkWaits(ctx, def); readErr != nil {
			return ctrl.Result{}, readErr
		}
	}
	wf.Status.LatestRevision = ""
	if err == nil {
		wf.Status.LatestRevision = def.Digest
	}
	setCondition(&wf.Status.Conditions, condition("Compiled", wf.Generation, err, "CompileFailed", "compiled"))
	if err := r.checkCalls(ctx, &wf); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, ignoreStale(r.Status().Update(ctx, &wf))
}

// checkWaits reports each wait whose EventSource or correlation key does not exist or whose
// key does not compile, because its runs would wait until their timeout for an event that
// cannot come. readErr is a failure to read a source, which is worth a retry.
func (r *WorkflowReconciler) checkWaits(ctx context.Context, def *ir.Definition) (missing, readErr error) {
	var errs []error
	for s := range ir.Leaves(def.AllSteps()) {
		if s.WaitEvent == nil {
			continue
		}
		var src v1alpha1.EventSource
		err := r.Get(ctx, client.ObjectKey{Namespace: def.Namespace, Name: s.WaitEvent.Source}, &src)
		switch {
		case apierrors.IsNotFound(err):
			errs = append(errs, fmt.Errorf("step %q: EventSource %q does not exist", s.Name, s.WaitEvent.Source))
		case err != nil:
			return nil, err
		case src.Spec.Correlation == nil || src.Spec.Correlation.Keys[s.WaitEvent.Key] == "":
			errs = append(errs, fmt.Errorf("step %q: EventSource %q has no correlation key %q", s.Name, s.WaitEvent.Source, s.WaitEvent.Key))
		default:
			if _, bad := compiler.CompileCorrelation(src.Spec.Correlation); bad[s.WaitEvent.Key] != nil {
				errs = append(errs, fmt.Errorf("step %q: EventSource %q: %w", s.Name, s.WaitEvent.Source, bad[s.WaitEvent.Key]))
			}
		}
	}
	return errors.Join(errs...), nil
}

// checkCalls sets CallsBlocked when a called Workflow doesn't exist, doesn't list wf or declares other inputs. It leaves
// Compiled alone, because the two may be applied in either order and the called run checks again.
func (r *WorkflowReconciler) checkCalls(ctx context.Context, wf *v1alpha1.Workflow) error {
	var blocked []string
	for _, s := range wf.Spec.AllSteps() {
		for _, l := range s.Leaves() {
			if l.Workflow == nil {
				continue
			}
			name := l.Workflow.WorkflowRef.Name
			var target v1alpha1.Workflow
			err := r.Get(ctx, client.ObjectKey{Namespace: wf.Namespace, Name: name}, &target)
			switch {
			case apierrors.IsNotFound(err):
				blocked = append(blocked, fmt.Sprintf("step %q: Workflow %q does not exist", l.Name, name))
			case err != nil:
				return err
			case target.Spec.AllowedStarters == nil || !slices.Contains(target.Spec.AllowedStarters.Workflows, wf.Name):
				blocked = append(blocked, fmt.Sprintf("step %q: Workflow %q does not list %q in allowedStarters.workflows", l.Name, name, wf.Name))
			default:
				if err := compiler.CheckInput(&target, l.Workflow.Input); err != nil {
					blocked = append(blocked, fmt.Sprintf("step %q: %v", l.Name, err))
				}
			}
		}
	}
	if len(blocked) == 0 {
		meta.RemoveStatusCondition(&wf.Status.Conditions, "CallsBlocked")
		return nil
	}
	if n := len(blocked) - 10; n > 0 {
		blocked = append(blocked[:10], fmt.Sprintf("and %d more", n))
	}
	setCondition(&wf.Status.Conditions, metav1.Condition{
		Type: "CallsBlocked", Status: metav1.ConditionTrue, ObservedGeneration: wf.Generation, Reason: "NotCallable", Message: strings.Join(blocked, "\n"),
	})
	return nil
}

// waitersOf enqueues the Workflows with a wait on an EventSource, so their Compiled
// condition follows edits to it.
func (r *WorkflowReconciler) waitersOf(ctx context.Context, src client.Object) []reconcile.Request {
	return r.withStep(ctx, src.GetNamespace(), func(l v1alpha1.LeafStep) bool {
		return l.WaitEvent != nil && l.WaitEvent.SourceRef.Name == src.GetName()
	})
}

// callersOf enqueues the Workflows that call a Workflow, so their CallsBlocked condition
// follows edits to it.
func (r *WorkflowReconciler) callersOf(ctx context.Context, called client.Object) []reconcile.Request {
	return r.withStep(ctx, called.GetNamespace(), func(l v1alpha1.LeafStep) bool {
		return l.Workflow != nil && l.Workflow.WorkflowRef.Name == called.GetName()
	})
}

// withStep names the Workflows in namespace with a step that matches.
func (r *WorkflowReconciler) withStep(ctx context.Context, namespace string, match func(v1alpha1.LeafStep) bool) []reconcile.Request {
	var workflows v1alpha1.WorkflowList
	if err := r.List(ctx, &workflows, client.InNamespace(namespace)); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range workflows.Items {
		wf := &workflows.Items[i]
		if slices.ContainsFunc(wf.Spec.AllSteps(), func(s v1alpha1.Step) bool {
			return slices.ContainsFunc(s.Leaves(), match)
		}) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wf)})
		}
	}
	return reqs
}

// SetupWithManager registers the reconciler. The Workflow's own watch takes no
// predicate: a status write that conflicts relies on the newer write's event.
func (r *WorkflowReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Workflow{}).
		Watches(&v1alpha1.EventSource{}, handler.EnqueueRequestsFromMapFunc(r.waitersOf), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&v1alpha1.Workflow{}, handler.EnqueueRequestsFromMapFunc(r.callersOf), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}
