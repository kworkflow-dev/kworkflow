package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	ctrlsource "sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const finalizer = "kworkflow.dev/schedules"

// WorkflowTriggerReconciler compiles each WorkflowTrigger into its status and keeps its
// Temporal Schedules equal to the spec.
type WorkflowTriggerReconciler struct {
	client.Client
	// APIReader reads the Workflow from the API server, not the cache, so a reconcile never
	// applies an older definition than the one before it
	// (TestAStaleWorkflowReadNeverRollsBackTheDefinition).
	APIReader         client.Reader
	Schedules         Schedules
	SessionIdleBudget time.Duration
	// MappedSystems are the systems the inbox knows people's accounts in without a record.
	MappedSystems []string
	// People are the Person records, whose accounts the inbox knows too.
	People personRecords
	// answers keeps what a reconcile heard from People apart from what followRecords heard last.
	answers struct {
		sync.Mutex
		holds bool
		// recheck says that a reconcile heard something else than holds, or nothing.
		recheck bool
	}
	// readFailures holds, for each trigger, when Reconcile last changed its Compiled
	// condition to report a failed Workflow read.
	readFailures sync.Map
}

// personRecords is what the reconciler asks of the Person records.
type personRecords interface {
	Holds(ctx context.Context, system v1alpha1.AccountSystem) (bool, error)
	Follow(ctx context.Context, do func() error)
}

// Reconcile compiles one WorkflowTrigger and applies its schedules.
func (r *WorkflowTriggerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, err error) {
	ctx, end := startReconcile(ctx, "WorkflowTrigger", req)
	defer end(&err)
	var t v1alpha1.WorkflowTrigger
	if err := r.Get(ctx, req.NamespacedName, &t); err != nil {
		r.readFailures.Delete(req.NamespacedName)
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := !t.DeletionTimestamp.IsZero()
	owns := !deleting && slices.ContainsFunc(t.Spec.Sources, func(s v1alpha1.TriggerSource) bool { return s.Schedule != nil })
	if owns && controllerutil.AddFinalizer(&t, finalizer) {
		return ctrl.Result{}, ignoreStale(r.Update(ctx, &t))
	}
	if !owns && controllerutil.ContainsFinalizer(&t, finalizer) {
		// A stale read conflicts here, before it deletes a schedule that a newer spec put
		// back (TestAStaleReadNeverDeletesALiveSchedule).
		if err := r.Status().Update(ctx, &t); err != nil {
			return ctrl.Result{}, ignoreStale(err)
		}
		if err := forEachExisting(ctx, t.Status.Schedules, r.Schedules.Delete); err != nil {
			return ctrl.Result{}, err
		}
		controllerutil.RemoveFinalizer(&t, finalizer)
		return ctrl.Result{}, ignoreStale(r.Update(ctx, &t))
	}
	if deleting {
		return ctrl.Result{}, nil
	}

	trig, err := compiler.CompileTrigger(&t)
	var def *ir.Definition
	var readErr error
	if err == nil {
		var wf v1alpha1.Workflow
		name := t.Spec.WorkflowRef.Name
		err = r.APIReader.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: name}, &wf)
		switch {
		case workflowGone(err, name):
			err = fmt.Errorf("workflow %q: %w", name, err)
		case err != nil:
			readErr = err
			err = fmt.Errorf("can't read workflow %q: %w", name, err)
		default:
			def, err = compiler.CompileApproved(&t, &wf, r.SessionIdleBudget)
		}
	}
	compiled := condition("Compiled", t.Generation, err, "CompileFailed", "compiled")
	if readErr == nil {
		r.readFailures.Delete(req.NamespacedName)
	} else {
		compiled.Status, compiled.Reason = metav1.ConditionUnknown, readFailureReason(readErr)
		// Each status write is an event that reconciles at once, past the retry backoff.
		// Keeping the first message of a reason stops errors that differ each time from
		// looping (TestAWorkflowReadStormWritesStatusOnce). A controller that turned a result
		// to Unknown in the last minute leaves the result another controller wrote since, so
		// the two don't loop (TestAControllerThatCantReadTheWorkflowDoesntFightOneThatCan).
		old := meta.FindStatusCondition(t.Status.Conditions, "Compiled")
		current := old != nil && old.ObservedGeneration == t.Generation
		last, ok := r.readFailures.Load(req.NamespacedName)
		switch {
		case current && old.Reason == compiled.Reason:
			compiled.Message = old.Message
		case current && old.Status != metav1.ConditionUnknown && ok && time.Since(last.(time.Time)) < time.Minute:
			compiled = *old
		}
		if s := meta.FindStatusCondition(t.Status.Conditions, "Scheduled"); s != nil && s.ObservedGeneration != t.Generation {
			meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{Type: "Scheduled", Status: metav1.ConditionUnknown, ObservedGeneration: t.Generation, Reason: "NotApplied", Message: "the controller can't read the Workflow, so the schedules may not match this generation"})
		}
	}
	changed := meta.SetStatusCondition(&t.Status.Conditions, compiled)
	if readErr != nil {
		// A failed read says nothing about the Workflow. The schedules stay as they are
		// unless the trigger is suspended, and the error comes back for a retry
		// (TestAFailedLiveWorkflowReadIsRetriedNotPaused, TestASuspendedTriggerPausesWhileTheWorkflowReadFails).
		// A stale read conflicts at the status write, before the pause
		// (TestAStaleSuspendedReadWithAFailedWorkflowReadNeverPauses).
		err := r.Status().Update(ctx, &t)
		if err == nil && changed {
			// A lost write must not start the hold above
			// (TestAFailedReadIsReportedAfterItsStatusWriteIsLost).
			r.readFailures.Store(req.NamespacedName, time.Now())
		}
		if err == nil && t.Spec.Suspend {
			err = forEachExisting(ctx, t.Status.Schedules, r.Schedules.Pause)
		}
		return ctrl.Result{}, errors.Join(readErr, ignoreStale(err))
	}
	r.checkSeparationOfDuties(ctx, &t)
	var temporalErr error
	var recheck time.Duration
	if owns {
		var scheduled metav1.Condition
		scheduled, temporalErr = r.syncSchedules(ctx, &t, trig, def, err)
		meta.SetStatusCondition(&t.Status.Conditions, scheduled)
		if scheduled.Status == metav1.ConditionTrue {
			recheck, temporalErr = r.reportFired(ctx, &t, trig)
		}
		if fired := meta.FindStatusCondition(t.Status.Conditions, "Fired"); fired != nil && fired.ObservedGeneration != t.Generation {
			meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{Type: "Fired", Status: metav1.ConditionUnknown, ObservedGeneration: t.Generation, Reason: "NotChecked", Message: "the controller has not checked the schedules of this generation"})
		}
	} else {
		meta.RemoveStatusCondition(&t.Status.Conditions, "Scheduled")
		meta.RemoveStatusCondition(&t.Status.Conditions, "Fired")
		t.Status.Schedules = nil
	}
	// temporalErr is a conflict when the status write before a Temporal call came from a
	// stale read, and this Update repeats it. controller-runtime ignores RequeueAfter when
	// there is an error, and warns about it.
	if err = errors.Join(ignoreStale(r.Status().Update(ctx, &t)), ignoreStale(temporalErr)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: recheck}, nil
}

// workflowGone says whether err is the API server's NotFound for the Workflow name. A 404
// that names no object, or that client-go built from a body that isn't a Status, such as
// the API server's plain-text answer for a resource it doesn't serve, isn't
// (TestANotFoundThatNamesNoWorkflowIsRetriedNotPaused).
func workflowGone(err error, name string) bool {
	var status apierrors.APIStatus
	if !apierrors.IsNotFound(err) || !errors.As(err, &status) {
		return false
	}
	d := status.Status().Details
	return d != nil && d.Group == v1alpha1.GroupVersion.Group && d.Kind == "workflows" && d.Name == name && len(d.Causes) == 0
}

// readFailureReason tells a read the API server refused, which lasts until someone acts,
// from one that can pass on its own, such as a server error or a timeout.
func readFailureReason(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		if code := status.Status().Code; code >= 400 && code < 500 && code != http.StatusTooManyRequests {
			return "WorkflowReadRefused"
		}
	}
	return "WorkflowReadFailed"
}

// reportFired sets the Fired condition from the trigger's one-shot schedules: True once
// each has fired at its at, False while one waits or after one was missed. A one-shot is
// missed when it has no action missedAfter its at (TestAtPastItsCatchupWindowIsMissed),
// because Temporal won't fire it after its catch-up window (TestOneShotScheduleFiresOnce in
// test/e2e). It returns when the next waiting one would be missed.
func (r *WorkflowTriggerReconciler) reportFired(ctx context.Context, t *v1alpha1.WorkflowTrigger, trig *ir.Trigger) (time.Duration, error) {
	var states []string
	var recheck time.Duration
	missed := false
	for _, s := range trig.Schedules {
		if s.At.IsZero() {
			continue
		}
		fired, err := r.Schedules.LastAction(ctx, scheduleID(t, s))
		if err != nil {
			return 0, err
		}
		at := s.At.Format(time.RFC3339)
		switch wait := time.Until(s.At.Add(missedAfter)); {
		case fired.Equal(s.At):
			states = append(states, "fired at "+fired.UTC().Format(time.RFC3339))
		case wait > 0:
			states = append(states, "waiting for "+at)
			if recheck == 0 || wait < recheck {
				recheck = wait
			}
		default:
			states = append(states, "missed "+at)
			missed = true
		}
	}
	cond := metav1.Condition{Type: "Fired", Status: metav1.ConditionFalse, ObservedGeneration: t.Generation, Reason: "Waiting", Message: strings.Join(states, "; ")}
	switch {
	case states == nil:
		meta.RemoveStatusCondition(&t.Status.Conditions, "Fired")
		return 0, nil
	case missed:
		cond.Reason = "Missed"
	case recheck == 0:
		cond.Status, cond.Reason = metav1.ConditionTrue, "Fired"
	}
	meta.SetStatusCondition(&t.Status.Conditions, cond)
	return recheck, nil
}

// syncSchedules applies the schedules a compiled trigger wants, or pauses the ones it
// holds while compileErr stops it starting runs. It returns the Scheduled condition and
// the Temporal error, which is the only one worth a retry.
func (r *WorkflowTriggerReconciler) syncSchedules(ctx context.Context, t *v1alpha1.WorkflowTrigger, trig *ir.Trigger, def *ir.Definition, compileErr error) (metav1.Condition, error) {
	var want []temporalclient.ScheduleOptions
	err := compileErr
	if err == nil {
		want, err = desiredSchedules(ctx, t, trig, def)
	}
	var temporalErr error
	if err == nil {
		temporalErr = r.applySchedules(ctx, t, want)
		err = temporalErr
	} else {
		// The same check before a pause (TestAStaleReadNeverPausesALiveSchedule).
		if temporalErr = r.Status().Update(ctx, t); temporalErr == nil {
			temporalErr = forEachExisting(ctx, t.Status.Schedules, r.Schedules.Pause)
		}
		err = fmt.Errorf("%d schedules paused: %w", len(t.Status.Schedules), errors.Join(err, temporalErr))
	}
	return condition("Scheduled", t.Generation, err, "ScheduleFailed", fmt.Sprintf("%d schedules", len(want))), temporalErr
}

// applySchedules makes Temporal hold exactly the wanted schedules. It deletes the
// unwanted ones first, so none fires beside its replacement
// (TestUpgradeReplacesPositionalSchedules).
func (r *WorkflowTriggerReconciler) applySchedules(ctx context.Context, t *v1alpha1.WorkflowTrigger, want []temporalclient.ScheduleOptions) error {
	ids := make([]string, len(want))
	for i, o := range want {
		ids[i] = o.ID
	}
	if err := r.recordBeforeCreating(ctx, t, ids); err != nil {
		return err
	}
	stale := slices.DeleteFunc(slices.Clone(t.Status.Schedules), func(id string) bool { return slices.Contains(ids, id) })
	if err := forEachExisting(ctx, stale, r.Schedules.Delete); err != nil {
		return err
	}
	for _, o := range want {
		err := r.Schedules.Update(ctx, o)
		if notFound(err) {
			err = r.Schedules.Create(ctx, o)
		}
		if err != nil {
			return err
		}
	}
	t.Status.Schedules = ids
	return nil
}

// recordBeforeCreating saves the wanted IDs to status before any Temporal call. The API
// server refuses the write from a stale read, so a reconcile from an old read, such as a new
// leader's lagging cache, never creates a schedule
// (TestAStaleReadNeverRecreatesTheScheduleOfADeletedTrigger). If the status write after
// the create is lost, status still lists the schedule (TestAStaleReadNeverDropsAScheduleID).
func (r *WorkflowTriggerReconciler) recordBeforeCreating(ctx context.Context, t *v1alpha1.WorkflowTrigger, ids []string) error {
	for _, id := range ids {
		if !slices.Contains(t.Status.Schedules, id) {
			t.Status.Schedules = append(t.Status.Schedules, id)
		}
	}
	return r.Status().Update(ctx, t)
}

func forEachExisting(ctx context.Context, ids []string, op func(context.Context, string) error) error {
	for _, id := range ids {
		if err := op(ctx, id); err != nil && !notFound(err) {
			return err
		}
	}
	return nil
}

// checkSeparationOfDuties sets SeparationOfDutiesUnenforced when the Workflow has a
// policy that excludes the initiator and a source's runs carry an initiator the inbox
// can't map, so their tasks under that policy fail, and removes it otherwise. A failed
// read leaves the condition as it was, so the warning never holds back compiling or
// scheduling (TestAFailedSeparationCheckNeverHoldsBackScheduling). That holds for all sources
// together, because the message names each one that fails
// (TestRecordsWithoutAnAnswerLeaveTheConditionAlone).
func (r *WorkflowTriggerReconciler) checkSeparationOfDuties(ctx context.Context, t *v1alpha1.WorkflowTrigger) {
	var wf v1alpha1.Workflow
	err := r.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: t.Spec.WorkflowRef.Name}, &wf)
	if err != nil && !apierrors.IsNotFound(err) {
		return
	}
	var policies []string
	for name, p := range wf.Spec.HumanPolicies {
		if p.SeparationOfDuties == v1alpha1.SeparationExcludeInitiator {
			policies = append(policies, strconv.Quote(name))
		}
	}
	slices.Sort(policies)
	var sources []string
	for _, s := range t.Spec.Sources {
		if s.EventSourceRef == nil {
			continue
		}
		var src v1alpha1.EventSource
		err := r.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: s.EventSourceRef.Name}, &src)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return
		}
		kind, err := r.unmappedInitiator(ctx, src.Spec)
		if err != nil {
			return
		}
		if kind != "" {
			sources = append(sources, fmt.Sprintf("%q (%s)", src.Name, kind))
		}
	}
	if len(policies) == 0 || len(sources) == 0 {
		meta.RemoveStatusCondition(&t.Status.Conditions, "SeparationOfDutiesUnenforced")
		return
	}
	noun := "policy"
	if len(policies) > 1 {
		noun = "policies"
	}
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type: "SeparationOfDutiesUnenforced", Status: metav1.ConditionTrue, ObservedGeneration: t.Generation, Reason: engine.ErrInitiatorUnmapped,
		Message: fmt.Sprintf("human tasks under %s %s fail for runs from %s: excludeInitiator is set, and the inbox can't map these sources' initiators to its people",
			noun, strings.Join(policies, ", "), strings.Join(sources, ", ")),
	})
}

// maps says whether the inbox knows people's accounts in system, as far as the controller can
// tell. It fails when that takes the Person records and they have no answer.
func (r *WorkflowTriggerReconciler) maps(ctx context.Context, system string) (bool, error) {
	var err error
	mapped := engine.Maps(system, func(key string) bool {
		if slices.Contains(r.MappedSystems, key) {
			return true
		}
		if key != engine.GitHubIDAccount {
			return false
		}
		r.answers.Lock()
		defer r.answers.Unlock()
		var holds bool
		holds, err = r.People.Holds(ctx, v1alpha1.AccountGitHub)
		r.answers.recheck = r.answers.recheck || err != nil || holds != r.answers.holds
		return holds
	})
	return mapped, err
}

// unmappedInitiator names the kind of a source whose runs carry an initiator the inbox
// can't map: the sender chose it or sent none, or the gateway verifies it in a system the
// inbox knows no accounts in. It returns "" for a source whose initiators the inbox maps.
func (r *WorkflowTriggerReconciler) unmappedInitiator(ctx context.Context, s v1alpha1.EventSourceSpec) (string, error) {
	unless := func(system, kind string) (string, error) {
		mapped, err := r.maps(ctx, system)
		if mapped {
			kind = ""
		}
		return kind, err
	}
	switch {
	case s.Webhook != nil && s.Webhook.Profile == v1alpha1.ProfileGitHub:
		return unless(engine.SystemGitHub, "github webhook, no github accounts")
	case s.Webhook != nil:
		return string(s.Webhook.Profile) + " webhook", nil
	case s.Direct != nil && s.Direct.SecretRef != nil:
		return "direct, shared token", nil
	case s.Direct != nil:
		return unless(engine.SystemKubernetes, "direct, no kubernetes accounts")
	case s.NATS != nil:
		return "nats", nil
	case s.Kafka != nil:
		return "kafka", nil
	}
	return "", nil
}

// triggersOf enqueues the triggers that name a Workflow, so an edit re-pins their
// schedules to the new definition and rechecks separation of duties.
func (r *WorkflowTriggerReconciler) triggersOf(ctx context.Context, wf client.Object) []reconcile.Request {
	reqs, _ := r.triggersWhere(ctx, wf.GetNamespace(), func(t *v1alpha1.WorkflowTrigger) bool { return t.Spec.WorkflowRef.Name == wf.GetName() })
	return reqs
}

// triggersOfSource enqueues the triggers that name an EventSource, so their
// SeparationOfDutiesUnenforced condition follows its kind.
func (r *WorkflowTriggerReconciler) triggersOfSource(ctx context.Context, src client.Object) []reconcile.Request {
	reqs, _ := r.triggersWhere(ctx, src.GetNamespace(), func(t *v1alpha1.WorkflowTrigger) bool {
		return slices.ContainsFunc(t.Spec.Sources, func(s v1alpha1.TriggerSource) bool {
			return s.EventSourceRef != nil && s.EventSourceRef.Name == src.GetName()
		})
	})
	return reqs
}

// followRecords enqueues every trigger when the answer that the conditions rest on is no longer the
// records' answer: the first GitHub ID came, the last one went, or a reconcile heard something
// else in between (TestOnlyAnotherAnswerRechecksTheTriggers).
func (r *WorkflowTriggerReconciler) followRecords(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	go r.People.Follow(ctx, func() error {
		r.answers.Lock()
		defer r.answers.Unlock()
		holds, err := r.People.Holds(ctx, v1alpha1.AccountGitHub)
		if err != nil || !r.answers.recheck && holds == r.answers.holds {
			return err
		}
		all, err := r.triggersWhere(ctx, "", func(*v1alpha1.WorkflowTrigger) bool { return true })
		if err != nil {
			return err
		}
		r.answers.holds, r.answers.recheck = holds, false
		for _, req := range all {
			queue.Add(req)
		}
		return nil
	})
	return nil
}

func (r *WorkflowTriggerReconciler) triggersWhere(ctx context.Context, namespace string, match func(*v1alpha1.WorkflowTrigger) bool) ([]reconcile.Request, error) {
	var triggers v1alpha1.WorkflowTriggerList
	if err := r.List(ctx, &triggers, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	var reqs []reconcile.Request
	for i := range triggers.Items {
		if t := &triggers.Items[i]; match(t) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(t)})
		}
	}
	return reqs, nil
}

// gateChanged passes an added or removed mark and a changed author label, which move no
// generation and decide what CheckApproved lets run, as TestRemovingTheMarkResumesTheSchedule
// and TestTheScheduleFollowsTheWorkflowsAuthorLabel show.
var gateChanged = predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
	_, was := e.ObjectOld.GetAnnotations()[v1alpha1.ApprovalGatedAnnotation]
	_, is := e.ObjectNew.GetAnnotations()[v1alpha1.ApprovalGatedAnnotation]
	return was != is || e.ObjectOld.GetLabels()[v1alpha1.AuthoredByLabel] != e.ObjectNew.GetLabels()[v1alpha1.AuthoredByLabel]
}}

var workflowChanged = predicate.Or(predicate.GenerationChangedPredicate{}, gateChanged)

// SetupWithManager registers the reconciler. The trigger's own watch takes no
// predicate: the finalizer path returns after a metadata Update and relies on that
// event to come back, and a finalizer or status write that conflicts relies on the
// newer write's. A removal that conflicts after the deletes repeats them, and
// forEachExisting skips what is gone.
func (r *WorkflowTriggerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.WorkflowTrigger{}).
		Watches(&v1alpha1.Workflow{}, handler.EnqueueRequestsFromMapFunc(r.triggersOf), builder.WithPredicates(workflowChanged)).
		Watches(&v1alpha1.EventSource{}, handler.EnqueueRequestsFromMapFunc(r.triggersOfSource), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WatchesRawSource(ctrlsource.Func(r.followRecords)).
		Complete(r)
}
