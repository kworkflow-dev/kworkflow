package authoring

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/csaupgrade"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// fieldOwner is the server-side apply manager of every field an agent authors. It keeps the
// name earlier releases used, or an edit couldn't remove the fields they applied
// (TestAnEditRemovesWhatTheLastReleaseApplied).
const fieldOwner = "kagent-workflows-authoring"

// markOwner is a second manager of the Workflow's mark. A server-side apply removes a field
// only when no manager that applied it applies it any more, so an apply as fieldOwner that
// omits the mark, such as a release up to 0.14 makes, leaves it in place, as
// TestAnOldServerCannotStripTheMark shows.
const markOwner = "kagent-workflows-authoring-mark"

// State is where a watch stands.
type State string

const (
	// StatePending means the trigger is suspended and an approval is open.
	StatePending State = "pendingApproval"
	// StateLive means the trigger runs.
	StateLive State = "live"
	// StateRejected means the approvers said no and the trigger stays suspended.
	StateRejected State = "rejected"
	// StateTimedOut means nobody decided before the deadline and the trigger stays suspended.
	StateTimedOut State = "timedOut"
	// StateSuperseded means the watch is not running what was approved: suspended with no approval
	// open, live on a Workflow version it was not approved for, or a Workflow with no trigger.
	StateSuperseded State = "superseded"
	// StateDeleted is what deleteWorkflow reports.
	StateDeleted State = "deleted"
	// StateProposed means a pull request that adds, changes or deletes the watch is open.
	StateProposed State = "proposed"
	// StateMerged means the watch is on the GitOps repository's target branch, which the
	// cluster syncs from.
	StateMerged State = "merged"
)

// Receipt is what a tool reports about one watch.
type Receipt struct {
	Name string `json:"name"`
	// Digest is the compiled Workflow's revision.
	Digest string `json:"digest,omitempty"`
	// Compiled is the controller's verdict on the trigger, from listMine only.
	Compiled string `json:"compiled,omitempty"`
	State    State  `json:"state,omitempty"`
	Detail   string `json:"detail,omitempty"`
	// PullRequest is the pull request that carries the change, in GitOps mode.
	PullRequest string `json:"pullRequest,omitempty"`
}

// ErrNotYours refuses a name another author holds.
var ErrNotYours = errors.New("an object with this name exists and was not authored by you")

// notYours refuses a name that is missing or another author's with the same text, so a
// delete doesn't tell an agent whether someone else holds the name, as TestDirectMode,
// TestGitOpsMode and TestGitOpsModeTools show. An apply can't hide it, because it creates a free name.
func notYours(name string) error { return fmt.Errorf("nothing named %q is yours", name) }

// mode is one way for a bundle to reach the cluster. directApply writes it, and gitOps opens
// a pull request. A process serves one mode, so an agent's mode is the server it is bound to.
type mode interface {
	// Check is what compileWorkflow adds to the compiler. It writes nothing.
	Check(ctx context.Context, b *Bundle) error
	// Submit lands b for the agent. It leaves no changed trigger running unreviewed, as
	// TestDirectMode shows.
	Submit(ctx context.Context, agent string, b Bundle) (Receipt, error)
	// Delete removes the watch if the agent authored it when Delete read it. A person who
	// relabels the watch for another agent after that read doesn't stop the delete.
	Delete(ctx context.Context, agent, name string) (Receipt, error)
	// List reports the agent's watches and tools.
	List(ctx context.Context, agent string) (Mine, error)
	// Authored refuses a name whose workflow the agent did not author, and returns the time
	// from which the name's runs are the agent's, or zero when that is unknown.
	Authored(ctx context.Context, agent, name string) (time.Time, error)
	// SubmitTool lands t behind a person's approval.
	SubmitTool(ctx context.Context, agent string, t Tool) (Receipt, error)
	// DeleteTool removes the tool, only if the agent authored it.
	DeleteTool(ctx context.Context, agent, name string) (Receipt, error)
}

// Approvals is the part of the Temporal client the direct submitter and the run tools use.
type Approvals interface {
	engine.RunClient
	ApprovalReader
	ExecuteWorkflow(ctx context.Context, options temporalclient.StartWorkflowOptions, workflow any, args ...any) (temporalclient.WorkflowRun, error)
	TerminateWorkflow(ctx context.Context, workflowID, runID, reason string, details ...any) error
	UpdateWorkflow(ctx context.Context, options temporalclient.UpdateWorkflowOptions) (temporalclient.WorkflowUpdateHandle, error)
	CountWorkflow(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error)
}

// AutoApprove lands a workflow change live with no approval. The admission policy's lists of
// agents and event sources are then the operator's approval, given in advance, so checkPolicy
// refuses every change without that policy. The limits keep a runaway agent cheap.
type AutoApprove struct {
	// MaxTriggers is the most live triggers one agent may author.
	MaxTriggers int
	// MinInterval is the shortest time allowed between two fires of an authored schedule.
	MinInterval time.Duration
}

// directApply writes bundles with the server's own ServiceAccount and opens an approval for
// every trigger it writes, unless auto is set.
type directApply struct {
	kube      client.Client
	temporal  Approvals
	namespace string
	policy    ir.Policy
	auto      *AutoApprove
	logger    *slog.Logger
	// agents holds a chan struct{} of size 1 per agent, which Submit fills while it runs. So one
	// agent's applies count its live triggers one at a time, and one apply's untake doesn't
	// delete the Workflow another uses, as TestConcurrentAutoAppliesStayWithinMaxTriggers and
	// TestARetryWhileTemporalIsSlowKeepsItsWorkflow show.
	// shortcut: in-process only, which holds while the chart runs one authoring replica (an
	// old pod still draining in a rollout can overlap); with more, use a lock on an object.
	agents sync.Map
}

// Submit refuses a watch that is being deleted, as
// TestAnApplyIntoATriggerBeingDeletedIsRefused shows, so it never writes into a trigger the
// controller's finalizer is about to release. It returns unchanged only for a live watch on
// a marked Workflow, so an identical apply to a watch from a release up to 0.14 marks it,
// as TestAnIdenticalApplyToALegacyWatchMarksIt shows.
func (d *directApply) Submit(ctx context.Context, agent string, b Bundle) (Receipt, error) {
	l, _ := d.agents.LoadOrStore(agent, make(chan struct{}, 1))
	lock := l.(chan struct{})
	select {
	case lock <- struct{}{}:
		defer func() { <-lock }()
	case <-ctx.Done():
		return Receipt{}, ctx.Err()
	case <-time.After(time.Minute):
		return Receipt{}, errors.New("another apply of yours is still running; try again")
	}
	// The lock's bound. The stateless MCP handler doesn't cancel ctx when the caller hangs up.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var trig v1alpha1.WorkflowTrigger
	var wf v1alpha1.Workflow
	haveTrig, err := owned(ctx, d.kube, agent, &b.Trigger, &trig)
	if err != nil {
		return Receipt{}, err
	}
	if _, err := owned(ctx, d.kube, agent, &b.Workflow, &wf); err != nil {
		return Receipt{}, err
	}
	if !trig.DeletionTimestamp.IsZero() || !wf.DeletionTimestamp.IsZero() {
		return Receipt{}, fmt.Errorf("%q is being deleted; try again", b.Name)
	}
	for _, read := range []client.Object{&trig, &wf} {
		if err := handOver(ctx, d.kube, read); err != nil {
			return Receipt{}, lost(ctx, d.kube, agent, err, &b.Trigger, &b.Workflow)
		}
	}
	id := rand.Text()
	if d.auto == nil {
		metav1.SetMetaDataAnnotation(&b.Trigger.ObjectMeta, ApprovalAnnotation, id)
	}
	// The dry run also fills in the schema's defaults, so the specs compare like with like.
	if err := d.check(ctx, &b, &trig, &wf); err != nil {
		return Receipt{}, lost(ctx, d.kube, agent, err, &b.Trigger, &b.Workflow)
	}
	_, marked := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]
	if haveTrig && !trig.Spec.Suspend && marked && compiler.CheckApproved(&trig, &wf) == nil {
		trig.Spec.Suspend = b.Trigger.Spec.Suspend
		if equality.Semantic.DeepEqual(trig.Spec, b.Trigger.Spec) && equality.Semantic.DeepEqual(wf.Spec, b.Workflow.Spec) {
			return Receipt{Name: b.Name, Digest: b.Digest, State: StateLive, Detail: "unchanged"}, nil
		}
	}
	b.Workflow.UID = "" // The dry run sets one.
	if err := write(ctx, d.kube, &b.Workflow, &wf); err != nil {
		return Receipt{}, d.untake(ctx, agent, &b.Workflow, &wf, err)
	}
	if err := coOwnMark(ctx, d.kube, &b.Workflow); err != nil {
		return Receipt{}, d.untake(ctx, agent, &b.Workflow, &wf, lost(ctx, d.kube, agent, err, &b.Workflow))
	}
	if d.auto != nil {
		metav1.SetMetaDataAnnotation(&b.Trigger.ObjectMeta, v1alpha1.ApprovedWorkflowAnnotation, compiler.WorkflowVersion(&b.Workflow))
	}
	// The open approval closes before the trigger write. A decision on it that settled after
	// the write would otherwise apply to what this call wrote, as
	// TestADecisionSettledDuringAnApplyLeavesTheNewApprovalPending and
	// TestARejectionSettledDuringAnAutoApplyLeavesTheWatchLive show.
	err = d.temporal.TerminateWorkflow(ctx, approvalID(b.Trigger.Namespace, b.Name), "", "replaced by a new apply")
	if _, none := errors.AsType[*serviceerror.NotFound](err); err != nil && !none {
		return Receipt{}, d.untake(ctx, agent, &b.Workflow, &wf, err)
	}
	if err := write(ctx, d.kube, &b.Trigger, &trig); err != nil {
		return Receipt{}, d.untake(ctx, agent, &b.Workflow, &wf, err)
	}
	if d.auto != nil {
		const why = "auto-approve is on, and the admission policy allows every agent it runs, event source it uses, and user and group it names"
		d.logger.InfoContext(ctx, "trigger set live without approval", "audit", true, "namespace", b.Trigger.Namespace, "workflow", b.Name, "agent", agent,
			"trigger_generation", b.Trigger.Generation, "workflow_generation", b.Workflow.Generation, "digest", b.Digest, "reason", why)
		return Receipt{Name: b.Name, Digest: b.Digest, State: StateLive, Detail: "live without approval: " + why}, nil
	}
	hash, err := specHash(b.Trigger.Spec)
	if err != nil {
		return Receipt{}, err
	}
	shown, err := shownWatch(&b.Workflow, &b.Trigger, hash)
	if err != nil {
		return Receipt{}, err
	}
	req := ApprovalRequest{ID: id, Namespace: b.Trigger.Namespace, Name: b.Name, TriggerUID: b.Trigger.UID, TriggerSpecHash: hash,
		Workflow: compiler.WorkflowVersion(&b.Workflow), Agent: agent, Policy: d.policy, Shown: shown}
	_, err = d.temporal.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{
		ID:                       approvalID(req.Namespace, req.Name),
		TaskQueue:                engine.TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
	}, ApprovalWorkflowName, req)
	if err != nil {
		recorded := recordApproved(ctx, d.kube, &b.Trigger, time.Now(), metav1.Condition{Status: metav1.ConditionFalse, Reason: "Superseded",
			Message: "the approval could not be opened; apply it again to ask for approval"})
		return Receipt{}, errors.Join(fmt.Errorf("applied suspended, but the approval could not be opened: %w", err), recorded)
	}
	return Receipt{Name: b.Name, Digest: b.Digest, State: StatePending, Detail: "suspended until " + approversOf(d.policy) + " approve it in the inbox"}, nil
}

// untake deletes the Workflow this call created when the call then fails without a trigger of
// the agent's under the name. Left there, it would block another author's trigger of that name,
// as TestAWatchSplitBetweenTwoAgentsCannotHappen and TestAFailedApplyTakesBackItsWorkflow
// show. It keeps a Workflow someone changed since, as
// TestAFailedApplyKeepsAWorkflowAPersonTookOver shows. A UID in read means that the Workflow
// existed, and none in wf means that the create failed.
func (d *directApply) untake(ctx context.Context, agent string, wf, read *v1alpha1.Workflow, err error) error {
	if read.UID != "" || wf.UID == "" {
		return err
	}
	// ctx may have run out, which can be why the apply failed.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	undoErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var now v1alpha1.Workflow
		if err := d.kube.Get(ctx, client.ObjectKeyFromObject(wf), &now); err != nil {
			return client.IgnoreNotFound(err)
		}
		if now.UID != wf.UID || now.Generation != wf.Generation ||
			!equality.Semantic.DeepEqual(now.Labels, wf.Labels) || !equality.Semantic.DeepEqual(now.Annotations, wf.Annotations) {
			return nil
		}
		mine, err := owned(ctx, d.kube, agent, wf, &v1alpha1.WorkflowTrigger{})
		if mine && err == nil {
			return nil
		}
		if err != nil && !errors.Is(err, ErrNotYours) {
			return err
		}
		if err := d.kube.Delete(ctx, &now, client.Preconditions{UID: &now.UID, ResourceVersion: &now.ResourceVersion}); err != nil {
			return client.IgnoreNotFound(err)
		}
		d.logger.InfoContext(ctx, "deleted the Workflow of a failed apply", "audit", true, "namespace", wf.Namespace, "workflow", wf.Name, "agent", agent)
		return nil
	})
	if undoErr != nil {
		undoErr = fmt.Errorf("this apply created the Workflow %q and could not confirm that it is gone; call deleteWorkflow. If it answers that nothing named %q is yours, there is nothing left to do. If it refuses for another reason, ask a person to delete the Workflow: %w", wf.Name, wf.Name, undoErr)
	}
	return errors.Join(err, undoErr)
}

func (d *directApply) Check(ctx context.Context, b *Bundle) error {
	return d.check(ctx, b, nil, nil)
}

// check is Check with the trigger and Workflow that owned read, which it passes to dryWrite.
// The dry runs let the API server's schema rules and admission policies answer before a
// write, and fill in the schema's defaults.
func (d *directApply) check(ctx context.Context, b *Bundle, trig, wf client.Object) error {
	b.Trigger.Spec.Suspend = d.auto == nil
	metav1.SetMetaDataAnnotation(&b.Trigger.ObjectMeta, v1alpha1.ApprovedWorkflowAnnotation, "")
	metav1.SetMetaDataAnnotation(&b.Workflow.ObjectMeta, v1alpha1.ApprovalGatedAnnotation, "true")
	if err := dryWrite(ctx, d.kube, &b.Trigger, trig); err != nil {
		return err
	}
	if err := dryWrite(ctx, d.kube, &b.Workflow, wf); err != nil {
		return err
	}
	if err := checkAgents(ctx, d.kube, &b.Workflow); err != nil {
		return err
	}
	if d.auto != nil {
		if err := d.checkPolicy(ctx, &b.Trigger); err != nil {
			return err
		}
		return d.checkLimits(ctx, b)
	}
	_, _, err := shownSpecs(&b.Workflow, &b.Trigger)
	return err
}

// unlabelled is the chart's admission policy's refusal of a write without the authored-by
// label. TestDirectModeAutoApprove fails when the chart's text changes.
const unlabelled = "write only objects labelled with the agent that authored them"

// checkPolicy refuses auto-approve where the chart's admission policy doesn't check this
// server's writes, as TestAutoApproveNeedsTheAdmissionPolicy shows. It sends a dry run of
// t without its label, which that policy refuses. The rest of t stays, so another policy that
// t passes doesn't refuse the dry run first, as TestAutoApproveBesideAnotherPolicy shows.
func (d *directApply) checkPolicy(ctx context.Context, t *v1alpha1.WorkflowTrigger) error {
	probe := &v1alpha1.WorkflowTrigger{Namespace: t.Namespace, Name: t.Name, Labels: maps.Clone(t.Labels), Annotations: t.Annotations, Spec: t.Spec}
	delete(probe.Labels, AuthoredBy)
	err := d.kube.Create(ctx, probe, client.DryRunAll)
	switch {
	case err == nil || apierrors.IsAlreadyExists(err):
		return errors.New("auto-approve needs the admission policy from the chart, and the API server lets this server write a trigger the policy refuses; ask the operator to set authoring.policy.enabled")
	case strings.Contains(err.Error(), unlabelled):
		return nil
	}
	return fmt.Errorf("check that the admission policy is in place: %w", err)
}

// checkLimits refuses a schedule that fires more often than the limit, and a new live
// trigger for an agent that already has the most it may have.
func (d *directApply) checkLimits(ctx context.Context, b *Bundle) error {
	var errs []error
	for i, s := range b.Trigger.Spec.Sources {
		if s.Schedule == nil {
			continue
		}
		if gap := compiler.MinInterval(s.Schedule.Cron); gap < d.auto.MinInterval {
			errs = append(errs, fmt.Errorf("sources[%d].schedule: %q can fire %s apart, and a schedule may fire at most once every %s; use a cron with fewer fire times",
				i, s.Schedule.Cron, gap, d.auto.MinInterval))
		}
	}
	live, waiting, err := d.taken(ctx, b)
	if err != nil {
		return err
	}
	if live+waiting >= d.auto.MaxTriggers {
		have := fmt.Sprintf("%d live workflows", live)
		if waiting > 0 {
			have += fmt.Sprintf(" and %d that wait for approval", waiting)
		}
		errs = append(errs, fmt.Errorf("you have %s, the most an agent may have; delete one with deleteWorkflow, or change an existing one, instead of adding %q", have, b.Name))
	}
	return errors.Join(errs...)
}

// taken counts the agent's other triggers that are live, and those that wait for an approval,
// which a person can still set live. It lists the triggers again after it reads the
// approvals, so a trigger whose approval Settle carries out meanwhile counts as live, as
// TestAnApprovalLeftOpenHoldsATriggerSlot shows.
func (d *directApply) taken(ctx context.Context, b *Bundle) (live, waiting int, err error) {
	list := func() ([]v1alpha1.WorkflowTrigger, error) {
		var triggers v1alpha1.WorkflowTriggerList
		err := d.kube.List(ctx, &triggers, client.InNamespace(d.namespace), client.MatchingLabels{AuthoredBy: b.Trigger.Labels[AuthoredBy]})
		return triggers.Items, err
	}
	before, err := list()
	if err != nil {
		return 0, 0, err
	}
	open := map[string]bool{}
	for _, t := range before {
		if t.Name == b.Name || !t.Spec.Suspend {
			continue
		}
		run, err := openApproval(ctx, d.temporal, d.namespace, t.Name)
		if err != nil {
			return 0, 0, err
		}
		open[t.Name] = run != nil
	}
	after, err := list()
	if err != nil {
		return 0, 0, err
	}
	for _, t := range after {
		switch {
		case t.Name == b.Name:
		case !t.Spec.Suspend:
			live++
		case open[t.Name]:
			waiting++
		}
	}
	return live, waiting, nil
}

// Delete closes the approval open for the agent's trigger and workflow named name, then
// deletes them, even while the controller's finalizer still holds the trigger, as
// TestDeleteOfAScheduledWatchClosesItsApproval shows. It terminates only the run it read, so
// an apply of the name that lands after the read keeps its approval, as
// TestDeleteLeavesTheApprovalOfAnApplyThatLandsMeanwhile shows. A Temporal failure leaves
// the objects in place for a retry, as TestAFailedTerminateLeavesTheWatchForARetry shows. An
// apply that lands between the read and the deletes loses its objects and keeps its
// approval, and Settle drops the decision on it, as
// TestADecisionOnTheApprovalOfAWatchDeletedUnderItIsDropped shows.
func (d *directApply) Delete(ctx context.Context, agent, name string) (Receipt, error) {
	key := &metav1.PartialObjectMetadata{Namespace: d.namespace, Name: name}
	var trig v1alpha1.WorkflowTrigger
	var wf v1alpha1.Workflow
	haveTrig, trigErr := owned(ctx, d.kube, agent, key, &trig)
	haveWf, wfErr := owned(ctx, d.kube, agent, key, &wf)
	for _, err := range []error{trigErr, wfErr} {
		if err != nil && !errors.Is(err, ErrNotYours) {
			return Receipt{}, err
		}
	}
	// An agent that holds one of the two already knows the name exists, so it hears that the
	// other isn't its own, as TestDeletingAWatchWhoseTriggerAPersonHoldsSaysSo shows.
	mineTrig, mineWf := haveTrig && trigErr == nil, haveWf && wfErr == nil
	if !mineTrig && !mineWf {
		return Receipt{}, notYours(name)
	}
	if err := cmp.Or(trigErr, wfErr); err != nil {
		return Receipt{}, err
	}
	open, err := openApproval(ctx, d.temporal, d.namespace, name)
	if err != nil {
		return Receipt{}, err
	}
	if open != nil {
		err = d.temporal.TerminateWorkflow(ctx, approvalID(d.namespace, name), open.WorkflowExecution.RunID, "watch deleted")
		if _, gone := errors.AsType[*serviceerror.NotFound](err); err != nil && !gone {
			return Receipt{}, err
		}
	}
	for _, obj := range []client.Object{&trig, &wf} {
		if obj.GetResourceVersion() == "" {
			continue
		}
		uid := obj.GetUID()
		if err := client.IgnoreNotFound(d.kube.Delete(ctx, obj, client.Preconditions{UID: &uid})); err != nil {
			return Receipt{}, lost(ctx, d.kube, agent, err, obj)
		}
	}
	return Receipt{Name: name, State: StateDeleted}, nil
}

// Authored refuses a name whose Workflow is not the agent's, or whose trigger is another
// author's. It returns the Workflow's creation, so the runs of an earlier holder of the name
// stay hidden.
func (d *directApply) Authored(ctx context.Context, agent, name string) (time.Time, error) {
	key := &metav1.PartialObjectMetadata{Namespace: d.namespace, Name: name}
	var wf v1alpha1.Workflow
	have, err := owned(ctx, d.kube, agent, key, &wf)
	if err != nil {
		return time.Time{}, err
	}
	if !have {
		return time.Time{}, fmt.Errorf("nothing named %q is yours", name)
	}
	if _, err := owned(ctx, d.kube, agent, key, &v1alpha1.WorkflowTrigger{}); err != nil {
		return time.Time{}, err
	}
	return wf.CreationTimestamp.Time, nil
}

func (d *directApply) List(ctx context.Context, agent string) (Mine, error) {
	opts := []client.ListOption{client.InNamespace(d.namespace), client.MatchingLabels{AuthoredBy: agent}}
	var workflows v1alpha1.WorkflowList
	if err := d.kube.List(ctx, &workflows, opts...); err != nil {
		return Mine{}, err
	}
	var triggers v1alpha1.WorkflowTriggerList
	if err := d.kube.List(ctx, &triggers, opts...); err != nil {
		return Mine{}, err
	}
	items := map[string]*Receipt{}
	byName := map[string]*v1alpha1.Workflow{}
	for i := range workflows.Items {
		wf := &workflows.Items[i]
		item(items, wf.Name).Digest = wf.Status.LatestRevision
		byName[wf.Name] = wf
	}
	for _, t := range triggers.Items {
		r := item(items, t.Name)
		var latest *temporalclient.WorkflowExecutionDescription
		var closed *historypb.HistoryEvent
		if t.Spec.Suspend {
			var err error
			if latest, err = latestRun(ctx, d.temporal, approvalID(t.Namespace, t.Name)); err != nil {
				return Mine{}, err
			}
			if closed, err = closeEvent(ctx, d.temporal, latest); err != nil {
				return Mine{}, err
			}
		}
		if n := attempts(latest); n > 2 {
			d.logger.WarnContext(ctx, "the worker fails the approval's workflow task; if this lasts past a worker rollout, check that the worker runs with --namespace",
				"namespace", t.Namespace, "workflow", t.Name, "attempt", n)
		}
		wf := byName[t.Name]
		if wf == nil && !t.Spec.Suspend {
			var others v1alpha1.Workflow
			err := d.kube.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: t.Spec.WorkflowRef.Name}, &others)
			if client.IgnoreNotFound(err) != nil {
				return Mine{}, err
			}
			if err == nil {
				wf = &others
			}
		}
		r.State, r.Detail = stateOf(&t, wf, latest, closed)
		if c := meta.FindStatusCondition(t.Status.Conditions, "Compiled"); c != nil {
			r.Compiled = string(c.Status) + ": " + c.Message
		}
	}
	for _, r := range items {
		if r.State == "" {
			r.State, r.Detail = StateSuperseded, "its trigger is gone; apply it again, or delete it"
		}
	}
	tools, err := d.listTools(ctx, agent, opts)
	if err != nil {
		return Mine{}, err
	}
	return Mine{Items: sorted(items), Tools: sorted(tools)}, nil
}

// listTools joins the agent's RemoteMCPServers, which are live, with its approvals, which
// are the only record of a tool that waits. A cluster without kagent's CRD has no live tools.
func (d *directApply) listTools(ctx context.Context, agent string, opts []client.ListOption) (map[string]*Receipt, error) {
	tools := map[string]*Receipt{}
	var servers unstructured.UnstructuredList
	servers.SetGroupVersionKind(toolGVK)
	if err := d.kube.List(ctx, &servers, opts...); err != nil && !meta.IsNoMatchError(err) {
		return nil, err
	}
	for _, s := range servers.Items {
		item(tools, s.GetName()).State = StateLive
	}
	err := d.eachToolApproval(ctx, agent, "ExecutionStatus = 'Running'", func(name string, _ *commonpb.WorkflowExecution) error {
		r := item(tools, name)
		r.Detail = "a change waits for approval in the inbox"
		if r.State == "" {
			r.State, r.Detail = StatePending, "created once approved in the inbox"
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	closed := "(ExecutionStatus = 'Failed' OR (ExecutionStatus = 'Terminated' AND TaskQueue = '" + retiredQueue + "'))"
	err = d.eachToolApproval(ctx, agent, closed, func(name string, run *commonpb.WorkflowExecution) error {
		state, detail, err := closedToolApproval(ctx, d.temporal, run)
		if state != "" {
			r := item(tools, name)
			if r.State != StateLive {
				r.State = state
			}
			r.Detail = detail
		}
		return err
	})
	return tools, err
}

// eachToolApproval calls fn with the name and run of each of the agent's tool approvals that
// match the visibility query.
func (d *directApply) eachToolApproval(ctx context.Context, agent, query string, fn func(name string, run *commonpb.WorkflowExecution) error) error {
	prefix := toolApprovalID(d.namespace, agent, "")
	req := &workflowservice.ListWorkflowExecutionsRequest{Query: "WorkflowType = '" + ToolApprovalWorkflowName + "' AND WorkflowId STARTS_WITH '" + prefix + "' AND " + query}
	for {
		resp, err := d.temporal.ListWorkflow(ctx, req)
		if err != nil {
			return err
		}
		for _, e := range resp.GetExecutions() {
			name, ok := strings.CutPrefix(e.GetExecution().GetWorkflowId(), prefix)
			if !ok || strings.Contains(name, "/") {
				continue
			}
			if err := fn(name, e.GetExecution()); err != nil {
				return err
			}
		}
		if req.NextPageToken = resp.GetNextPageToken(); len(req.NextPageToken) == 0 {
			return nil
		}
	}
}

// closedToolApproval reports a tool approval that closed without a decision: the upgrade
// that retired its task queue terminated it, or it failed, as when the cluster refused the
// approved tool. It reports nothing for a run that a later one of its ID replaced.
// TestAToolApprovalClosedAtTheUpgradeAsksTheAgentToApplyAgain and
// TestAToolTheClusterRefusesIsReportedNotApplied show this.
func closedToolApproval(ctx context.Context, temporal Approvals, run *commonpb.WorkflowExecution) (State, string, error) {
	latest, err := latestRun(ctx, temporal, run.GetWorkflowId())
	if err != nil || latest == nil || latest.WorkflowExecution.RunID != run.GetRunId() {
		return "", "", err
	}
	e, err := closeEvent(ctx, temporal, latest)
	if err != nil {
		return "", "", err
	}
	if retiredClose(e) {
		return StateSuperseded, retiredDetail, nil
	}
	if msg := failureOf(e); msg != "" {
		return StateRejected, "the requested spec was not applied: " + msg, nil
	}
	return "", "", nil
}

// closeEvent reads the close event of run, or returns nil while run is open.
func closeEvent(ctx context.Context, temporal Approvals, run *temporalclient.WorkflowExecutionDescription) (*historypb.HistoryEvent, error) {
	if run == nil || running(run) {
		return nil, nil
	}
	events := temporal.GetWorkflowHistory(ctx, run.WorkflowExecution.ID, run.WorkflowExecution.RunID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !events.HasNext() {
		return nil, nil
	}
	return events.Next()
}

// retiredClose reports whether the upgrade that retired the approvals' task queue closed the
// run.
func retiredClose(e *historypb.HistoryEvent) bool {
	return e.GetWorkflowExecutionTerminatedEventAttributes().GetReason() == retiredReason
}

// failureOf is the message of the innermost cause of a failed run's close event, or "".
func failureOf(e *historypb.HistoryEvent) string {
	f := e.GetWorkflowExecutionFailedEventAttributes().GetFailure()
	if f == nil {
		return ""
	}
	for f.GetCause() != nil {
		f = f.GetCause()
	}
	return f.GetMessage()
}

// SubmitTool refuses a takeover, dry-runs the tool so schema and policy errors come back
// before a person sees it, returns live for an unchanged live tool, and otherwise opens an
// approval that creates the tool once a person approves it. Nothing reaches the cluster
// before then. Submitting again replaces the agent's open approval for the name. It
// withdraws that approval before it compares the specs, and starts over if the approval
// changed the tool meanwhile, as TestAskingForTheLiveSpecDuringAnApprovedWriteKeepsIt shows.
func (d *directApply) SubmitTool(ctx context.Context, agent string, t Tool) (Receipt, error) {
	obj, err := t.object()
	if err != nil {
		return Receipt{}, err
	}
	have := &unstructured.Unstructured{}
	have.SetGroupVersionKind(toolGVK)
	exists, err := owned(ctx, d.kube, agent, obj, have)
	if err != nil {
		return Receipt{}, err
	}
	if err := handOver(ctx, d.kube, have); err != nil {
		return Receipt{}, lost(ctx, d.kube, agent, err, obj)
	}
	// The dry run also fills in the schema's defaults, so the specs compare like with like.
	if err := dryWrite(ctx, d.kube, obj, have); err != nil {
		return Receipt{}, lost(ctx, d.kube, agent, err, obj)
	}
	id := toolApprovalID(d.namespace, agent, t.Name)
	run, err := d.withdrawTool(ctx, id)
	if err != nil {
		return Receipt{}, err
	}
	again := &unstructured.Unstructured{}
	again.SetGroupVersionKind(toolGVK)
	if _, err := owned(ctx, d.kube, agent, obj, again); err != nil {
		return Receipt{}, err
	}
	if again.GetResourceVersion() != have.GetResourceVersion() {
		return d.SubmitTool(ctx, agent, t)
	}
	if exists && equality.Semantic.DeepEqual(have.Object["spec"], obj.Object["spec"]) {
		// Asking for the live spec withdraws a change still waiting, as TestDirectMode shows.
		if err := d.closeTool(ctx, id, run, "the live spec was asked for again"); err != nil {
			return Receipt{}, err
		}
		return Receipt{Name: t.Name, State: StateLive, Detail: "unchanged"}, nil
	}
	if err := d.closeTool(ctx, id, run, "a new request replaced it"); err != nil {
		return Receipt{}, err
	}
	_, err = d.temporal.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{
		ID:                       id,
		TaskQueue:                engine.TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}, ToolApprovalWorkflowName, ToolRequest{Tool: t, Policy: d.policy})
	if _, opened := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); opened {
		// Another call opened an approval after the withdrawal.
		return d.SubmitTool(ctx, agent, t)
	}
	if err != nil {
		return Receipt{}, fmt.Errorf("the approval could not be opened: %w", err)
	}
	return Receipt{Name: t.Name, State: StatePending, Detail: "created once " + approversOf(d.policy) + " approve it in the inbox"}, nil
}

// DeleteTool withdraws and closes the agent's open approval for the tool, then deletes the
// tool if the agent authored it, including one the approval created before the withdrawal,
// as TestDeleteToolDuringAnApprovedWriteLeavesNoTool shows.
func (d *directApply) DeleteTool(ctx context.Context, agent, name string) (Receipt, error) {
	id := toolApprovalID(d.namespace, agent, name)
	run, err := d.withdrawTool(ctx, id)
	if err != nil {
		return Receipt{}, err
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(toolGVK)
	obj.SetNamespace(d.namespace)
	obj.SetName(name)
	exists, err := owned(ctx, d.kube, agent, obj, obj)
	if errors.Is(err, ErrNotYours) {
		return Receipt{}, notYours(name)
	}
	if err != nil && !meta.IsNoMatchError(err) {
		return Receipt{}, err
	}
	if err := d.closeTool(ctx, id, run, "tool deleted"); err != nil {
		return Receipt{}, err
	}
	if !exists && run == "" {
		return Receipt{}, notYours(name)
	}
	if exists {
		uid := obj.GetUID()
		if err := client.IgnoreNotFound(d.kube.Delete(ctx, obj, client.Preconditions{UID: &uid})); err != nil {
			return Receipt{}, lost(ctx, d.kube, agent, err, obj)
		}
	}
	return Receipt{Name: name, State: StateDeleted}, nil
}

// withdrawTool sends withdrawToolUpdate to the tool approval id and returns the run it
// reached, or "" when none is open. It fails after a minute, when no worker runs the
// approval or its CreateTool runs or retries that long, as
// TestADeleteToolNoWorkerAnswersSaysTryAgain and
// TestADeleteToolThatOutlastsTheApprovedWriteSaysTryAgain show. A worker from before the update
// rejects it, and closeTool then terminates the run, as TestDeleteToolWithAnOldWorker shows. When
// it can't describe such a run for that minute, the error says so, as
// TestADeleteToolThatCantDescribeAnOldWorkersApprovalSaysSo shows.
func (d *directApply) withdrawTool(ctx context.Context, id string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	creating := false
	var undescribed error
	for {
		h, err := d.temporal.UpdateWorkflow(ctx, temporalclient.UpdateWorkflowOptions{
			WorkflowID: id, UpdateName: withdrawToolUpdate, WaitForStage: temporalclient.WorkflowUpdateStageCompleted})
		if err == nil {
			err = h.Get(ctx, nil)
		}
		rejected, _ := errors.AsType[*temporal.ApplicationError](err)
		_, none := errors.AsType[*serviceerror.NotFound](err)
		switch {
		case err == nil:
			return h.RunID(), nil
		case none:
			return "", nil
		case rejected != nil && rejected.Type() == toolBeingCreated:
			creating, undescribed = true, nil
		// The SDK rejects an update the workflow has no handler for with a plain error that
		// says so, as go.temporal.io/sdk internal/internal_update.go does in v1.53.0.
		case rejected != nil && strings.HasPrefix(rejected.Message(), "unknown update "+withdrawToolUpdate+"."):
			// A terminate doesn't stop a CreateTool the old worker started, so wait for it to
			// end, and wait too when the describe fails, as
			// TestDeleteToolDuringAnOldWorkersWriteLeavesNoTool and
			// TestDeleteToolThatCantReadAnOldWorkersApprovalLeavesNoTool show.
			run, err := d.temporal.DescribeWorkflow(ctx, id, h.RunID())
			if err == nil && !writingTool(run) {
				return h.RunID(), nil
			}
			// A describe cut off by the minute after one showed the write says nothing new.
			if err == nil || ctx.Err() == nil || !creating {
				undescribed = err
			}
			creating = true
		case ctx.Err() == nil:
			return "", fmt.Errorf("the waiting approval could not be withdrawn; try again: %w", err)
		case !creating:
			return "", errors.New("no worker answered within a minute; try again")
		}
		select {
		case <-ctx.Done():
			if undescribed != nil {
				d.logger.WarnContext(ctx, "could not describe an old worker's tool approval", "approval", id, "error", undescribed)
				return "", errors.New("couldn't check whether the approved tool is being written; try again")
			}
			return "", errors.New("the approved tool is still being created; try again")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// writingTool reports whether an attempt of the approval's CreateTool may be running on a
// worker. That includes one an operator paused, as
// TestDeleteToolDuringAPausedOldWorkersWriteLeavesNoTool shows.
func writingTool(run *temporalclient.WorkflowExecutionDescription) bool {
	for _, a := range run.RawResponse.GetPendingActivities() {
		if a.GetActivityType().GetName() != "CreateTool" {
			continue
		}
		switch a.GetState() {
		case enumspb.PENDING_ACTIVITY_STATE_STARTED, enumspb.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED, enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED:
			return true
		}
	}
	return false
}

// closeTool terminates run, a tool approval withdrawTool withdrew. An approval another call
// opened after the withdrawal stays open.
func (d *directApply) closeTool(ctx context.Context, id, run, reason string) error {
	if run == "" {
		return nil
	}
	err := d.temporal.TerminateWorkflow(ctx, id, run, reason)
	if _, closed := errors.AsType[*serviceerror.NotFound](err); closed {
		return nil
	}
	return err
}

// attempts is the attempt of the approval's pending workflow task, which climbs while the
// worker fails it.
func attempts(run *temporalclient.WorkflowExecutionDescription) int32 {
	if !running(run) {
		return 0
	}
	return run.RawResponse.GetPendingWorkflowTask().GetAttempt()
}

// settling is the approval's Settle activity, which runs once the approvers decide, or nil.
func settling(run *temporalclient.WorkflowExecutionDescription) *workflowpb.PendingActivityInfo {
	for _, a := range run.RawResponse.GetPendingActivities() {
		if a.GetActivityType().GetName() == settleActivity {
			return a
		}
	}
	return nil
}

// stateOf reports a suspended trigger's open approval ahead of the Approved condition. It
// reports the latest approval that failed or was terminated only when it closed after the
// condition's LastTransitionTime. TestStateOf shows both, and
// TestAFailedApprovalAfterARejectionReportsTheFailure,
// TestAnApprovalTerminatedAfterARejectionIsReported and
// TestAStaleSettleDoesNotHideANewerFailure show the second on a Temporal server.
func stateOf(t *v1alpha1.WorkflowTrigger, wf *v1alpha1.Workflow, latest *temporalclient.WorkflowExecutionDescription, closed *historypb.HistoryEvent) (State, string) {
	if !t.Spec.Suspend {
		if wf != nil {
			err := compiler.CheckApproved(t, wf)
			if err != nil && wf.Labels[AuthoredBy] != t.Labels[AuthoredBy] {
				return StateSuperseded, "live, but it runs nothing: " + err.Error()
			}
			if err != nil {
				return StateSuperseded, "live, but it runs nothing until the open approval is decided, or apply it again if none is open: " + err.Error()
			}
		}
		return StateLive, ""
	}
	if n := attempts(latest); n > 2 {
		return StatePending, fmt.Sprintf("suspended, and the worker has failed %d times to run the approval, so it may not be in the inbox yet. "+
			"A worker mid-rollout does this for a few minutes. If it lasts, ask the operator to check that the worker runs with --namespace", n-1)
	}
	if running(latest) {
		a := settling(latest)
		if a == nil {
			return StatePending, "suspended until approved in the inbox"
		}
		if a.GetAttempt() > 1 {
			return StatePending, fmt.Sprintf("suspended while the decision in the inbox is recorded on the trigger; attempt %d failed with: %s",
				a.GetAttempt()-1, a.GetLastFailure().GetMessage())
		}
		return StatePending, "suspended while the decision in the inbox is recorded on the trigger"
	}
	c := meta.FindStatusCondition(t.Status.Conditions, ApprovedCondition)
	if closed != nil && (c == nil || closed.GetEventTime().AsTime().After(c.LastTransitionTime.Time)) {
		if retiredClose(closed) {
			return StateSuperseded, retiredDetail
		}
		if failed := failureOf(closed); failed != "" {
			return StateRejected, "suspended, because its approval failed: " + failed + "; apply it again once that is fixed"
		}
		if closed.GetWorkflowExecutionTerminatedEventAttributes() != nil {
			return StateSuperseded, "suspended, and its approval closed without a decision; apply it again to ask for approval"
		}
	}
	if c == nil || c.Status != metav1.ConditionFalse || c.ObservedGeneration != t.Generation {
		return StateSuperseded, "suspended, and no approval is open; apply it again to ask for approval"
	}
	switch c.Reason {
	case "TimedOut":
		return StateTimedOut, c.Message
	case "Superseded":
		return StateSuperseded, c.Message
	}
	return StateRejected, c.Message
}

// owned reads the object key names into into and reports whether it exists. One that exists
// without agent's label is ErrNotYours.
func owned(ctx context.Context, kube client.Reader, agent string, key, into client.Object) (bool, error) {
	err := kube.Get(ctx, client.ObjectKeyFromObject(key), into)
	if err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if into.GetLabels()[AuthoredBy] != agent {
		return true, fmt.Errorf("%s %q: %w", into.GetObjectKind().GroupVersionKind().Kind, key.GetName(), ErrNotYours)
	}
	return true, nil
}

// apply server-side applies obj as fieldOwner and reads the server's answer back into it.
func apply(ctx context.Context, kube client.Client, obj client.Object, opts ...client.ApplyOption) error {
	u, err := authored(obj)
	if err != nil {
		return err
	}
	opts = append(opts, client.FieldOwner(fieldOwner), client.ForceOwnership)
	return answer(obj, u, kube.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), opts...))
}

// write writes obj as fieldOwner and reads the server's answer back into it. read is what
// owned found under obj's name. When it found nothing, write creates obj, and runs owned
// again if another object took the name meanwhile, as
// TestAToolNameTakenBetweenTheReadAndTheWriteStaysItsAuthors and
// TestAToolNameTakenTwiceAroundADeleteStaysItsAuthors show. Otherwise the apply carries
// read's UID, so it fails on an object deleted and created again meanwhile, as
// TestAToolDeletedAndTakenBetweenTheReadAndTheWriteStaysItsNewAuthors shows.
func write(ctx context.Context, kube client.Client, obj, read client.Object) error {
	u, err := authored(obj)
	if err != nil {
		return err
	}
	agent := u.GetLabels()[AuthoredBy]
	for i := 0; read.GetUID() == ""; i++ {
		if i == 3 {
			return fmt.Errorf("%s %q: the name keeps changing hands; try again", u.GetKind(), u.GetName())
		}
		err = kube.Create(ctx, u, client.FieldOwner(fieldOwner))
		if err == nil {
			// Submit's untake needs the UID even when the hand-over fails.
			if err := answer(obj, u, nil); err != nil {
				return err
			}
			return lost(ctx, kube, agent, answer(obj, u, handOver(ctx, kube, u)), obj)
		}
		if !apierrors.IsAlreadyExists(err) {
			return answer(obj, u, err)
		}
		if _, err = owned(ctx, kube, agent, obj, read); err != nil {
			return err
		}
	}
	if err := handOver(ctx, kube, read); err != nil {
		return lost(ctx, kube, agent, answer(obj, u, err), obj)
	}
	u.SetUID(read.GetUID())
	err = kube.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(fieldOwner), client.ForceOwnership)
	return lost(ctx, kube, agent, answer(obj, u, err), obj)
}

// dryWrite is a dry run of write that skips the hand-over. It creates obj when read is
// empty, and otherwise applies obj with read's UID. So it fails, as write would, on a name
// another object took after the read, as
// TestASubmittedToolNameTakenAfterTheReadStaysItsAuthors and
// TestAnIdenticalWatchTakenAfterTheReadStaysItsAuthors show. When the same agent created the
// name after the read, dryWrite reads it into read and applies with its UID, as
// TestAWatchTheSameAgentCreatesBetweenTheReadAndTheDryRunTakesTheLaterSpec shows. With a nil
// read, it applies obj to whatever holds the name.
func dryWrite(ctx context.Context, kube client.Client, obj, read client.Object) error {
	if read == nil {
		return apply(ctx, kube, obj, client.DryRunAll)
	}
	u, err := authored(obj)
	if err != nil {
		return err
	}
	if read.GetUID() == "" {
		err := kube.Create(ctx, u, client.DryRunAll, client.FieldOwner(fieldOwner))
		if !apierrors.IsAlreadyExists(err) {
			return answer(obj, u, err)
		}
		if _, err := owned(ctx, kube, u.GetLabels()[AuthoredBy], obj, read); err != nil {
			return err
		}
	}
	u.SetUID(read.GetUID())
	return answer(obj, u, kube.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.DryRunAll, client.FieldOwner(fieldOwner), client.ForceOwnership))
}

// handOver moves the fields a create recorded under fieldOwner's Update entry to its Apply
// entry, so a later apply or dry run that leaves a field out removes it, as
// TestALaterApplyRemovesAFieldTheFirstSet and TestDroppingAFieldFromANewToolAsksForApproval
// show. write, Submit and SubmitTool hand over an object they find with such an entry too,
// as TestAWriteAfterACreateThatStoppedShortRemovesAField,
// TestDroppingAnInputFromAWatchWhoseCreateStoppedShortRemovesIt and
// TestDroppingAFieldFromAToolWhoseCreateStoppedShortAsksForApproval show. The patch names
// the resourceVersion it read. When another write lands first, handOver reads the object's
// metadata again and retries, and leaves obj as it was, as
// TestListMineReportsALiveTriggerThatRunsNothingAsSuperseded shows. It stops when the name
// now holds another object, as TestAHandOverLeavesATakenNameAlone shows.
func handOver(ctx context.Context, kube client.Client, obj client.Object) error {
	gvk, err := apiutil.GVKForObject(obj, v1alpha1.Scheme)
	if err != nil {
		return err
	}
	now := obj
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		patch, err := csaupgrade.UpgradeManagedFieldsPatch(now, sets.New(fieldOwner), fieldOwner)
		if err != nil || patch == nil {
			return err
		}
		patchErr := kube.Patch(ctx, now, client.RawPatch(types.JSONPatchType, patch))
		if !apierrors.IsConflict(patchErr) {
			return patchErr
		}
		m := &metav1.PartialObjectMetadata{}
		m.SetGroupVersionKind(gvk)
		if err := kube.Get(ctx, client.ObjectKeyFromObject(obj), m); err != nil {
			return err
		}
		if m.UID != obj.GetUID() {
			return fmt.Errorf("%q was deleted and created again", obj.GetName())
		}
		now = m
		return patchErr
	})
}

// lost returns ErrNotYours when another author now holds the name of one of objs, and err
// otherwise. So an agent that loses a name to another agent between the read and the write
// gets ErrNotYours whichever check refused the write, as
// TestAWatchNameTakenBetweenTheReadAndTheWriteStaysItsAuthors,
// TestDeletingAToolTakenAfterTheReadLeavesTheNewAuthorsTool and
// TestDeletingAWatchTakenAfterTheReadLeavesTheNewAuthorsWatch show.
func lost(ctx context.Context, kube client.Reader, agent string, err error, objs ...client.Object) error {
	if err == nil {
		return nil
	}
	for _, obj := range objs {
		gvk, gvkErr := apiutil.GVKForObject(obj, v1alpha1.Scheme)
		if gvkErr != nil {
			return errors.Join(err, gvkErr)
		}
		now := &unstructured.Unstructured{}
		now.SetGroupVersionKind(gvk)
		if _, ownErr := owned(ctx, kube, agent, obj, now); errors.Is(ownErr, ErrNotYours) {
			return ownErr
		}
	}
	return err
}

// answer wraps err with u's kind and name, or reads the server's answer in u back into obj.
func answer(obj client.Object, u *unstructured.Unstructured, err error) error {
	if err != nil {
		return fmt.Errorf("%s %q: %w", u.GetKind(), u.GetName(), err)
	}
	return runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, obj)
}

// The apply carries the Workflow's UID, which the API server refuses when no object with it
// exists, so a delete between the two writes leaves nothing behind, as
// TestADeleteBetweenTheWorkflowWriteAndTheMarkWriteLeavesNothing shows.
func coOwnMark(ctx context.Context, kube client.Client, wf *v1alpha1.Workflow) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("Workflow"))
	u.SetNamespace(wf.Namespace)
	u.SetName(wf.Name)
	u.SetUID(wf.UID)
	u.SetAnnotations(map[string]string{v1alpha1.ApprovalGatedAnnotation: wf.Annotations[v1alpha1.ApprovalGatedAnnotation]})
	if err := kube.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(markOwner), client.ForceOwnership); err != nil {
		return fmt.Errorf("%s %q: %w", u.GetKind(), wf.Name, err)
	}
	return nil
}

// authored is obj with its kind and only the fields an author writes. A dry run leaves the
// server's bookkeeping on obj, and neither an apply nor a file may carry it.
func authored(obj client.Object) (*unstructured.Unstructured, error) {
	gvk, err := apiutil.GVKForObject(obj, v1alpha1.Scheme)
	if err != nil {
		return nil, err
	}
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: content}
	u.SetGroupVersionKind(gvk)
	unstructured.RemoveNestedField(u.Object, "status")
	for _, field := range []string{"creationTimestamp", "managedFields", "resourceVersion", "uid", "generation"} {
		unstructured.RemoveNestedField(u.Object, "metadata", field)
	}
	return u, nil
}

func approversOf(p ir.Policy) string {
	names := slices.Clone(p.Users)
	for _, g := range p.Groups {
		names = append(names, "group "+g)
	}
	return strings.Join(names, ", ")
}
