package authoring

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// ApprovalWorkflowName is the Temporal type of TriggerApproval.
const ApprovalWorkflowName = "TriggerApproval_v1"

// ApprovedCondition is the trigger condition that records the approvers' decision.
const ApprovedCondition = "Approved"

type ApprovalRequest struct {
	ID              string
	Namespace       string
	Name            string
	TriggerUID      types.UID
	TriggerSpecHash string
	Workflow        string
	Agent           string
	Policy          ir.Policy
	// Shown is what the approver reads: the specs that Workflow and TriggerSpecHash pin.
	Shown []kagent.Tool
}

// maxShownSpec bounds each spec in an approval task, keeping the task's memo far under the
// external storage threshold. Check refuses a bigger spec rather than show part of it, as
// TestDirectMode shows.
const maxShownSpec = 16 << 10

// shownWatch is the Workflow and trigger specs as the approver sees them.
func shownWatch(wf *v1alpha1.Workflow, t *v1alpha1.WorkflowTrigger, hash string) ([]kagent.Tool, error) {
	wfArgs, trigArgs, err := shownSpecs(wf, t)
	if err != nil {
		return nil, err
	}
	return []kagent.Tool{
		{ID: compiler.WorkflowVersion(wf), Name: fmt.Sprintf("Workflow %s at generation %d", wf.Name, wf.Generation), Args: wfArgs},
		{ID: hash, Name: "WorkflowTrigger " + t.Name, Args: trigArgs},
	}, nil
}

// shownSpecs leaves out the trigger's suspend, which approving clears.
func shownSpecs(wf *v1alpha1.Workflow, t *v1alpha1.WorkflowTrigger) (wfArgs, trigArgs map[string]any, err error) {
	trig := t.Spec
	trig.Suspend = false
	if wfArgs, err = shownSpec("Workflow", wf.Spec); err != nil {
		return nil, nil, err
	}
	trigArgs, err = shownSpec("WorkflowTrigger", trig)
	return wfArgs, trigArgs, err
}

// shownSpec writes each Unicode format character, such as a right-to-left override, as
// <U+XXXX>, so the approver sees it instead of the text it reorders or hides.
func shownSpec(kind string, spec any) (map[string]any, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(spec); err != nil {
		return nil, err
	}
	var shown strings.Builder
	for _, r := range strings.TrimSuffix(b.String(), "\n") {
		if unicode.Is(unicode.Cf, r) {
			fmt.Fprintf(&shown, "<U+%04X>", r)
		} else {
			shown.WriteRune(r)
		}
	}
	if shown.Len() > maxShownSpec {
		return nil, fmt.Errorf("the %s spec is %d bytes as an approver sees it, the limit is %d", kind, shown.Len(), maxShownSpec)
	}
	var args map[string]any
	return args, json.Unmarshal([]byte(shown.String()), &args)
}

func specHash(spec v1alpha1.WorkflowTriggerSpec) (string, error) {
	spec.Suspend = false
	b, err := json.Marshal(spec)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// approvalID is the one approval a trigger can have open. Starting a new one terminates it.
func approvalID(namespace, name string) string { return "approve/" + namespace + "/" + name }

// settleOptions keep trying through an API server outage, because a decision that never
// reaches the trigger leaves it suspended with no task in the inbox.
var settleOptions = workflow.ActivityOptions{
	ScheduleToCloseTimeout: 24 * time.Hour,
	StartToCloseTimeout:    30 * time.Second,
	RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumInterval: 5 * time.Minute},
}

// TriggerApproval asks the approvers whether a suspended trigger may go live, through the
// engine's human task, and settles their decision on the trigger.
func TriggerApproval(ctx workflow.Context, req ApprovalRequest) error {
	if err := checkNamespace(ctx, req.Namespace); err != nil {
		return err
	}
	// The run ID keeps a replacement's child from colliding with one still being terminated.
	run := workflow.GetInfo(ctx).WorkflowExecution.RunID
	d, err := engine.ExecuteHumanTask(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        approvalID(req.Namespace, req.Name) + "/" + run,
		TaskQueue:         engine.TaskQueue,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	}, engine.TaskInput{
		Namespace: req.Namespace,
		Workflow:  req.Name,
		Step:      "set-live",
		Kind:      engine.KindApproval,
		Title:     "Set " + req.Name + " live?",
		Tools:     req.Shown,
		Policy:    req.Policy,
		Deadline:  req.Policy.Deadline,
		Initiator: req.Agent,
	})
	if err != nil {
		return err
	}
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, settleOptions), settleActivity, req, d, run).Get(ctx, nil)
}

// settleActivity is the Temporal type of Settle. listMine looks for it among an approval's
// pending activities.
const settleActivity = "Settle"

// checkNamespace fails an approval for another namespace before it opens a task in the
// inbox, as TestAnApprovalForAnotherNamespaceNeverReachesTheInbox shows.
func checkNamespace(ctx workflow.Context, namespace string) error {
	var a *Activities
	opts := workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: time.Minute}
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), a.CheckNamespace, namespace).Get(ctx, nil)
}

// Activities settles approvals in the cluster.
type Activities struct {
	Kube     client.Client
	Temporal ApprovalReader
	Logger   *slog.Logger
	// Namespace is the authoring namespace. Settle and CreateTool refuse a request for
	// another one, as TestActivitiesRefuseAnotherNamespace shows.
	Namespace string
}

func (a *Activities) CheckNamespace(_ context.Context, namespace string) error {
	return a.inNamespace(namespace)
}

type ApprovalReader interface {
	DescribeWorkflow(ctx context.Context, workflowID, runID string) (*temporalclient.WorkflowExecutionDescription, error)
}

// The activity retries, and a repeat changes nothing, as TestSettlingADecisionAgainChangesNothing
// shows.
func (a *Activities) Settle(ctx context.Context, req ApprovalRequest, d engine.Decision, run string) error {
	if err := a.inNamespace(req.Namespace); err != nil {
		return err
	}
	logger := cmp.Or(a.Logger, slog.Default()).With("namespace", req.Namespace, "workflow", req.Name, "approval", req.ID, "agent", req.Agent)
	key := client.ObjectKey{Namespace: req.Namespace, Name: req.Name}
	var t v1alpha1.WorkflowTrigger
	if err := a.Kube.Get(ctx, key, &t); apierrors.IsNotFound(err) {
		logger.WarnContext(ctx, "decision ignored: the trigger no longer exists")
		return nil
	} else if err != nil {
		return err
	}
	var wf v1alpha1.Workflow
	if err := client.IgnoreNotFound(a.Kube.Get(ctx, key, &wf)); err != nil {
		return err
	}
	hash, err := specHash(t.Spec)
	if err != nil {
		return err
	}
	open, err := openApproval(ctx, a.Temporal, req.Namespace, req.Name)
	if err != nil {
		return err
	}
	if open == nil || open.WorkflowExecution.RunID != run {
		logger.InfoContext(ctx, "decision ignored: this approval was replaced", "trigger_approval", t.Annotations[ApprovalAnnotation])
		return nil
	}
	if t.UID != req.TriggerUID {
		logger.WarnContext(ctx, "decision ignored: the trigger is not the one the approval was opened for")
		return nil
	}
	if t.Labels[AuthoredBy] != req.Agent {
		logger.WarnContext(ctx, "decision ignored: the trigger is not the agent's", "authored_by", t.Labels[AuthoredBy])
		return nil
	}
	if hash != req.TriggerSpecHash || compiler.WorkflowVersion(&wf) != req.Workflow {
		logger.WarnContext(ctx, "decision ignored: the approval no longer matches the watch in place")
		return refused(recordApproved(ctx, a.Kube, &t, d.DecidedAt, metav1.Condition{Status: metav1.ConditionFalse, Reason: "Superseded",
			Message: "the decision was on an approval that no longer matches this watch; apply it again to ask for approval"}))
	}
	cond := metav1.Condition{}
	switch {
	case d.TimedOut:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "TimedOut", "no decision before the deadline"
	case d.Approved:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, "Approved", "approved by "+d.Responder
	default:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "Rejected", strings.TrimSuffix("rejected by "+d.Responder+": "+d.Reason, ": ")
	}
	orig := t.DeepCopy()
	t.Spec.Suspend = !d.Approved
	if d.Approved {
		metav1.SetMetaDataAnnotation(&t.ObjectMeta, v1alpha1.ApprovedWorkflowAnnotation, req.Workflow)
	}
	if err := a.Kube.Patch(ctx, &t, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		if !isRefused(err) {
			return err
		}
		cond = metav1.Condition{Status: metav1.ConditionFalse, Reason: "Refused", Message: cond.Message + ", but the cluster refused the change: " + err.Error()}
		if recordErr := recordApproved(ctx, a.Kube, orig, time.Now(), cond); recordErr != nil && !isRefused(recordErr) {
			return recordErr
		}
		return temporal.NewNonRetryableApplicationError(cond.Message, "Refused", nil)
	}
	return refused(recordApproved(ctx, a.Kube, &t, d.DecidedAt, cond))
}

// refused makes a write the cluster refused, by RBAC or an admission policy, fail the
// activity at once with the server's message, instead of retrying it for a day.
// TestADecisionTheClusterRefusesFailsAtOnce shows this.
func refused(err error) error {
	if isRefused(err) {
		return temporal.NewNonRetryableApplicationError(err.Error(), "Refused", err)
	}
	return err
}

func isRefused(err error) bool { return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) }

func (a *Activities) inNamespace(namespace string) error {
	if namespace == a.Namespace {
		return nil
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf("the approval is for namespace %q, and this worker settles approvals only in %q", namespace, a.Namespace), "WrongNamespace", nil)
}

// openApproval describes the approval open for the trigger, or returns nil when none is.
func openApproval(ctx context.Context, temporal ApprovalReader, namespace, name string) (*temporalclient.WorkflowExecutionDescription, error) {
	latest, err := latestRun(ctx, temporal, approvalID(namespace, name))
	if err != nil || !running(latest) {
		return nil, err
	}
	return latest, nil
}

// latestRun describes the latest run of the workflow ID id, or returns nil when it has none.
func latestRun(ctx context.Context, temporal ApprovalReader, id string) (*temporalclient.WorkflowExecutionDescription, error) {
	resp, err := temporal.DescribeWorkflow(ctx, id, "")
	if _, none := errors.AsType[*serviceerror.NotFound](err); none {
		return nil, nil
	}
	return resp, err
}

func running(run *temporalclient.WorkflowExecutionDescription) bool {
	return run != nil && run.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
}

// recordApproved sets the Approved condition with LastTransitionTime at, even when the status
// stays the same, so listMine can tell it from a later approval's close. Settle passes the
// time of the decision, so a decision written late still looks older than an approval that
// closed after it, as TestAStaleSettleDoesNotHideANewerFailure and
// TestAFailedApprovalAfterARejectionReportsTheFailure show.
func recordApproved(ctx context.Context, kube client.Client, t *v1alpha1.WorkflowTrigger, at time.Time, cond metav1.Condition) error {
	cond.Type, cond.ObservedGeneration, cond.LastTransitionTime = ApprovedCondition, t.Generation, metav1.NewTime(at)
	orig := t.DeepCopy()
	meta.RemoveStatusCondition(&t.Status.Conditions, ApprovedCondition)
	meta.SetStatusCondition(&t.Status.Conditions, cond)
	return kube.Status().Patch(ctx, t, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// ToolApprovalWorkflowName is the Temporal type of ToolApproval.
const ToolApprovalWorkflowName = "ToolApproval_v1"

// ToolRequest is what a person approves: the whole tool, so what they saw is what lands.
type ToolRequest struct {
	Tool   Tool
	Policy ir.Policy
}

// toolApprovalID is the one approval an agent can have open for a tool name. Agents get
// their own, because no object holds the name while it waits.
func toolApprovalID(namespace, agent, name string) string {
	return "approve-tool/" + namespace + "/" + agent + "/" + name
}

// ToolApproval asks the approvers whether to add a tool and creates it only once they say
// yes, as TestToolApprovalCreatesOnlyOnApproval shows.
func ToolApproval(ctx workflow.Context, req ToolRequest) error {
	var a *Activities
	t, agent := req.Tool, req.Tool.Labels[AuthoredBy]
	withdrawn, creating := false, false
	if err := workflow.SetUpdateHandlerWithOptions(ctx, withdrawToolUpdate, func(workflow.Context) error {
		withdrawn = true
		return nil
	}, workflow.UpdateHandlerOptions{Validator: func() error {
		if creating {
			return temporal.NewApplicationError("the approved tool is being created", toolBeingCreated)
		}
		return nil
	}}); err != nil {
		return err
	}
	var d engine.Decision
	var err error
	done := false
	workflow.Go(ctx, func(ctx workflow.Context) {
		defer func() { done = true }()
		if err = checkNamespace(ctx, t.Namespace); err != nil {
			return
		}
		d, err = engine.ExecuteHumanTask(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:        toolApprovalID(t.Namespace, agent, t.Name) + "/" + workflow.GetInfo(ctx).WorkflowExecution.RunID,
			TaskQueue:         engine.TaskQueue,
			ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
		}, engine.TaskInput{
			Namespace: t.Namespace,
			Workflow:  t.Name,
			Step:      "add-tool",
			Kind:      engine.KindApproval,
			Title:     "Add the tool " + t.Name + " for " + agent + "?",
			Tools:     []kagent.Tool{{ID: t.Name, Name: toolGVK.Kind + " " + t.Name, Args: t.shown()}},
			Policy:    req.Policy,
			Deadline:  req.Policy.Deadline,
			Initiator: agent,
		})
	})
	if err := workflow.Await(ctx, func() bool { return done || withdrawn }); err != nil {
		return err
	}
	if withdrawn {
		return nil
	}
	if err != nil || !d.Approved {
		return err
	}
	creating = true
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, settleOptions), a.CreateTool, req).Get(ctx, nil)
}

// withdrawToolUpdate ends a tool approval before it creates the tool. The run closes in the
// workflow task that accepts it, even while CheckNamespace runs, as
// TestAWithdrawnToolApprovalClosesAtOnce and
// TestAWithdrawalDuringCheckNamespaceClosesTheApproval show. While a
// CreateTool runs, the approval rejects it as toolBeingCreated, so deleteTool and applyTool
// retry and then read the tool the approval wrote, as
// TestDeleteToolDuringAnApprovedWriteLeavesNoTool and
// TestAskingForTheLiveSpecDuringAnApprovedWriteKeepsIt show.
const withdrawToolUpdate = "withdraw"

const toolBeingCreated = "ToolBeingCreated"

// CreateTool applies an approved tool. It leaves alone a tool of that name that another
// author holds, even one created after the check, as TestDirectMode and
// TestAToolNameTakenBetweenTheReadAndTheWriteStaysItsAuthors show.
func (a *Activities) CreateTool(ctx context.Context, req ToolRequest) error {
	if err := a.inNamespace(req.Tool.Namespace); err != nil {
		return err
	}
	obj, err := req.Tool.object()
	if err != nil {
		return err
	}
	have := &unstructured.Unstructured{}
	have.SetGroupVersionKind(toolGVK)
	if _, err = owned(ctx, a.Kube, req.Tool.Labels[AuthoredBy], obj, have); err == nil {
		err = write(ctx, a.Kube, obj, have)
	}
	if errors.Is(err, ErrNotYours) {
		return nil
	}
	return refused(err)
}

// Register adds the approval workflows and their activities to the worker.
func Register(w worker.Registry, a *Activities) {
	w.RegisterWorkflowWithOptions(TriggerApproval, workflow.RegisterOptions{Name: ApprovalWorkflowName})
	w.RegisterWorkflowWithOptions(ToolApproval, workflow.RegisterOptions{Name: ToolApprovalWorkflowName})
	w.RegisterActivityWithOptions(a.Settle, activity.RegisterOptions{Name: settleActivity})
	w.RegisterActivity(a.CheckNamespace)
	w.RegisterActivity(a.CreateTool)
}

// retiredQueue is the task queue the authoring server polled for its approvals before the
// worker took them over.
const retiredQueue = "kagent-workflows-authoring"

// retiredReason terminates an approval left on retiredQueue. listMine looks for it to tell
// the agent to apply a tool again.
const retiredReason = "approvals moved to the worker"

const retiredDetail = "the approval closed when approvals moved to the worker; apply it again to ask for approval"

// CloseRetiredApprovals terminates the approvals still open on retiredQueue, which nothing
// polls. listMine reads the terminate reason and asks the agent to apply again. Visibility
// lists a run a moment after it starts, and an old authoring pod still draining can start
// one, so it repeats a pass every interval until at least atLeast has passed and two passes
// in a row closed nothing. It logs a failed pass and tries again until ctx is done. It
// returns how many it closed. TestApprovalsLeftOnTheRetiredQueueAreClosed and
// TestClosingRetiredApprovalsOutlastsVisibilityLag show this.
func CloseRetiredApprovals(ctx context.Context, temporal Approvals, every, atLeast time.Duration, logger *slog.Logger) (int, error) {
	start := time.Now()
	closed, empty := 0, 0
	for {
		n, err := closeRetiredPass(ctx, temporal, logger)
		closed += n
		switch {
		case err != nil:
			logger.WarnContext(ctx, "closing approvals left on the retired task queue failed; trying again", "error", err)
			empty = 0
		case n == 0:
			empty++
		default:
			empty = 0
		}
		if empty >= 2 && time.Since(start) >= atLeast {
			return closed, nil
		}
		select {
		case <-ctx.Done():
			return closed, errors.Join(ctx.Err(), err)
		case <-time.After(every):
		}
	}
}

// closeRetiredPass terminates each run it lists by its run ID, so a later run of the same ID
// stays open, as TestTheCloseLeavesTheApprovalThatReplacedARetiredOne shows. A run already
// gone counts as closed.
func closeRetiredPass(ctx context.Context, temporal Approvals, logger *slog.Logger) (int, error) {
	req := &workflowservice.ListWorkflowExecutionsRequest{Query: "TaskQueue = '" + retiredQueue + "' AND ExecutionStatus = 'Running'" +
		" AND WorkflowType IN ('" + ApprovalWorkflowName + "','" + ToolApprovalWorkflowName + "')"}
	closed := 0
	var errs []error
	for {
		resp, err := temporal.ListWorkflow(ctx, req)
		if err != nil {
			return closed, errors.Join(append(errs, err)...)
		}
		for _, e := range resp.GetExecutions() {
			id, run := e.GetExecution().GetWorkflowId(), e.GetExecution().GetRunId()
			err := temporal.TerminateWorkflow(ctx, id, run, retiredReason)
			if _, gone := errors.AsType[*serviceerror.NotFound](err); err != nil && !gone {
				errs = append(errs, fmt.Errorf("%s: %w", id, err))
				continue
			}
			closed++
			logger.InfoContext(ctx, "closed an approval left on the retired task queue", "approval", id)
		}
		if req.NextPageToken = resp.GetNextPageToken(); len(req.NextPageToken) == 0 {
			return closed, errors.Join(errs...)
		}
	}
}

// ParseApprovers reads a policy from "users=alice,bob,groups=sre". An item with "=" names the
// list the items after it belong to. At least one user or group is required.
func ParseApprovers(s string, deadline time.Duration) (ir.Policy, error) {
	p := ir.Policy{Deadline: deadline}
	var into *[]string
	for item := range strings.SplitSeq(s, ",") {
		if key, value, ok := strings.Cut(item, "="); ok {
			switch key {
			case "users":
				into = &p.Users
			case "groups":
				into = &p.Groups
			default:
				return p, fmt.Errorf("unknown key %q", key)
			}
			item = value
		}
		if into == nil {
			return p, errors.New(`expected "users=a,b,groups=x"`)
		}
		if item = strings.TrimSpace(item); item != "" {
			*into = append(*into, item)
		}
	}
	if len(p.Users)+len(p.Groups) == 0 {
		return p, errors.New("name at least one user or group")
	}
	return p, nil
}
