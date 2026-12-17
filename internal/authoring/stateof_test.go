package authoring

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalclient "go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
)

// TestStateOf covers each branch of what listMine reports for a trigger. The API server
// stores a condition's LastTransitionTime in whole seconds, so decidedAt falls on a whole second.
func TestStateOf(t *testing.T) {
	decidedAt := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	before, after := decidedAt.Add(-time.Minute), decidedAt.Add(time.Minute)

	const gen = 2
	approved := func(status metav1.ConditionStatus, reason, msg string, observed int64) metav1.Condition {
		return metav1.Condition{Type: ApprovedCondition, Status: status, Reason: reason, Message: msg,
			ObservedGeneration: observed, LastTransitionTime: metav1.NewTime(decidedAt)}
	}
	rejected := approved(metav1.ConditionFalse, "Rejected", "rejected by alice: not yet", gen)
	staleRejection := approved(metav1.ConditionFalse, "Rejected", "rejected by alice", gen-1)
	timedOut := approved(metav1.ConditionFalse, "TimedOut", "no decision before the deadline", gen)
	mismatch := approved(metav1.ConditionFalse, "Superseded", "the decision was on an approval that no longer matches this watch; apply it again to ask for approval", gen)
	notOpened := approved(metav1.ConditionFalse, "Superseded", "the approval could not be opened; apply it again to ask for approval", gen)
	clusterRefused := approved(metav1.ConditionFalse, "Refused", "approved by alice, but the cluster refused the change: denied", gen)
	trigger := func(suspend bool, conds ...metav1.Condition) *v1alpha1.WorkflowTrigger {
		tr := &v1alpha1.WorkflowTrigger{Spec: v1alpha1.WorkflowTriggerSpec{Suspend: suspend}, Status: v1alpha1.WorkflowTriggerStatus{Conditions: conds}}
		tr.Generation = gen
		return tr
	}
	pinned := func(version string) *v1alpha1.WorkflowTrigger {
		tr := trigger(false)
		tr.Annotations = map[string]string{v1alpha1.ApprovedWorkflowAnnotation: version}
		return tr
	}
	gated := &v1alpha1.Workflow{Name: "watch", UID: "u", Generation: 3,
		Annotations: map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}}

	run := func(status enumspb.WorkflowExecutionStatus, taskAttempt int32, activities ...*workflowpb.PendingActivityInfo) *temporalclient.WorkflowExecutionDescription {
		return &temporalclient.WorkflowExecutionDescription{Status: status, RawResponse: &workflowservice.DescribeWorkflowExecutionResponse{
			PendingWorkflowTask: &workflowpb.PendingWorkflowTaskInfo{Attempt: taskAttempt}, PendingActivities: activities}}
	}
	open := func(taskAttempt int32, activities ...*workflowpb.PendingActivityInfo) *temporalclient.WorkflowExecutionDescription {
		return run(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, taskAttempt, activities...)
	}
	done := run(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, 0)
	activity := func(name string, attempt int32, failure string) *workflowpb.PendingActivityInfo {
		a := &workflowpb.PendingActivityInfo{ActivityType: &commonpb.ActivityType{Name: name}, Attempt: attempt}
		if failure != "" {
			a.LastFailure = &failurepb.Failure{Message: failure}
		}
		return a
	}

	completed := func(at time.Time) *historypb.HistoryEvent {
		return &historypb.HistoryEvent{EventTime: timestamppb.New(at),
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{}}
	}
	failed := func(at time.Time) *historypb.HistoryEvent {
		return &historypb.HistoryEvent{EventTime: timestamppb.New(at),
			Attributes: &historypb.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &historypb.WorkflowExecutionFailedEventAttributes{
				Failure: &failurepb.Failure{Message: "activity error", Cause: &failurepb.Failure{Message: "the cluster refused the change"}}}}}
	}
	terminated := func(at time.Time, reason string) *historypb.HistoryEvent {
		return &historypb.HistoryEvent{EventTime: timestamppb.New(at),
			Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{
				Reason: reason}}}
	}

	const (
		inInbox      = "suspended until approved in the inbox"
		recording    = "suspended while the decision in the inbox is recorded on the trigger"
		noneOpen     = "suspended, and no approval is open; apply it again to ask for approval"
		failedDetail = "suspended, because its approval failed: the cluster refused the change; apply it again once that is fixed"
		noDecision   = "suspended, and its approval closed without a decision; apply it again to ask for approval"
		hint         = "suspended, and the worker has failed 2 times to run the approval, so it may not be in the inbox yet. " +
			"A worker mid-rollout does this for a few minutes. If it lasts, ask the operator to check that the worker runs with --namespace"
	)

	for _, tc := range []struct {
		name    string
		trigger *v1alpha1.WorkflowTrigger
		wf      *v1alpha1.Workflow
		latest  *temporalclient.WorkflowExecutionDescription
		closed  *historypb.HistoryEvent
		state   State
		detail  string
	}{
		{name: "live without a Workflow", trigger: trigger(false), state: StateLive},
		{name: "live on an ungated Workflow", trigger: trigger(false), wf: &v1alpha1.Workflow{}, state: StateLive},
		{name: "live on the approved version", trigger: pinned("u/3"), wf: gated, state: StateLive},
		{name: "live on a version it was not approved for", trigger: pinned("u/2"), wf: gated, state: StateSuperseded,
			detail: `live, but it runs nothing until the open approval is decided, or apply it again if none is open: workflow "watch" is version u/3, and the trigger was approved for version u/2, so it starts no run; apply it again to ask for approval`},
		{name: "live ignores the Approved condition", trigger: trigger(false, rejected), state: StateLive},

		{name: "open", trigger: trigger(true), latest: open(1), state: StatePending, detail: inInbox},
		{name: "open, two task attempts is under the hint", trigger: trigger(true), latest: open(2), state: StatePending, detail: inInbox},
		{name: "open, three task attempts gives the hint", trigger: trigger(true), latest: open(3), state: StatePending, detail: hint},
		{name: "open, the hint wins over a pending Settle", trigger: trigger(true), latest: open(3, activity(settleActivity, 2, "etcd leader changed")), state: StatePending, detail: hint},
		{name: "open, another activity is not Settle", trigger: trigger(true), latest: open(1, activity("Other", 3, "boom")), state: StatePending, detail: inInbox},
		{name: "open, Settle on its first attempt", trigger: trigger(true), latest: open(1, activity(settleActivity, 1, "")), state: StatePending, detail: recording},
		{name: "open, Settle retrying", trigger: trigger(true), latest: open(1, activity(settleActivity, 2, "etcd leader changed")), state: StatePending,
			detail: recording + "; attempt 1 failed with: etcd leader changed"},
		{name: "open wins over a current rejection", trigger: trigger(true, rejected), latest: open(1), state: StatePending, detail: inInbox},
		{name: "open wins over a current time-out", trigger: trigger(true, timedOut), latest: open(1), state: StatePending, detail: inInbox},
		{name: "a closed run's task attempts give no hint", trigger: trigger(true, rejected), latest: run(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, 5), state: StateRejected, detail: rejected.Message},

		{name: "no run and no condition", trigger: trigger(true), state: StateSuperseded, detail: noneOpen},
		{name: "approved but suspended again", trigger: trigger(true, approved(metav1.ConditionTrue, "Approved", "approved by alice", gen)), state: StateSuperseded, detail: noneOpen},
		{name: "a rejection of an older generation", trigger: trigger(true, staleRejection), state: StateSuperseded, detail: noneOpen},
		{name: "rejected", trigger: trigger(true, rejected), latest: done, state: StateRejected, detail: rejected.Message},
		{name: "timed out", trigger: trigger(true, timedOut), state: StateTimedOut, detail: timedOut.Message},
		{name: "the decision no longer matched", trigger: trigger(true, mismatch), state: StateSuperseded, detail: mismatch.Message},
		{name: "the approval could not be opened", trigger: trigger(true, notOpened), state: StateSuperseded, detail: notOpened.Message},
		{name: "the cluster refused the decision", trigger: trigger(true, clusterRefused), state: StateRejected, detail: clusterRefused.Message},

		{name: "completed after the rejection", trigger: trigger(true, rejected), latest: done, closed: completed(after), state: StateRejected, detail: rejected.Message},
		{name: "completed with no condition", trigger: trigger(true), latest: done, closed: completed(after), state: StateSuperseded, detail: noneOpen},
		{name: "failed after the rejection", trigger: trigger(true, rejected), latest: done, closed: failed(after), state: StateRejected, detail: failedDetail},
		{name: "failed before the rejection", trigger: trigger(true, rejected), latest: done, closed: failed(before), state: StateRejected, detail: rejected.Message},
		{name: "failed at the rejection's time", trigger: trigger(true, rejected), latest: done, closed: failed(decidedAt), state: StateRejected, detail: rejected.Message},
		{name: "failed later in the rejection's second", trigger: trigger(true, rejected), latest: done, closed: failed(decidedAt.Add(500 * time.Millisecond)), state: StateRejected, detail: failedDetail},
		{name: "failed with no condition", trigger: trigger(true), latest: done, closed: failed(after), state: StateRejected, detail: failedDetail},
		{name: "failed after a rejection of an older generation", trigger: trigger(true, staleRejection), latest: done, closed: failed(after),
			state: StateRejected, detail: failedDetail},
		{name: "failed after a time-out", trigger: trigger(true, timedOut), latest: done, closed: failed(after),
			state: StateRejected, detail: failedDetail},
		{name: "retired after the rejection", trigger: trigger(true, rejected), latest: done, closed: terminated(after, retiredReason), state: StateSuperseded, detail: retiredDetail},
		{name: "retired before the rejection", trigger: trigger(true, rejected), latest: done, closed: terminated(before, retiredReason), state: StateRejected, detail: rejected.Message},
		{name: "retired with no condition", trigger: trigger(true), latest: done, closed: terminated(after, retiredReason), state: StateSuperseded, detail: retiredDetail},
		{name: "terminated after the rejection", trigger: trigger(true, rejected), latest: done, closed: terminated(after, "replaced"), state: StateSuperseded, detail: noDecision},
		{name: "terminated before the rejection", trigger: trigger(true, rejected), latest: done, closed: terminated(before, "replaced"), state: StateRejected, detail: rejected.Message},
		{name: "terminated with no condition", trigger: trigger(true), latest: done, closed: terminated(after, "replaced"), state: StateSuperseded, detail: noDecision},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, detail := stateOf(tc.trigger, tc.wf, tc.latest, tc.closed)
			assert.Equal(t, tc.state, state)
			assert.Equal(t, tc.detail, detail)
		})
	}
}
