package engine

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// endTask ends task and returns it. Without a TaskID, kagent may have one for opening, as when all replies to
// it were lost. kagent returns the saved task for a repeated opening (InteractionService.PrepareSend in
// go/core/internal/service/session/interactions.go at kagent v1.0.1 and v1.1.0), and
// TestSendOpeningWireShape pins that the opening's bytes repeat, so one more send finds the task. When
// kagent never had the opening, the resend creates a task that the agent may start on before it is
// cancelled. Finding the task without a resend is on the roadmap.
func endTask(ctx workflow.Context, opening SendOpeningInput, task TaskRef) (TaskRef, error) {
	var a *Activities
	if task.TaskID == "" {
		var err error
		if task, err = resend(ctx, opening); err != nil {
			return task, err
		}
	}
	return task, workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, cancelTaskOptions), a.CancelTask, opening.Namespace, opening.Agent, task.TaskID, task.Tenant).Get(ctx, nil)
}

func resend(ctx workflow.Context, opening SendOpeningInput) (TaskRef, error) {
	var a *Activities
	var task TaskRef
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, resendOpeningOptions), a.SendOpening, opening).Get(ctx, &task)
	if err == nil {
		traceMessage(ctx, task)
	}
	return task, err
}

// endLeftTask ends the task that an earlier run of the workflow id left, also when the step is stopped.
func endLeftTask(ctx workflow.Context, id string, in AgentStepInput) error {
	ctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	var a *Activities
	opening, task := in.Left.Opening, in.Left.Task
	var err error
	switch {
	case opening.MessageID == "":
		opening, task, err = lastTask(ctx, id, in)
	case opening.Text == "":
		opening.Text, opening.Data = in.Message, in.Data
	}
	outcome := "ended"
	if err == nil {
		task, err = endTask(ctx, opening, task)
		if err != nil && task.TaskID != "" {
			// kagent can't cancel the task of a locked session. A task that waits for an answer isn't at work,
			// and no one answers it anymore (TestLockedSessionIsRetriedInANewSession).
			var snap TaskSnapshot
			once := workflow.WithRetryPolicy(workflow.WithActivityOptions(ctx, cancelTaskOptions), temporal.RetryPolicy{MaximumAttempts: 1})
			if workflow.ExecuteActivity(once, a.AwaitTask, AwaitTaskInput{Namespace: in.Namespace, Agent: in.Agent, TaskID: task.TaskID, Tenant: task.Tenant}).Get(ctx, &snap) == nil {
				err = nil
				if snap.Outcome == OutcomeNeedsHuman {
					outcome = "skipped"
				}
			}
		}
	}
	switch {
	case ErrorType(err) == ErrConversationLost:
		// A session that is gone has no task at work.
		outcome, err = "nothing", nil
	case err != nil:
		outcome = "gave_up"
		kind, what := ErrAgentFailed, "the last attempt's agent may still be at work, and kagent didn't end its task"
		if ErrorType(err) == ErrOpeningRefused {
			kind, what = ErrOpeningRefused, "kagent refused the message that would show whether the last attempt left an agent at work"
		}
		err = finalError(kind, "%s: %s", what, failureText(err))
	}
	workflowSpan(ctx).SetAttributes(leftAttr.String(outcome))
	count(ctx, "kw_agent_last_tasks_total", map[string]string{"namespace": in.Namespace, "agent": in.Agent, "outcome": outcome})
	workflow.GetLogger(ctx).Info("checked that the last agent has stopped", "step", in.Step, "message", opening.MessageID, "task", task.TaskID, "outcome", outcome, "error", err)
	return err
}

// lastTask finds what a terminated run of the workflow id sent last: the opening, the opening of a fresh session, or
// the message that asks for a lost reply. The last one comes without its task. When kagent doesn't answer,
// lastTask fails, and the next attempt looks again (TestASearchForATerminatedAttemptsTaskCanFail).
func lastTask(ctx workflow.Context, id string, in AgentStepInput) (SendOpeningInput, TaskRef, error) {
	var a *Activities
	opening := firstOpening(id, in)
	err := pinOpening(ctx, &opening)
	if err != nil {
		return opening, TaskRef{}, err
	}
	task, err := resend(ctx, opening)
	if ErrorType(err) == ErrConversationLost && !in.FailOnMissing {
		opening = freshOpening(id, opening)
		if err = pinOpening(ctx, &opening); err == nil {
			task, err = resend(ctx, opening)
		}
	}
	if err != nil {
		return opening, task, err
	}
	err = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToCloseTimeout: resendOpeningOptions.ScheduleToCloseTimeout,
		StartToCloseTimeout:    time.Minute,
		RetryPolicy:            &temporal.RetryPolicy{NonRetryableErrorTypes: []string{errNoChange}},
	}), a.AwaitTask, AwaitTaskInput{Namespace: in.Namespace, Agent: in.Agent, TaskID: task.TaskID, Tenant: task.Tenant}).Get(ctx, nil)
	if replyLost(err) {
		return replyOpening(id, in, task), TaskRef{}, nil
	}
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && (app.NonRetryable() || app.Type() == errNoChange) {
		return opening, task, nil
	}
	return opening, task, err
}

// leaves is err with what the step left in its details.
func leaves(err error, left Left) error {
	message := err.Error()
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		message = app.Message()
	}
	return temporal.NewApplicationErrorWithOptions(message, ErrorType(err), temporal.ApplicationErrorOptions{NonRetryable: !retryable(err), Details: []any{left}})
}

// leftTurn is a turn whose task may still run. child is its workflow's ID, and in.Left what it left.
type leftTurn struct {
	child string
	in    AgentStepInput
}

// leftBy is what the turn child left when it ended with err, or nil when its task is over.
func leftBy(child string, in AgentStepInput, err error) *leftTurn {
	in.Left = new(Left)
	if _, terminated := errors.AsType[*temporal.TerminatedError](err); terminated {
		return &leftTurn{child, in}
	}
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && app.Details(in.Left) == nil && in.Left.Opening.MessageID != "" {
		return &leftTurn{child, in}
	}
	return nil
}

// endLeft ends the task of left, so that two agents of a run's step don't work at once
// (TestARetryEndsTheTaskTheLastAttemptLeft). It runs the turn's workflow again, because an opening's message ID
// comes from the workflow's ID.
func (r *runner) endLeft(ctx workflow.Context, sc *scope, left *leftTurn) error {
	if left == nil {
		return nil
	}
	r.now.messagesUntil = time.Time{}
	r.now.Ending++
	r.changed(false)
	turn, err := r.startAgent(ctx, sc, left.child, left.in)
	if err == nil {
		err = turn.Get(ctx, nil)
		r.promised -= MaxReplyBytes
	}
	r.now.Ending--
	r.changed(false)
	return err
}
