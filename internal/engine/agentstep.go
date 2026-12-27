package engine

import (
	"cmp"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

var idNamespace = uuid.MustParse("6f1ad1a1-8f3c-4d0a-9d55-6a4f2a1c7e10")

// deterministicID derives a stable A2A message ID, so a retry reuses the same identity.
func deterministicID(name string) string { return uuid.NewSHA1(idNamespace, []byte(name)).String() }

var (
	// kagent dedupes a first send's message ID through the session it creates. It deletes the
	// session, and with it the message ID, once the session's idle TTL passes with no task
	// event. The TTL is seven days by default and may be set to any duration
	// (go/core/pkg/config/defaults.go, go/core/internal/service/session/expiration.go and
	// go/core/internal/database/session_deletion.go at kagent v1.0.1 and v1.1.0).
	sendOpeningOptions = workflow.ActivityOptions{
		ScheduleToCloseTimeout: 15 * time.Minute,
		StartToCloseTimeout:    3 * time.Minute,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumInterval: 30 * time.Second, NonRetryableErrorTypes: []string{ErrSessionBusy}},
	}
	resendOpeningOptions = workflow.ActivityOptions{
		ScheduleToCloseTimeout: 5 * time.Minute,
		StartToCloseTimeout:    sendOpeningOptions.StartToCloseTimeout,
		RetryPolicy:            &temporal.RetryPolicy{NonRetryableErrorTypes: []string{ErrSessionBusy}},
	}
	// deliverAnswerOptions give kagent time to apply an answer and let DeliverAnswer recheck
	// history between attempts, so a lost response is not delivered twice
	// (TestAnswerConflictChecksHistoryAndDoesNotDoubleDeliver). DeliverAnswer
	// bounds its own retries, because a ScheduleToClose would also count time in the task
	// queue and fail a decided answer when no worker runs.
	deliverAnswerOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 3 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 5 * time.Second, MaximumInterval: time.Minute},
	}
	// cancelTaskOptions are short: cancellation runs on a disconnected context after the
	// step has already failed, and a task that is already gone counts as cancelled.
	cancelTaskOptions = workflow.ActivityOptions{
		ScheduleToCloseTimeout: 2 * time.Minute,
		StartToCloseTimeout:    30 * time.Second,
	}
)

// answerMargin is how long before the step's deadline a human task in it closes, so the
// agent has time to act on a timed-out tool approval's "no". A step with less than ten
// times that left keeps a tenth of it instead.
const answerMargin = 5 * time.Minute

// margin is answerMargin, or a tenth of left when that is less.
func margin(left time.Duration) time.Duration { return min(left/10, answerMargin) }

const finishReply = `Your last reply was cut off before it arrived. Everything you did before that is saved and still counts, so don't do any of it again. If you had already done all the work that the message before this one asked for, call no tools. If some of it is left, do only that part now. Then send your complete final reply, in exactly the form that message asked for, with nothing before or after it.`

// pinOpening fixes what every attempt of the opening sends as, so a retry finds the task an
// earlier attempt created.
func pinOpening(ctx workflow.Context, opening *SendOpeningInput) error {
	var a *Activities
	in := SendOpeningInput{Namespace: opening.Namespace, Agent: opening.Agent, ContextID: opening.ContextID, Tenant: opening.Tenant}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, sendOpeningOptions), a.PinOpening, in).Get(ctx, &opening.Tenant); err != nil {
		return err
	}
	opening.Pinned = true
	return nil
}

// AgentStep runs one turn of an agent: one session, one task, any number of human questions. When the
// task's last reply may be lost, it asks the agent once, in a second task, to finish.
func AgentStep(ctx workflow.Context, in AgentStepInput) (res *AgentStepResult, err error) {
	var a *Activities
	span := workflowSpan(ctx)
	if in.Run != "" {
		span.SetAttributes(namespaceAttr.String(in.Namespace), workflowAttr.String(in.Workflow), runAttr.String(in.Run),
			stepAttr.String(in.Step))
	}
	if in.Attempt > 0 {
		span.SetAttributes(attemptAttr.Int(in.Attempt))
	}
	if in.AskedBy != "" {
		span.SetAttributes(askedByAttr.String(in.AskedBy))
	}
	if in.Visit > 0 {
		span.SetAttributes(visitAttr.Int(in.Visit))
	}
	if in.Turn > 0 {
		span.SetAttributes(turnAttr.Int(in.Turn))
	}
	defer func() {
		if err != nil && !temporal.IsCanceledError(err) {
			span.SetAttributes(failureAttr.String(failureType(err)))
		}
	}()
	id := workflow.GetInfo(ctx).WorkflowExecution.ID
	deadline := in.DeadlineAt
	if deadline.IsZero() {
		deadline = workflow.Now(ctx).Add(in.Timeout)
	}

	opening := SendOpeningInput{
		Namespace: in.Namespace,
		Agent:     in.Agent,
		MessageID: deterministicID(id + "/open"),
		Text:      in.Message,
		Data:      in.Data,
		ContextID: in.ContextID,
		Tenant:    in.Tenant,
	}
	ends := in.Left != nil && in.Left.Opening.MessageID != ""
	if ends {
		opening = in.Left.Opening
		if opening.Text == "" {
			opening.Text, opening.Data = in.Message, in.Data
		}
	} else if err := pinOpening(ctx, &opening); err != nil {
		return nil, err
	}
	var opened TaskRef
	turn := listen(ctx, in, &opened, deadline)
	// maybeSent says that kagent may have a task for the opening.
	var maybeSent, askedAgain bool
	send := func(ctx workflow.Context) error {
		err := workflow.ExecuteActivity(ctx, a.SendOpening, opening).Get(ctx, &opened)
		if err == nil {
			traceMessage(ctx, opened)
		}
		return err
	}

	// end ends the step's task. A failed opening may still have created a task whose replies were all lost.
	// kagent returns the saved task for a repeated opening (InteractionService.PrepareSend in
	// go/core/internal/service/session/interactions.go at kagent v1.0.1 and v1.1.0), and
	// TestSendOpeningWireShape pins that the opening's bytes repeat, so one more send finds the task. When
	// kagent never had the opening, the resend creates a task that the agent may start on before it is
	// cancelled. Finding the task without a resend is on the roadmap.
	end := func(ctx workflow.Context) error {
		if opened.TaskID == "" {
			if !maybeSent {
				return nil
			}
			err := send(workflow.WithActivityOptions(ctx, resendOpeningOptions))
			// A session that is gone has no task at work.
			if ErrorType(err) == ErrConversationLost {
				return nil
			}
			if err != nil {
				return err
			}
		}
		ctx = workflow.WithActivityOptions(ctx, cancelTaskOptions)
		err := workflow.ExecuteActivity(ctx, a.CancelTask, in.Namespace, in.Agent, opened.TaskID, opened.Tenant).Get(ctx, nil)
		if err != nil && in.Left != nil {
			// The task of a locked session can't be cancelled, and waits for an answer that no one sends
			// anymore. AwaitTask succeeds only for a task that isn't at work
			// (TestLockedSessionIsRetriedInANewSession, TestATryWaitsWhileTheOldTaskCannotBeEnded).
			ctx = workflow.WithRetryPolicy(ctx, temporal.RetryPolicy{MaximumAttempts: 1})
			if workflow.ExecuteActivity(ctx, a.AwaitTask, AwaitTaskInput{Namespace: in.Namespace, Agent: in.Agent, TaskID: opened.TaskID, Tenant: opened.Tenant}).Get(ctx, nil) == nil {
				return nil
			}
		}
		return err
	}

	// A failed or cancelled step ends its agent task (TestAFailedOpeningCancelsTheTaskItCreated). When it
	// can't, its error says what it left, and the step ends that before its next attempt
	// (TestARetryEndsTheTaskTheLastAttemptLeft).
	defer func() {
		if askedAgain {
			outcome := "recovered"
			switch {
			case temporal.IsCanceledError(err), res != nil && res.Interrupted:
				outcome = "canceled"
			case err != nil:
				outcome = "failed"
				kind := ErrorType(err)
				if _, listed := failures[kind]; !listed {
					kind = ErrAgentFailed
				}
				err = finalError(kind, "the agent's runtime failed before its last reply arrived, and the message that asked the agent to finish failed: %s", failureText(err))
			}
			count(ctx, "kw_agent_lost_replies_total", map[string]string{"namespace": in.Namespace, "agent": in.Agent, "outcome": outcome})
		}
		if err == nil {
			return
		}
		dctx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		cerr := end(dctx)
		if cerr == nil {
			if in.Left != nil {
				res, err = &AgentStepResult{}, nil
			}
			return
		}
		workflow.GetLogger(ctx).Warn("could not end the agent's task", "message", opening.MessageID, "task", opened.TaskID, "error", cerr)
		if in.Left != nil {
			err = finalError(ErrAgentFailed, "the last attempt's agent may still be at work, and kagent didn't end its task: %s", failureText(cerr))
		}
		if !temporal.IsCanceledError(err) {
			left := Left{Opening: opening, Task: opened}
			if opening.Text == in.Message {
				left.Opening.Text, left.Opening.Data = "", nil
			}
			err = leaves(err, left)
		}
	}()
	if ends {
		opened, maybeSent = in.Left.Task, true
		return nil, errEnds
	}

	// kagent may create the task before a cancellation reaches the step, so a send finishes
	// on a disconnected context and the step learns the task ID it has to cancel.
	octx, cancelOpen := workflow.NewDisconnectedContext(ctx)
	defer cancelOpen()
	// open sends the opening until the session takes it or the time for it ends. A busy session
	// stores nothing. So the wait for the next send is on ctx, and a step that is stopped or out of time
	// then leaves no turn behind (TestAStopWhileAgentsWaitForAColleague,
	// TestACleanupAfterSessionBusyLandsNoTurn).
	open := func() error {
		maybeSent = false
		if ctx.Err() != nil {
			return ctx.Err()
		}
		o, retry := sendOpeningOptions, sendOpeningOptions.RetryPolicy
		left := deadline.Sub(workflow.Now(ctx))
		stepEndsFirst := left < o.ScheduleToCloseTimeout
		o.ScheduleToCloseTimeout = min(left, o.ScheduleToCloseTimeout)
		until := workflow.Now(ctx).Add(o.ScheduleToCloseTimeout)
		var err error
		for wait := retry.InitialInterval; o.ScheduleToCloseTimeout > 0; wait = min(2*wait, retry.MaximumInterval) {
			maybeSent = true
			err = send(workflow.WithActivityOptions(octx, o))
			// When Temporal cuts an attempt off, it gives the attempt before it as the cause. kagent
			// may have taken the message then (TestAnOpeningCutOffAfterABusyRefusalCancelsItsTask).
			if ErrorType(err) != ErrSessionBusy || temporal.IsTimeoutError(err) {
				act, ok := errors.AsType[*temporal.ActivityError](err)
				if !ok || !stepEndsFirst || act.RetryState() != enumspb.RETRY_STATE_TIMEOUT {
					return err
				}
				break
			}
			maybeSent = false
			if wait >= until.Sub(workflow.Now(ctx)) {
				break
			}
			if err := workflow.Sleep(ctx, wait); err != nil {
				return err
			}
			o.ScheduleToCloseTimeout = until.Sub(workflow.Now(ctx))
		}
		if !stepEndsFirst {
			return err
		}
		if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
			return finalError(ErrTimedOut, "step exceeded its %s timeout: %s", in.Timeout, app.Message())
		}
		return finalError(ErrTimedOut, "step exceeded its %s timeout", in.Timeout)
	}
	err = open()
	if ErrorType(err) == ErrConversationLost && !in.FailOnMissing {
		workflow.GetLogger(ctx).Warn("the session to continue is gone, so the step opens a new one", "session", in.ContextID, "error", err)
		fresh := opening
		fresh.ContextID, fresh.Tenant, fresh.MessageID, fresh.Pinned = "", false, deterministicID(id+"/open/fresh"), false
		if err = pinOpening(ctx, &fresh); err == nil {
			opening = fresh
			err = open()
		}
	}
	if err != nil {
		return nil, err
	}

	lastKey := ""
	var asks asks
	for {
		remaining := deadline.Sub(workflow.Now(ctx))
		if remaining <= 0 {
			return nil, finalError(ErrTimedOut, "step exceeded its %s timeout", in.Timeout)
		}
		awaitCtx := workflow.WithActivityOptions(turn.ctx, workflow.ActivityOptions{
			ScheduleToCloseTimeout: remaining,
			StartToCloseTimeout:    time.Minute,
			RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, BackoffCoefficient: 1.5, MaximumInterval: time.Minute},
		})
		if in.Left != nil {
			awaitCtx = workflow.WithRetryPolicy(awaitCtx, temporal.RetryPolicy{MaximumAttempts: 1})
		}
		var snap TaskSnapshot
		err := workflow.ExecuteActivity(awaitCtx, a.AwaitTask, AwaitTaskInput{
			Namespace: in.Namespace,
			Agent:     in.Agent,
			TaskID:    opened.TaskID,
			Tenant:    opened.Tenant,
			LastKey:   lastKey,
		}).Get(ctx, &snap)
		if err != nil {
			if turn.cut(ctx) {
				continue
			}
			if ctx.Err() != nil {
				return nil, temporal.NewCanceledError()
			}
			if temporal.IsTimeoutError(err) || ErrorType(err) == errNoChange {
				return nil, finalError(ErrTimedOut, "step exceeded its %s timeout", in.Timeout)
			}
			if askedAgain || !replyLost(err) {
				return nil, err
			}
			if deadline.Sub(workflow.Now(ctx)) <= 0 {
				return nil, finalError(ErrTimedOut, "step exceeded its %s timeout: %s", in.Timeout, failureText(err))
			}
			workflow.GetLogger(ctx).Warn("the agent's last reply may be lost, so the step asks the agent to finish", "task", opened.TaskID, "session", opened.ContextID)
			askedAgain = true
			opening = SendOpeningInput{
				Namespace: in.Namespace,
				Agent:     in.Agent,
				MessageID: deterministicID(id + "/open/reply"),
				Text:      finishReply,
				ContextID: opened.ContextID,
				Tenant:    opened.Tenant,
				Pinned:    true,
			}
			opened = TaskRef{}
			if err := open(); err != nil {
				// A conversation runs a turn again after ErrConversationLost, which would repeat the
				// work (TestASessionLostBeforeTheFollowUpDoesNotRepeatTheTurn).
				if ErrorType(err) == ErrConversationLost {
					return nil, finalError(ErrSessionLost, "%s", failureText(err))
				}
				return nil, err
			}
			continue
		}

		if in.Left != nil {
			return nil, errEnds
		}
		switch snap.Outcome {
		case OutcomeCompleted:
			if askedAgain && snap.Text == "" {
				return nil, finalError(ErrAgentFailed, "the agent sent a blank reply")
			}
			return &AgentStepResult{TaskID: opened.TaskID, ContextID: opened.ContextID, Text: snap.Text, Tenant: opened.Tenant, Asked: asks.asked, Answered: asks.answered}, nil
		case OutcomeEnded:
			if turn.heard && snap.State == kagent.StateCanceled {
				return &AgentStepResult{TaskID: opened.TaskID, ContextID: opened.ContextID, Tenant: opened.Tenant, Asked: asks.asked, Answered: asks.answered, Interrupted: true}, nil
			}
			workflow.GetLogger(ctx).Warn("agent task ended without a reply", "task", opened.TaskID, "session", opened.ContextID, "state", snap.State)
			return nil, finalError(ErrAgentFailed, "agent task ended in %s", snap.State)
		case OutcomeNeedsHuman:
			if in.Policy == nil {
				return nil, finalError(ErrNoPolicy, "agent asked for human input but the step has no policy")
			}
		default:
			return nil, finalError(ErrStepFailed, "unexpected task outcome %q", snap.Outcome)
		}

		key := snap.Request.Key()
		answer, err := asks.ask(turn.ctx, id, in, snap.Request, key, opened.ContextID, deadline)
		if err == nil {
			err = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, deliverAnswerOptions), a.DeliverAnswer, DeliverInput{
				Namespace:  in.Namespace,
				Agent:      in.Agent,
				TaskID:     opened.TaskID,
				Tenant:     opened.Tenant,
				ContextID:  opened.ContextID,
				MessageID:  deterministicID(id + "/answer/" + key),
				RequestKey: key,
				Answer:     answer,
			}).Get(ctx, nil)
		}
		// The answer can find the task canceled before the cancel's own answer comes
		// (TestAnAnswerToATaskThatAnInterruptCanceled).
		cut := turn.cut(ctx) || turn.heard && ErrorType(err) == ErrTaskEnded
		if err != nil && !cut {
			return nil, err
		}
		lastKey = key
	}
}

// errEnds has AgentStep end its task. It doesn't leave the workflow.
var errEnds = errors.New("the step only ends a task")

// leaves is err with what the step left in its details.
func leaves(err error, left Left) error {
	message := err.Error()
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		message = app.Message()
	}
	return temporal.NewApplicationErrorWithOptions(message, ErrorType(err), temporal.ApplicationErrorOptions{NonRetryable: !retryable(err), Details: []any{left}})
}

func askHuman(ctx workflow.Context, id string, in AgentStepInput, req *kagent.Request, key string, stepDeadline time.Time) (kagent.Answer, error) {
	stepLeft := stepDeadline.Sub(workflow.Now(ctx))
	// A question can arrive after the deadline when the workflow task that reads it runs
	// late. Without this, minPositive would drop the spent step time and the task would wait
	// for the policy deadline or the session budget instead.
	if stepLeft <= 0 {
		return kagent.Answer{}, finalError(ErrTimedOut, "step exceeded its %s timeout", in.Timeout)
	}
	stepLeft -= margin(stepLeft)
	task := TaskInput{
		Namespace:         in.Namespace,
		Workflow:          in.Workflow,
		Step:              in.Step,
		Policy:            *in.Policy,
		Initiator:         in.Initiator,
		InitiatorSystem:   in.InitiatorSystem,
		InitiatorUnmapped: in.InitiatorUnmapped,
		Deadline:          minPositive(in.Policy.Deadline, cmp.Or(in.SessionIdleBudget, ir.DefaultSessionIdleBudget), stepLeft),
		Item:              in.Item,
	}
	switch req.Type {
	case kagent.TypeAskUserRequest:
		task.Kind, task.Title, task.Questions = KindQuestion, fmt.Sprintf("%s asks", in.Agent), req.Questions
	case kagent.TypeToolApprovalRequest:
		task.Kind, task.Title, task.Tools = KindToolApproval, fmt.Sprintf("%s wants to run a tool", in.Agent), req.Tools
	default:
		return kagent.Answer{}, finalError(ErrUnanswerable, "unknown human request type %q", req.Type)
	}
	d, err := executeHumanTask(ctx, workflow.ChildWorkflowOptions{
		// Open runs' task IDs use the first 16 hex digits.
		WorkflowID:          fmt.Sprintf("%s/h/%s", id, ids.Short(key)[:16]),
		ParentClosePolicy:   enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		WaitForCancellation: true,
	}, task, in.taskChanged())
	if err != nil {
		return kagent.Answer{}, err
	}

	answer := kagent.Answer{Type: kagent.TypeAskUserResponse, RequestID: req.ID, Answers: d.Answers, Reason: d.Reason}
	if task.Kind == KindToolApproval {
		answer.Type, answer.Approvals = kagent.TypeToolApprovalResponse, map[string]bool{}
		for _, t := range req.Tools {
			answer.Approvals[t.ID] = d.Approved
		}
	}
	if d.TimedOut {
		// A tool approval has a safe default: no. A question has no valid default answer.
		if task.Kind != KindToolApproval || in.Policy.FailOnDeadline {
			return kagent.Answer{}, finalError(ErrHumanDeadline, "no answer before the deadline")
		}
		answer.Reason = "no decision before the deadline"
	}
	return answer, nil
}
