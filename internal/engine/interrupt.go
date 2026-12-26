package engine

import (
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// InterruptUpdate is the Temporal update that ends the turn of the agent that works, so that it gets a
// waiting message now. Its argument is the Number of that message's MessageReceipt. ErrInterrupting refuses
// a press while an earlier one ends the turn, and the agent gets the message all the same.
const InterruptUpdate = "interrupt"

// interruptSignal has an AgentStep end its turn.
const interruptSignal = "interrupt"

const interruptedTurn = `The person interrupted you to send a new message. They did not refuse any tool call. The call that was running was cut off, so it may have done part of its work. A command you started may still be running, so check before you start it again. Check the files it touches, and run it again if its step is still needed. If you had asked a question or for an approval and got no answer, that was withdrawn, so ask again if you still need it. Then finish the rest of the original task, except where the new message changes it.

Their message is the last one in the data below. The original task follows, and what you did for it before the interruption still counts.

`

// setInterruptHandler accepts InterruptUpdate for a message that waits for the agent at work. The turn is
// then cut off, or it ended first, and in both cases the message gets the next one.
func (r *runner) setInterruptHandler(ctx workflow.Context) error {
	return workflow.SetUpdateHandlerWithOptions(ctx, InterruptUpdate,
		func(ctx workflow.Context, _ int) error {
			r.messages.pressed = true
			// A turn that has just ended takes no signal, and needs none.
			_ = r.working.SignalChildWorkflow(ctx, interruptSignal, nil).Get(ctx, nil)
			return nil
		},
		workflow.UpdateHandlerOptions{Validator: func(ctx workflow.Context, number int) error {
			takes := r.now != nil && workflow.Now(ctx).Before(r.now.messagesUntil)
			if r.stopping() || !takes || !slices.Contains(r.messages.numbers(), number) {
				return rejection(ErrNothingToInterrupt, "no agent works that would get message %d when its turn ends", number)
			}
			if r.messages.pressed {
				return rejection(ErrInterrupting, "the agent is being interrupted already")
			}
			return nil
		}},
	)
}

// interruption is what an AgentStep knows of an interrupt. ctx is the turn's own, which ends when kagent
// has canceled the turn's task.
type interruption struct {
	ctx   workflow.Context
	heard bool
}

// listen cancels the task of opened when the run says so. The step then goes by what the task came to,
// so a reply that was faster counts (TestAReplyThatBeatsTheInterrupt).
func listen(ctx workflow.Context, in AgentStepInput, opened *TaskRef, deadline time.Time) *interruption {
	turn, end := workflow.WithCancel(ctx)
	i := &interruption{ctx: turn}
	workflow.Go(ctx, func(ctx workflow.Context) {
		workflow.GetSignalChannel(ctx, interruptSignal).Receive(ctx, nil)
		i.heard = true
		workflowSpan(ctx).SetAttributes(interruptedAttr.Bool(true))
		if workflow.Await(ctx, func() bool { return opened.TaskID != "" }) != nil {
			return
		}
		o := cancelTaskOptions
		// kagent answers once the turn has ended, which can take longer than one attempt.
		o.ScheduleToCloseTimeout = max(deadline.Sub(workflow.Now(ctx)), time.Second)
		o.RetryPolicy = &temporal.RetryPolicy{MaximumInterval: 10 * time.Second}
		var a *Activities
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, o), a.CancelTask, in.Namespace, in.Agent, opened.TaskID, opened.Tenant).Get(ctx, nil); err != nil {
			workflow.GetLogger(ctx).Warn("could not interrupt the agent, so the message waits for the end of its turn", "task", opened.TaskID, "error", err)
			return
		}
		end()
	})
	return i
}

// cut says that the interrupt ended i.ctx, and not a stop of the step. The step then reads its task on ctx.
func (i *interruption) cut(ctx workflow.Context) bool {
	if i.ctx.Err() == nil || ctx.Err() != nil {
		return false
	}
	i.ctx = ctx
	return true
}
