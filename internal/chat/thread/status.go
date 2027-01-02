package thread

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	// statusEvery is how often the thread says again what an agent does, before the chat service takes it away.
	statusEvery = time.Minute
	// statusTimes is how often it says one text, which is a week.
	statusTimes = 7 * 24 * 60
	// unreadFor is how long a read may fail before the thread stops saying that an agent works.
	unreadFor = time.Minute

	statusReply    = "is working on a reply..."
	statusStarting = "is starting..."
	statusReading  = "is reading your message..."
	statusWorking  = "is working: "
)

// atWork is what an agent does for the thread, and the trace that it is in, or "" while the thread waits for a person
// or an event, or for nothing. It is "" too while nobody can read that (TestNoStatusWithoutARead).
func (t *thread) atWork() (text, cause string) {
	if t.unread() {
		return "", ""
	}
	if t.Run == "" {
		turn := t.turn()
		if len(t.Asked) > 0 && !ended(turn) && (turn == nil || !slices.ContainsFunc(t.talk.Tasks, func(item inbox.TaskItem) bool { return t.Asked[0].asks(item.ID) })) {
			return statusReply, t.Asked[0].Cause
		}
		return "", ""
	}
	if t.run == nil || !t.Closed.IsZero() || t.over() {
		return "", ""
	}
	if i := slices.IndexFunc(t.Owed, func(r Reply) bool {
		turn, seen := t.turns[r.Turn]
		return r.Turn > 0 && (!seen || !ended(&turn))
	}); i >= 0 {
		return statusReply, t.Owed[i].Cause
	}
	if reads(*t.run) != "" {
		return statusReading, t.cause
	}
	step := t.run.Current()
	switch {
	case step != nil && step.Agents > 0:
		return statusWorking + named(t.run.Descriptions, step.Name), t.cause
	case len(t.run.Steps) == 0:
		return statusStarting, t.cause
	}
	return "", ""
}

// keepStatus shows what atWork says, and takes it away once nobody works. It isn't busy, so that no post waits for it
// (TestAStuckStatus). A thread that continues as new leaves the text, which the next execution or the chat service
// takes away. A look at an agent's work that ends when nobody works sets stale, because its last post can have said
// that the agent works (TestAStatusIsTakenAwayAfterTheLastLook).
func (t *thread) keepStatus(ctx workflow.Context) {
	var a *Activities
	clear := func(ctx workflow.Context, cause string) {
		_ = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.ShowStatus, Call[chat.StatusCall]{Place: t.in.Place, Call: chat.StatusCall{Place: t.in.Place}, Cause: cause}).Get(ctx, nil)
		t.status = false
	}
	for {
		var text, cause string
		if workflow.Await(ctx, func() bool { text, cause = t.atWork(); return text != "" || t.stale }) != nil {
			return
		}
		if t.stale = false; text == "" {
			clear(ctx, t.cause)
			continue
		}
		sent := t.sent
		t.status = true
		showing, stop := workflow.WithCancel(ctx)
		// An answer from before the cancel would show the text again, so this waits for it.
		shown := workflow.ExecuteActivity(workflow.WithActivityOptions(showing, workflow.ActivityOptions{StartToCloseTimeout: sendFor + answerWait, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: statusTimes}, WaitForCancellation: true}),
			a.ShowStatus, Call[chat.StatusCall]{Place: t.in.Place, Call: chat.StatusCall{Place: t.in.Place, Text: text}, Cause: cause})
		err := workflow.Await(ctx, func() bool { now, _ := t.atWork(); return now != text || t.sent != sent })
		stop()
		if _ = shown.Get(ctx, nil); err != nil {
			return
		}
		if now, _ := t.atWork(); now == "" {
			clear(ctx, cause)
		}
	}
}

// unsampled is ctx in the trace of cause, or in ctx's own when cause has none, with no sampling. A call that goes on
// every few seconds then leaves no span, where its first call did.
func unsampled(ctx context.Context, cause string) context.Context {
	sc := spanContext(cause)
	if !sc.IsValid() {
		sc = trace.SpanContextFromContext(ctx)
	}
	return trace.ContextWithRemoteSpanContext(ctx, sc.WithTraceFlags(sc.TraceFlags().WithSampled(false)))
}

// ShowStatus shows c.Call and then has Temporal call it again after statusEvery, until the workflow cancels it or the
// chat service refuses the text. So it takes no history, and no worker's slot while it waits.
func (a *Activities) ShowStatus(ctx context.Context, c Call[chat.StatusCall]) error {
	callCtx, call, again := ctx, c, activity.GetInfo(ctx).Attempt > 1
	if again {
		// A call a minute for each thread would crowd the traces (TestAStatusLeavesOneTrace).
		callCtx, call.Cause = unsampled(ctx, c.Cause), ""
	}
	out, ok := do(callCtx, a, "status", call, (*chat.Client).Status)
	if !ok {
		out = noBridge
	}
	if again && out.Outcome != chat.Done {
		_, span := caused(ctx, "chat thread status", c.Cause)
		span.SetStatus(codes.Error, string(out.Reason))
		span.End()
	}
	switch {
	case c.Call.Text == "" || out.Outcome == chat.Refused:
		return nil
	case out.Outcome == chat.Done:
		return temporal.NewApplicationErrorWithOptions("the agent may still work", "Again", temporal.ApplicationErrorOptions{NextRetryDelay: statusEvery, Category: temporal.ApplicationErrorCategoryBenign})
	}
	return temporal.NewApplicationErrorWithOptions(string(out.Reason), "Again", temporal.ApplicationErrorOptions{NextRetryDelay: max(out.Wait, statusEvery)})
}
