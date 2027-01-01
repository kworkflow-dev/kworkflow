package thread

import (
	"context"
	"slices"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const scope = "github.com/kworkflow-dev/kworkflow/internal/chat/thread"

// traceKey names the trace in a log line, as tracing.LogHandler does. A workflow's logger has no context to take it from.
const traceKey = "TraceID"

var (
	events, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_thread_events_total",
		metric.WithDescription("What people did in chat threads, by kind and by what became of it."))
	answers, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_run_answers_total",
		metric.WithDescription("Messages in runs' chat threads that a run's agent was asked to answer, by outcome."))
	replies, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_agent_replies_total",
		metric.WithDescription("Messages to the agent of a channel that a chat thread answered, by outcome."))
	gaveUp, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_gave_up_total",
		metric.WithDescription("What a chat thread stopped trying to do, by kind."))
)

// The kinds of kw_chat_gave_up_total.
const (
	lostPost   = "post"
	lostChange = "change"
	// lostRun is a run that the thread may no longer read, so it stands still.
	lostRun = "run"
	// lostReply is the answer of an agent that the thread can't read.
	lostReply = "reply"
	// unordered is a message that the thread took without a read of those before it.
	unordered = "order"
	// lostEvents are messages that the thread had no room for and can't read again.
	lostEvents = "messages"
	// lostPrivate is a note for one person.
	lostPrivate = "private_note"
	// lostChannel is a channel of its own that a run doesn't get, so it shows in the thread where somebody asked.
	lostChannel = "channel"
)

// causeOf is the trace of ctx's span, as a traceparent.
func causeOf(ctx context.Context) string {
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	return c["traceparent"]
}

func spanContext(cause string) trace.SpanContext {
	return trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": cause}))
}

// caused is ctx in the trace of cause, with a span called name that links to the span that ctx had. It
// is how a post stands in the trace of the message that it answers.
func caused(ctx context.Context, name, cause string) (context.Context, trace.Span) {
	var opts []trace.SpanStartOption
	if sc := spanContext(cause); sc.IsValid() {
		opts = append(opts, trace.WithLinks(trace.LinkFromContext(ctx)))
		ctx = trace.ContextWithRemoteSpanContext(ctx, sc)
	}
	return otel.Tracer(scope).Start(ctx, name, opts...)
}

func count(ctx workflow.Context, c metric.Int64Counter, labels ...string) {
	var attrs []attribute.KeyValue
	for pair := range slices.Chunk(labels, 2) {
		attrs = append(attrs, attribute.String(pair[0], pair[1]))
	}
	metrics.InWorkflow(ctx, func() { c.Add(context.Background(), 1, metric.WithAttributes(attrs...)) })
}

// giveUp records that the thread at place stopped trying to do something, in the counter, the log and
// the trace of cause.
func giveUp(ctx workflow.Context, place chat.Place, kind string, why chat.Reason, key, cause string) {
	count(ctx, gaveUp, "kind", kind)
	if workflow.IsReplaying(ctx) {
		return
	}
	_, span := otel.Tracer(scope).Start(trace.ContextWithRemoteSpanContext(context.Background(), spanContext(cause)), "chat give up",
		trace.WithTimestamp(workflow.Now(ctx)), trace.WithAttributes(attribute.String("chat.service", place.Service), attribute.String("chat.channel", place.Channel),
			attribute.String("chat.thread", place.Thread), attribute.String("chat.post", key), attribute.String("chat.gave_up", kind)))
	span.SetStatus(codes.Error, string(why))
	span.End(trace.WithTimestamp(workflow.Now(ctx)))
	workflow.GetLogger(ctx).Error("gave up", "what", kind, "reason", why, "channel", place.Channel, "thread", place.Thread, "post", key, traceKey, span.SpanContext().TraceID())
}
