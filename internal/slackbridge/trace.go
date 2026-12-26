package slackbridge

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/url"
	"os"
	"regexp"
	"runtime/debug"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const scope = "github.com/kworkflow-dev/kworkflow/internal/slackbridge"

func start(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(scope).Start(ctx, name, trace.WithAttributes(attrs...))
}

// The outcomes of an event, a click or a command. The first four are also outcomes of
// kw_slack_conversation_messages_total.
const (
	accepted = "accepted"
	refused  = "refused"
	unmapped = "unmapped"
	// unconfirmed means the inbox failed before it said whether it did what the bridge asked.
	unconfirmed = "unconfirmed"
	ignored     = "ignored"
	failed      = "failed"
)

// conclude puts on ctx's span how the event, click or command it traces ended, and why.
func conclude(ctx context.Context, outcome, reason string) {
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("slack.outcome", outcome))
	if reason != "" {
		span.SetAttributes(attribute.String("slack.reason", reason))
	}
	if outcome == unconfirmed || outcome == failed {
		span.SetStatus(codes.Error, reason)
	}
}

// outcomeOf is the outcome of a call to the inbox that returned err.
func outcomeOf(err error) string {
	if unconfirmedBy(err) {
		return unconfirmed
	}
	return refused
}

// fail gives span error status and cause, which names an error without quoting it.
func fail(span trace.Span, cause string) {
	span.SetAttributes(attribute.String("error.type", cause))
	span.SetStatus(codes.Error, cause)
}

// called puts the error of a call that posted or changed a message on its span. It returns err
// with the places in the message that Slack found fault with. Slack's own words can quote the message
// (TestARefusalIsLoggedWithoutItsText).
func called(span trace.Span, err error) error {
	if err == nil {
		return nil
	}
	fail(span, causeOf(err))
	var at []string
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok {
		for _, m := range jsonPointer.FindAllStringSubmatch(strings.Join(e.ResponseMetadata.Messages, "\n"), -1) {
			at = append(at, m[1])
		}
	}
	if len(at) > 0 {
		return fmt.Errorf("%w at %s", err, strings.Join(at, ", "))
	}
	return err
}

var jsonPointer = regexp.MustCompile(`\[json-pointer:([\w/]+)\]`)

// mark is a span for a failure that no other span covers. A log line about the failure takes the
// context it returns, to lead to the span.
func mark(ctx context.Context, name, cause string, attrs ...attribute.KeyValue) context.Context {
	ctx, span := start(ctx, name, attrs...)
	fail(span, cause)
	span.End()
	return ctx
}

var gaveUp, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_gave_up_total",
	metric.WithDescription("What the bridge stopped trying to do in Slack, by kind."))

// The kinds of kw_slack_gave_up_total. Each but the last two is something that a person needed and
// never got.
const (
	// lostEvent is a message, a click or a command that the bridge couldn't act on, and whose sender
	// it couldn't tell.
	lostEvent = "event"
	// lostQuestion is a task that was over before Slack took it.
	lostQuestion = "question"
	lostReply    = "reply"
	lostNote     = "note"
	// lostPrivate is a note for one person, or an answer to a command. The bridge tries each once.
	lostPrivate = "private_note"
	lostEnd     = "end"
	// lostRun is a run that the bridge may no longer read, so its thread stands still.
	lostRun = "run"
	// staleChecklist is a first message, or an answer, that no longer changes.
	staleChecklist = "checklist"
	// staleButtons are those of a task that is over.
	staleButtons = "buttons"
)

var gaveUpKinds = []string{lostEvent, lostQuestion, lostReply, lostNote, lostPrivate, lostEnd, lostRun, staleChecklist, staleButtons}

// giveUpSpan is the name of the span for something the bridge stops trying to do.
const giveUpSpan = "slack give up"

// giveUp records that the bridge stopped trying to do something, in the trace, the log and
// kw_slack_gave_up_total.
func giveUp(ctx context.Context, logger *slog.Logger, kind, cause string, attrs ...attribute.KeyValue) {
	attrs = append(attrs, attribute.String("slack.gave_up", kind))
	ctx = mark(ctx, giveUpSpan, cause, attrs...)
	gaveUp.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
	args := []any{"cause", cause}
	for _, a := range attrs {
		args = append(args, string(a.Key), a.Value.AsInterface())
	}
	logger.ErrorContext(ctx, "gave up", args...)
}

func (b *Bridge) giveUp(ctx context.Context, kind, cause string, attrs ...attribute.KeyValue) {
	giveUp(ctx, b.logger, kind, cause, attrs...)
}

// crashed puts a panic in the trace and the log, and lets it end the process, since the code that
// panicked may hold a lock (TestAPanicIsInTheTrace). Kubernetes starts the bridge again.
func (b *Bridge) crashed(ctx context.Context) {
	p := recover()
	if p == nil {
		return
	}
	b.logger.ErrorContext(mark(ctx, "slack panic", "panic"), "panic", "stack", string(debug.Stack()))
	if tp, ok := otel.GetTracerProvider().(interface{ ForceFlush(context.Context) error }); ok {
		flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tp.ForceFlush(flush)
	}
	panic(p)
}

// causeOf names err for a span. It leaves out the text of an error that can quote a message,
// a person or a URL that is a credential, as TestEveryPathIsTracedWithoutItsText shows.
func causeOf(err error) string {
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok {
		return e.Err
	}
	if _, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		return "ratelimited"
	}
	if e, ok := errors.AsType[slack.StatusCodeError](err); ok {
		return fmt.Sprintf("slack_%d", e.Code)
	}
	if e, ok := errors.AsType[*inboxError](err); ok {
		return fmt.Sprintf("inbox_%d", e.status)
	}
	if errors.Is(err, errNoMetadata) {
		return "no_metadata"
	}
	if errors.Is(err, errBadAnswer) {
		return "bad_answer"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if os.IsTimeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, websocket.ErrBadHandshake) {
		return "bad_handshake"
	}
	if e, ok := errors.AsType[*net.OpError](err); ok {
		return e.Error()
	}
	if e, ok := errors.AsType[*fs.PathError](err); ok {
		return e.Error()
	}
	return fmt.Sprintf("%T", err)
}

// withoutURL is err without the URL that an HTTP or a WebSocket client quotes in it. The URL that answers
// a command is a credential, and so is the socket's.
func withoutURL(err error) error {
	if e, ok := errors.AsType[*url.Error](err); ok {
		return e.Err
	}
	return err
}

// inThread names a place in Slack. thread is the timestamp of the thread's first message.
func inThread(channel, thread string) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("slack.channel", channel), attribute.String("slack.thread", thread)}
}

func (t *thread) attributes() []attribute.KeyValue {
	attrs := inThread(t.channel, t.ts)
	if strings.HasPrefix(t.run, "run/") {
		attrs = append(attrs, attribute.String("kworkflow.run", t.run))
	}
	return attrs
}

func (t *talk) attributes() []attribute.KeyValue {
	return append(t.thread.attributes(), t.agent.attributes()...)
}

func (a Agent) attributes() []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("kworkflow.agent.namespace", a.Namespace), attribute.String("kworkflow.agent.name", a.Name)}
}
