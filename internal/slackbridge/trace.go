package slackbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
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

var threadPosts, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_posts_total",
	metric.WithDescription("Calls that post or change a message in a Slack thread, by outcome."))

// called counts a call that posted or changed a message, and puts err on its span. It returns err
// with the places in the message that Slack found fault with. Slack's own words can quote the message
// (TestARefusalIsLoggedWithoutItsText).
func called(ctx context.Context, span trace.Span, err error) error {
	_, limited := errors.AsType[*slack.RateLimitedError](err)
	outcome := failed
	switch {
	case err == nil:
		outcome = "posted"
	case limited:
		outcome = "limited"
	case refusesContent(err):
		outcome = refused
	}
	countOutcome(ctx, threadPosts, outcome)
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

// mark is a span for a failure that no other span covers.
func mark(ctx context.Context, name, cause string, attrs ...attribute.KeyValue) {
	_, span := start(ctx, name, attrs...)
	fail(span, cause)
	span.End()
}

// giveUp is the name of the span for something the bridge stops trying to post.
const giveUp = "slack give up"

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

// HTTPClient is the client the bridge calls Slack and the inbox with. It traces each call
// and ends one that takes longer than timeout.
func HTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: otelhttp.NewTransport(refusals{http.DefaultTransport})}
}

// refusals gives the span of a call that Slack answered with 200 and ok:false error status
// and Slack's error code. The inbox never answers with ok.
type refusals struct{ next http.RoundTripper }

func (t refusals) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := t.next.RoundTrip(r)
	if span := trace.SpanFromContext(r.Context()); err == nil && res.StatusCode == http.StatusOK && span.IsRecording() {
		res.Body = &refusalBody{ReadCloser: res.Body, span: span}
	}
	return res, err
}

// maxRefusal bounds what refusalBody keeps. A refusal is a code and a few details.
const maxRefusal = 16 << 10

// refusalBody looks for a refusal in what its reader reads, and reads nothing itself. The
// span can end as soon as the reader has the whole answer, so it looks after each read.
type refusalBody struct {
	io.ReadCloser
	span trace.Span
	head []byte
	done bool
}

func (b *refusalBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.done {
		return n, err
	}
	b.head = append(b.head, p[:n]...)
	var answer struct {
		OK    *bool
		Error string
	}
	whole := json.Unmarshal(b.head, &answer) == nil
	if whole && answer.OK != nil && !*answer.OK {
		fail(b.span, answer.Error)
	}
	if whole || len(b.head) > maxRefusal {
		b.done, b.head = true, nil
	}
	return n, err
}
