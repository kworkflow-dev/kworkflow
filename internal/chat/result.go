package chat

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// Outcome is all that a workflow has to know of a call to decide what comes next.
type Outcome string

const (
	Done Outcome = "done"
	// Later means that nothing happened, and that the same call can work after Wait.
	Later Outcome = "later"
	// Refused means that nothing happened, and that the same call gets the same answer until somebody
	// changes something.
	Refused Outcome = "refused"
	// Uncertain means that some or all of it may have happened. A post or a change goes out again with
	// Attempt.Unsure, after Wait. When the bridge's answer got lost, Wait is 0, and the next try learns
	// it from Unsettled. A start or a message to a run or an agent can go out again as it is.
	Uncertain Outcome = "uncertain"
)

// Reason is why a call wasn't Done.
type Reason string

const (
	// Limited means that the chat service or the inbox asked for a pause.
	Limited Reason = "limited"
	// Unavailable means that the bridge, the chat service or the inbox is down.
	Unavailable Reason = "unavailable"
	// Expired means that the call came after its SendBy.
	Expired Reason = "expired"
	// Unsettled means that the try before may still show up until Wait is over.
	Unsettled Reason = "unsettled"
	// Unreadable means that the thread can't be read for now, so a post might be there.
	Unreadable Reason = "unreadable"
	// NoAnswer means that the answer to the call got lost.
	NoAnswer Reason = "no_answer"

	// Content means that the chat service takes the post in no form. The bridge has tried it as plain text
	// before it says so, because the workflow doesn't.
	Content Reason = "content"
	// Access means that the bot may not do this, until an operator changes that.
	Access Reason = "access"
	// Gone means that the message, thread, run or agent isn't there, or that the person may not know
	// of it.
	Gone Reason = "gone"
	// Unmapped means that the bridge acts for nobody with that ID.
	Unmapped Reason = "unmapped"
	// PersonRefused means that the person may do nothing, because of their Person record.
	PersonRefused Reason = "person_refused"
	// Forbidden means that the person may not do this.
	Forbidden Reason = "forbidden"
	// NoAgent means that no agent answers in the channel.
	NoAgent Reason = "no_agent"
	// NotShown means that the channel doesn't show the Workflow's runs.
	NotShown Reason = "not_shown"
	// Over means that the run is over or takes no more messages.
	Over Reason = "over"
	// TooLarge means that the message or the input is too long.
	TooLarge Reason = "too_large"
	// Full means that too many messages wait for the agent.
	Full Reason = "full"
	// Invalid means that the inbox or the bridge can't make sense of the call.
	Invalid Reason = "invalid"
	// Caller means that the bridge doesn't take calls from whoever made this one.
	Caller Reason = "caller"
	// Other is any reason this list lacks.
	Other Reason = "other"
)

var (
	outcomes = []Outcome{Done, Later, Refused, Uncertain}
	reasons  = []Reason{Limited, Unavailable, Expired, Unsettled, Unreadable, NoAnswer, Content, Access, Gone, Unmapped, PersonRefused, Forbidden, NoAgent,
		NotShown, Over, TooLarge, Full, Invalid, Caller, Other}
)

// Result is how a call ended.
type Result struct {
	Outcome Outcome `json:"outcome"`
	Reason  Reason  `json:"reason,omitempty"`
	// Wait is how long to wait before the next try, or 0 when the bridge doesn't know.
	Wait time.Duration `json:"wait,omitempty"`
}

func (r *Result) result() *Result { return r }

// answer is a type that embeds Result.
type answer interface{ result() *Result }

// maxWait is the longest that an answer may have the workflow wait, because all posts of a thread wait for
// the first (TestAnAnswerIsBounded).
const maxWait = 15 * time.Minute

// bound keeps r to the outcomes and reasons above, whatever sent it (TestAnAnswerIsBounded).
func (r *Result) bound() {
	if !slices.Contains(outcomes, r.Outcome) {
		*r = Result{Outcome: Uncertain, Reason: NoAnswer}
	}
	if r.Outcome != Done && !slices.Contains(reasons, r.Reason) {
		r.Reason = Other
	}
	if r.Outcome == Done {
		r.Reason = ""
	}
	r.Wait = min(max(r.Wait, 0), maxWait)
}

const scope = "github.com/kworkflow-dev/kworkflow/internal/chat"

var (
	calls, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_calls_total",
		metric.WithDescription("The worker's calls to chat bridges, by call, outcome and reason."))
	served, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_served_total",
		metric.WithDescription("The calls that a chat bridge answered, by call, outcome and reason."))
)

// conclude bounds r, counts it in c, and puts it on ctx's span.
func conclude(ctx context.Context, c metric.Int64Counter, name string, r *Result) {
	r.bound()
	outcome, reason := attribute.String("outcome", string(r.Outcome)), attribute.String("reason", string(r.Reason))
	c.Add(ctx, 1, metric.WithAttributes(attribute.String("call", name), outcome, reason))
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("chat.outcome", string(r.Outcome)))
	if r.Outcome != Done {
		span.SetAttributes(attribute.String("error.type", string(r.Reason)))
		span.SetStatus(codes.Error, string(r.Reason))
	}
}

// attributes name the place that a call is about, and what it posts, for a span.
func attributesOf(p Place) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("chat.service", p.Service), attribute.String("chat.channel", p.Channel), attribute.String("chat.thread", p.Thread)}
}

func (c PostCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.post", c.Post.Key))
}

func (c ChangeCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.post", c.Post.Key), attribute.String("chat.message", c.Message))
}

func (c TellCall) attributes() []attribute.KeyValue { return attributesOf(c.Place) }
func (c StatusCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.status", c.Text))
}
func (c MarkCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.message", c.Message))
}
func (c ReadCall) attributes() []attribute.KeyValue     { return attributesOf(c.Place) }
func (c RequestsCall) attributes() []attribute.KeyValue { return attributesOf(c.Place) }

func (c RunCall) attributes() []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("kworkflow.run", c.Run)}
}

func (c StartCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.message", c.Message))
}

func (c RunMessageCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.message", c.Message), attribute.String("kworkflow.run", c.Run))
}

func (c InterruptCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("kworkflow.run", c.Run))
}

func (c AgentMessageCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.message", c.Message))
}

func (c OpenCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Home), attribute.String("kworkflow.run", c.Run))
}

func (c TabCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("chat.tab", c.Key))
}

func (c BarCall) attributes() []attribute.KeyValue { return attributesOf(c.Place) }

func (c TurnsCall) attributes() []attribute.KeyValue {
	return append(attributesOf(c.Place), attribute.String("kworkflow.run", c.Run))
}
