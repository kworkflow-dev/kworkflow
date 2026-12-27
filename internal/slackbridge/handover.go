package slackbridge

import (
	"context"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
)

const (
	// ackWithin leaves time for the acknowledgement in the three seconds that Slack waits for one.
	ackWithin = 2500 * time.Millisecond
	// clickWithin is how long the bridge goes on with a click, which it acknowledges before that
	// (TestAClickThatTheInboxTakesSlowly).
	clickWithin = 45 * time.Second
	// sendAgain is how long the bridge waits before it sends an event to the server again.
	sendAgain = 250 * time.Millisecond

	clickLost = "I don't know whether I got your click. If nothing comes of it, press the button again."

	tooLong = "Your message is too long for me, so I didn't take it. Send it as shorter messages."
)

// Deliver has the server store e. It tries again until ctx is over, or the server refuses e
// (TestTheBridgeSendsAnEventAgain). Whoever wrote more than a thread takes hears that, and Slack needn't send it again
// (TestAMessageThatNoThreadTakes).
func (c *Chat) Deliver(ctx context.Context, e chat.Event) error {
	because := func(reason string) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.reason", reason))
	}
	if !c.config.serves(e.Place.Channel) {
		because("not_served")
		return nil
	}
	for {
		var out intake.Outcome
		err := c.ask(ctx, http.MethodPost, intake.EventsPath, e, &out)
		if err == nil {
			if !out.Stored {
				because(out.Reason)
			}
			return nil
		}
		who := e.Message.Person
		if e.Click != nil {
			who = &e.Click.Person
		}
		if statusOf(err) == http.StatusRequestEntityTooLarge && who != nil {
			because("too_large")
			thread := e.Place.Thread
			if thread == e.Message.ID {
				// Slack hides such a note in a thread without replies.
				thread = ""
			}
			c.tell(ctx, e.Place.Channel, thread, who.ID, tooLong)
			return nil
		}
		if !unconfirmedBy(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(sendAgain):
		}
	}
}

// ask calls the server as the bridge itself, about the threads that the server keeps.
func (c *Chat) ask(ctx context.Context, method, path string, body, out any) error {
	err := c.inbox.send(ctx, method, path, Person{}, body, out)
	countCall(ctx, inboxCalls, err, attribute.String("acting_for", "bridge"))
	return err
}

// threadOf is where run shows, or no place.
func (c *Chat) threadOf(ctx context.Context, run string) (at chat.Place, err error) {
	err = c.ask(ctx, http.MethodGet, intake.ThreadPath+"?run="+url.QueryEscape(run), nil, &at)
	return at, err
}

// handOver acknowledges evt to Slack once the server has it, or nobody needs it. Slack sends an event again that
// isn't acknowledged. It sends no click again and warns the person after three seconds, so a click that takes longer
// is acknowledged before the server has it. handOver returns false for what isn't an event of a thread.
func (b *Bridge) handOver(ctx context.Context, sm *socketmode.Client, evt socketmode.Event) bool {
	c := b.Chat()
	var take func(context.Context) error
	ack, click := func() { b.acknowledge(ctx, sm, evt) }, false
	switch data := evt.Data.(type) {
	case slackevents.EventsAPIEvent:
		take = func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, ackWithin)
			defer cancel()
			if err := c.TakeEvent(ctx, data, c); err != nil {
				return err
			}
			return ctx.Err()
		}
	case slack.InteractionCallback:
		take, click = func(ctx context.Context) error { return c.TakeClick(ctx, data, c) }, true
	default:
		return false
	}
	go func() {
		defer b.crashed(ctx)
		if click {
			ack = sync.OnceFunc(ack)
			defer time.AfterFunc(ackWithin, ack).Stop()
		}
		err := take(ctx)
		if err != nil {
			b.logger.ErrorContext(ctx, "store a slack event", "error", err)
			if ctx.Err() == nil && (click || !unconfirmedBy(err) && statusOf(err) != http.StatusTooManyRequests) {
				b.giveUp(ctx, lostEvent, causeOf(err))
			}
		}
		if err == nil || click && ctx.Err() == nil {
			ack()
		}
	}()
	return true
}
