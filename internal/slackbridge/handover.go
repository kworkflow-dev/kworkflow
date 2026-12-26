package slackbridge

import (
	"context"
	"net/http"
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
	// clickWithin is how long the bridge goes on with a click, which the inbox may have taken after ackWithin
	// (TestAClickThatTheInboxTakesSlowly). It is longer than an HTTP call may take, so that the person hears when that
	// fails.
	clickWithin = 45 * time.Second
	// sendAgain is how long the bridge waits before it sends an event to the server again.
	sendAgain = 250 * time.Millisecond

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
		err := c.inbox.send(ctx, http.MethodPost, intake.EventsPath, Person{}, e, &out)
		countCall(ctx, inboxCalls, err, attribute.String("acting_for", "bridge"))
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

// handOver acknowledges evt to Slack once the server has it, or nobody needs it. Slack sends again what
// isn't acknowledged. It returns false for what isn't an event of a thread.
func (b *Bridge) handOver(ctx context.Context, sm *socketmode.Client, evt socketmode.Event) bool {
	c := b.Chat()
	var take func(context.Context) error
	takeWithin := ackWithin
	switch data := evt.Data.(type) {
	case slackevents.EventsAPIEvent:
		take = func(ctx context.Context) error { return c.TakeEvent(ctx, data, c) }
	case slack.InteractionCallback:
		take, takeWithin = func(ctx context.Context) error { return c.TakeClick(ctx, data, c) }, clickWithin
	default:
		return false
	}
	go func() {
		defer b.crashed(ctx)
		within, cancel := context.WithTimeout(ctx, takeWithin)
		defer cancel()
		err := take(within)
		if err == nil {
			err = within.Err()
		}
		if err != nil {
			b.logger.ErrorContext(ctx, "store a slack event", "error", err)
			if ctx.Err() == nil && !unconfirmedBy(err) && statusOf(err) != http.StatusTooManyRequests {
				b.giveUp(ctx, lostEvent, causeOf(err))
			}
			return
		}
		b.acknowledge(ctx, sm, evt)
	}()
	return true
}
