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
	// sendAgain is how long the bridge waits before it sends an event to the server again.
	sendAgain = 250 * time.Millisecond
)

// Deliver has the server store e. It tries again until ctx is over, or the server refuses e
// (TestTheBridgeSendsAnEventAgain).
func (c *Chat) Deliver(ctx context.Context, e chat.Event) error {
	because := func(reason string) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.reason", reason))
	}
	if _, agent := c.config.agent(e.Place.Channel); !agent && len(c.config.namespaces(e.Place.Channel)) == 0 {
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
	switch data := evt.Data.(type) {
	case slackevents.EventsAPIEvent:
		take = func(ctx context.Context) error { return c.TakeEvent(ctx, data, c) }
	case slack.InteractionCallback:
		take = func(ctx context.Context) error { return c.TakeClick(ctx, data, c) }
	default:
		return false
	}
	go func() {
		defer b.crashed(ctx)
		within, cancel := context.WithTimeout(ctx, ackWithin)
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
