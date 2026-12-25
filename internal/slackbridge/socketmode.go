package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

// Run polls the inbox and takes Slack's events over Socket Mode until ctx ends. It polls
// once before it connects, so after a restart a reply in a run's thread finds the thread,
// as TestBridgeRestart shows.
func (b *Bridge) Run(ctx context.Context, sm *socketmode.Client) error {
	b.pollOnce(ctx)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return b.every(ctx, b.polls, b.pollOnce) })
	g.Go(func() error { return b.every(ctx, nil, b.followOnce) })
	g.Go(func() error { return keepSettling(ctx, b.statuses.wake, b.statuses.settle) })
	g.Go(func() error { return keepSettling(ctx, b.checklists.wake, b.checklists.settle) })
	g.Go(func() error {
		// A refused token ends the client, which sends no event for most of the reasons.
		err := sm.RunContext(ctx)
		if !errors.Is(err, context.Canceled) {
			mark(ctx, connectSpan, causeOf(err))
		}
		return err
	})
	g.Go(func() error {
		var conn connection
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case evt := <-sm.Events:
				conn.trace(ctx, evt)
				b.dispatch(ctx, sm, evt)
			}
		}
	})
	return g.Wait()
}

const connectSpan = "slack connect"

// connection is what the bridge knows of its Socket Mode connection from the client's events.
type connection struct {
	// since is when the client began the try to connect, and lost why the last connection broke.
	since time.Time
	lost  string
}

// trace makes one span for each try to connect, and one for each loss of the connection and
// each envelope the bridge couldn't read or acknowledge. A connection lasts for hours, so it
// has no span of its own.
func (c *connection) trace(ctx context.Context, evt socketmode.Event) {
	switch data := evt.Data.(type) {
	case *slack.ConnectingEvent:
		if data.ConnectionCount > 0 && data.Attempt == 1 {
			// Slack asks for a new connection every few hours, so a loss is no error.
			_, span := start(ctx, "slack disconnect", attribute.String("slack.reason", cmp.Or(c.lost, "closed")))
			span.End()
			c.lost = ""
		}
		c.since = time.Now()
	case *socketmode.ConnectedEvent:
		c.tried(ctx, nil)
	case *slack.ConnectionErrorEvent:
		c.tried(ctx, data.ErrorObj)
	case *slack.IncomingEventError:
		c.lost = causeOf(data.ErrorObj)
	case *socketmode.ErrorWriteFailed:
		mark(ctx, "slack envelope", causeOf(data.Cause), attribute.String("slack.reason", string(evt.Type)))
	case *socketmode.ErrorBadMessage:
		var envelope struct{ Type string }
		_ = json.Unmarshal(data.Message, &envelope)
		mark(ctx, "slack envelope", causeOf(data.Cause), attribute.String("slack.reason", string(evt.Type)), attribute.String("slack.envelope", envelope.Type))
	}
}

// tried is the span of the try to connect that ends now.
func (c *connection) tried(ctx context.Context, err error) {
	_, span := otel.Tracer(scope).Start(ctx, connectSpan, trace.WithTimestamp(c.since))
	defer span.End()
	if err != nil {
		fail(span, causeOf(err))
	}
}

// dispatch acknowledges a request at once, as Slack wants within three seconds, then
// handles it.
func (b *Bridge) dispatch(ctx context.Context, sm *socketmode.Client, evt socketmode.Event) {
	var handle func()
	switch data := evt.Data.(type) {
	case slackevents.EventsAPIEvent:
		handle = b.takeEvent(ctx, data)
	case slack.InteractionCallback:
		handle = func() { b.HandleInteraction(ctx, data) }
	case slack.SlashCommand:
		handle = func() { b.HandleCommand(ctx, data) }
	default:
		if evt.Type == socketmode.EventTypeConnectionError || evt.Type == socketmode.EventTypeInvalidAuth {
			b.logger.ErrorContext(ctx, "slack connection", "event", evt.Type, "error", evt.Data)
		}
		return
	}
	if evt.Request != nil {
		if err := sm.Ack(*evt.Request); err != nil {
			b.logger.ErrorContext(ctx, "acknowledge a slack event", "type", evt.Type, "error", err)
			mark(ctx, "slack envelope", causeOf(err), attribute.String("slack.reason", "not_acknowledged"))
		}
	}
	go handle()
}
