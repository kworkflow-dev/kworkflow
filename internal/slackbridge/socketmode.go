package slackbridge

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// Run polls the inbox and takes Slack's events over Socket Mode until ctx ends. It polls
// once before it connects, so after a restart a reply in a run's thread finds the thread,
// as TestBridgeRestart shows. Without sm, it takes what Requests gets from Slack in webhook mode.
func (b *Bridge) Run(ctx context.Context, sm *socketmode.Client) error {
	defer b.crashed(ctx)
	// A count that starts at 0 lets an alert see the first one.
	for _, kind := range gaveUpKinds {
		gaveUp.Add(ctx, 0, metric.WithAttributes(attribute.String("kind", kind)))
	}
	if sm != nil {
		connected.Record(ctx, 0)
	}
	if !b.ServerThreads {
		progress(ctx, runsLoop)
		progress(ctx, conversationsLoop)
		b.pollOnce(ctx)
	}
	g, ctx := errgroup.WithContext(ctx)
	run := func(f func() error) {
		g.Go(func() error {
			defer b.crashed(ctx)
			return f()
		})
	}
	if !b.ServerThreads {
		run(func() error { return b.every(ctx, b.polls, runsLoop, b.pollOnce) })
		run(func() error { return b.every(ctx, nil, conversationsLoop, b.followOnce) })
		run(func() error { return keepSettling(ctx, b.statuses.wake, b.statuses.settle) })
		run(func() error { return keepSettling(ctx, b.updates.wake, b.updates.settle) })
	} else {
		run(func() error { return b.findMissed(ctx) })
	}
	if sm == nil {
		run(func() error { return b.takeRequests(ctx) })
		return g.Wait()
	}
	// The client says only in its debug log why it lost a connection. The rest of that log is dropped.
	why := make(losses, cap(sm.Events))
	socketmode.OptionDebug(true)(sm)
	socketmode.OptionLog(why)(sm)
	run(func() error {
		// A refused token ends the client, which sends no event for most of the reasons.
		err := sm.RunContext(ctx)
		if !errors.Is(err, context.Canceled) {
			b.logger.ErrorContext(mark(ctx, connectSpan, causeOf(err)), "slack connection", "error", err)
		}
		return err
	})
	run(func() error {
		conn := connection{logger: b.logger, why: why, down: b.started}
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case evt := <-sm.Events:
				conn.trace(ctx, evt)
				if evt.Type == socketmode.EventTypeConnected {
					if b.ServerThreads {
						b.gaps.now()
					} else {
						b.reconnected(conn.down)
					}
				}
				d := delivery{data: evt.Data, reply: func(taken bool) {
					if taken {
						b.acknowledge(ctx, sm, evt)
					}
				}}
				if evt.Request != nil {
					d.retry = evt.Request.RetryAttempt
				}
				b.dispatch(ctx, d)
			}
		}
	})
	return g.Wait()
}

var connected, _ = metrics.Provider().Meter("kworkflow").Int64Gauge("kw_slack_connected",
	metric.WithDescription("1 while the bridge has a Socket Mode connection to Slack, or 0."))

const (
	connectSpan    = "slack connect"
	disconnectSpan = "slack disconnect"
)

// connection is what the bridge knows of its Socket Mode connection from the client's events.
type connection struct {
	logger *slog.Logger
	// since is when the client began the try to connect.
	since time.Time
	why   losses
	// down is when the bridge last noticed that it had no connection.
	down time.Time
}

// losses is a log for the Socket Mode client that keeps why it lost each connection. The client writes
// that before it sends the event of its next try to connect (TestTheSocketShowsItsFailures).
type losses chan string

func (l losses) Output(_ int, line string) error {
	if why, lost := strings.CutPrefix(line, "Reconnecting due to "); lost {
		select {
		case l <- why:
		default:
		}
	}
	return nil
}

// lost records the loss of the connection. Slack asks for a new one every few hours, which is no failure.
func (c *connection) lost(ctx context.Context) {
	if ctx.Err() != nil {
		return // The bridge is ending.
	}
	why := "unknown"
	select {
	case why = <-c.why:
	default:
	}
	reason := "connection"
	switch {
	case strings.Contains(why, "Slack requested us to disconnect"):
		_, span := start(ctx, disconnectSpan, attribute.String("slack.reason", "requested"))
		span.End()
		return
	case strings.Contains(why, "ping timeout"):
		reason = "ping_timeout"
	case strings.Contains(why, "websocket: close"):
		reason = "closed"
	}
	ctx = mark(ctx, disconnectSpan, reason, attribute.String("slack.reason", reason))
	c.logger.WarnContext(ctx, "lost the slack connection", "reason", reason, "error", why)
	slackCalls.Add(ctx, 1, metric.WithAttributes(attribute.String("method", "socket"), attribute.String("outcome", failed), attribute.String("error", reason)))
}

// trace makes one span for each try to connect, and one for each loss of the connection and
// each envelope the bridge couldn't read or acknowledge. A connection lasts for hours, so it
// has no span of its own.
func (c *connection) trace(ctx context.Context, evt socketmode.Event) {
	switch data := evt.Data.(type) {
	case *slack.ConnectingEvent:
		if data.ConnectionCount > 0 && data.Attempt == 1 {
			c.lost(ctx)
			c.down = time.Now()
		}
		c.since = time.Now()
		connected.Record(ctx, 0)
	case *socketmode.ConnectedEvent:
		connected.Record(ctx, 1)
		c.tried(ctx, nil)
	case *slack.ConnectionErrorEvent:
		c.tried(ctx, data.ErrorObj)
	case *slack.IncomingEventError:
		if _, garbled := errors.AsType[*json.SyntaxError](data.ErrorObj); garbled {
			c.unread(ctx, "not_json", data.ErrorObj)
		}
	case *socketmode.ErrorWriteFailed:
		notAcknowledged(ctx, c.logger, string(evt.Type), data.Cause)
	case *socketmode.ErrorBadMessage:
		var envelope struct{ Type string }
		_ = json.Unmarshal(data.Message, &envelope)
		c.unread(ctx, string(evt.Type), data.Cause, attribute.String("slack.envelope", envelope.Type))
	}
}

const envelopeSpan = "slack envelope"

// unread records an envelope that the bridge can't read, so what someone did in Slack has no effect.
func (c *connection) unread(ctx context.Context, reason string, err error, attrs ...attribute.KeyValue) {
	attrs = append(attrs, attribute.String("slack.reason", reason))
	ctx = mark(ctx, envelopeSpan, causeOf(err), attrs...)
	giveUp(ctx, c.logger, lostEvent, causeOf(err), attrs...)
}

// notAcknowledged records an acknowledgement that Slack didn't get. Slack then sends the event again.
func notAcknowledged(ctx context.Context, logger *slog.Logger, reason string, err error) {
	ctx = mark(ctx, envelopeSpan, causeOf(err), attribute.String("slack.reason", reason))
	logger.ErrorContext(ctx, "acknowledge a slack event", "error", err)
	countCall(ctx, slackCalls, err, attribute.String("method", "socket.ack"))
}

// tried is the span of the try to connect that ends now.
func (c *connection) tried(ctx context.Context, err error) {
	ctx, span := otel.Tracer(scope).Start(ctx, connectSpan, trace.WithTimestamp(c.since))
	defer span.End()
	if err = withoutURL(err); err != nil {
		fail(span, causeOf(err))
		c.logger.ErrorContext(ctx, "slack connection", "error", err)
	}
}

// dispatch takes a command at once, as Slack wants within three seconds, then handles it. It hands over
// the events of threads that the server keeps.
func (b *Bridge) dispatch(ctx context.Context, d delivery) {
	if b.ServerThreads && b.handOver(ctx, d) {
		return
	}
	var handle func()
	switch data := d.data.(type) {
	case slackevents.EventsAPIEvent:
		handle = b.takeEvent(ctx, data)
	case slack.InteractionCallback:
		handle = func() { b.HandleInteraction(ctx, data) }
	case slack.SlashCommand:
		handle = func() { b.HandleCommand(ctx, data) }
	default:
		return
	}
	d.reply(true)
	go func() {
		defer b.crashed(ctx)
		handle()
	}()
}

func (b *Bridge) acknowledge(ctx context.Context, sm *socketmode.Client, evt socketmode.Event) {
	if evt.Request == nil {
		return
	}
	if err := sm.Ack(*evt.Request); err != nil {
		notAcknowledged(ctx, b.logger, "not_acknowledged", err)
	}
}
