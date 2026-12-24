package slackbridge

import (
	"context"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
	"golang.org/x/sync/errgroup"
)

// Run polls the inbox and takes Slack's events over Socket Mode until ctx ends. It polls
// once before it connects, so after a restart a reply in a run's thread finds the thread,
// as TestBridgeRestart shows.
func (b *Bridge) Run(ctx context.Context, sm *socketmode.Client) error {
	b.pollOnce(ctx)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return b.every(ctx, b.pollOnce) })
	g.Go(func() error { return b.every(ctx, b.followOnce) })
	g.Go(func() error { return sm.RunContext(ctx) })
	g.Go(func() error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case evt := <-sm.Events:
				b.dispatch(ctx, sm, evt)
			}
		}
	})
	return g.Wait()
}

// dispatch acknowledges a request at once, as Slack wants within three seconds, then
// handles it.
func (b *Bridge) dispatch(ctx context.Context, sm *socketmode.Client, evt socketmode.Event) {
	var handle func()
	switch data := evt.Data.(type) {
	case slackevents.EventsAPIEvent:
		handle = func() { b.HandleEvent(ctx, data) }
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
		}
	}
	go handle()
}
