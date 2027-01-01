package slackbridge

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/time/rate"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	// ackWithin leaves time for the acknowledgement in the three seconds that Slack waits for one.
	ackWithin = 2500 * time.Millisecond
	// clickWithin is how long the bridge goes on with a click, which it acknowledges before that
	// (TestAClickThatTheInboxTakesSlowly).
	clickWithin = 45 * time.Second
	// sendAgain is how long the bridge waits before it sends an event to the server again.
	sendAgain = 250 * time.Millisecond

	// lookEvery is the shortest time between two looks for missed messages.
	lookEvery = time.Second
	// lastRetry is the RetryAttempt of an event that Slack sends for the last time.
	lastRetry = 3

	notNow    = "I can't take your message right now. If I haven't answered in ten minutes, send it again."
	clickLost = "I don't know whether I got your click. If nothing comes of it, press the button again."

	tooLong     = "Your message is too long for me, so I didn't take it. Send it as shorter messages."
	refusedNote = "I can't take messages from you right now. Ask an operator to check your kworkflow account, and then try again. I don't keep what you sent."
	// personRefusedNote is what a person hears for a click or command that the inbox refuses because their record does.
	personRefusedNote = "I can't act for you right now. Ask an operator to check your kworkflow account."
	// suspendedEvery is how often Deliver sends a person refusedNote.
	suspendedEvery = time.Minute
	// notOursFor is how long the bridge sends no event of a channel that the server called nobody's, and maxNotOurs how
	// many channels it remembers.
	notOursFor = 5 * time.Second
	maxNotOurs = 1000
)

// Deliver has the server store e. It tries again until ctx is over, or the server refuses e
// (TestTheBridgeSendsAnEventAgain). Whoever wrote more than a thread takes hears that, and Slack needn't send it again
// (TestAMessageThatNoThreadTakes). A person whose record refuses them and who writes to the bot or clicks hears that
// once a minute from each bridge (TestASuspendedPersonHearsItOnce).
func (c *Chat) Deliver(ctx context.Context, e chat.Event) error {
	because := func(reason string) {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.reason", reason))
	}
	listed := c.config.serves(e.Place.Channel)
	switch {
	case e.Direct && !listed:
		because("not_served")
		return nil
	case !listed:
		if _, known := c.notOurs.Get(e.Place.Channel); known {
			because(intake.NotOurChannel)
			return nil
		}
	}
	who := e.Message.Person
	if e.Click != nil {
		who = &e.Click.Person
	}
	for {
		var out intake.Outcome
		err := c.ask(ctx, http.MethodPost, intake.EventsPath, e, &out)
		if err == nil {
			if !out.Stored {
				because(out.Reason)
			}
			if out.Reason == intake.NotOurChannel {
				if listed {
					return &inboxError{status: http.StatusForbidden, message: "the server has no grant for a channel in the config"}
				}
				c.notOurs.Add(e.Place.Channel, true, notOursFor)
			}
			toOthers := e.Message.Others && !e.Message.Mention && !e.Direct
			if out.Reason == inbox.PersonRefused && who != nil && (e.Kind == chat.Written && !toOthers || e.Kind == chat.Clicked) {
				once, _ := c.suspended.LoadOrStore(who.ID, &rate.Sometimes{Interval: suspendedEvery})
				once.(*rate.Sometimes).Do(func() { c.tellWriter(ctx, e, who.ID, refusedNote) })
			}
			return nil
		}
		if statusOf(err) == http.StatusRequestEntityTooLarge && who != nil {
			because("too_large")
			c.tellWriter(ctx, e, who.ID, tooLong)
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

// tellWriter tells user something about e that nobody else sees.
func (c *Chat) tellWriter(ctx context.Context, e chat.Event, user, text string) {
	thread := e.Place.Thread
	if thread == e.Message.ID {
		// Slack hides such a note in a thread without replies.
		thread = ""
	}
	c.tell(ctx, e.Place.Channel, thread, user, text)
}

// ask calls the server as the bridge itself, about the threads that the server keeps.
func (c *Chat) ask(ctx context.Context, method, path string, body, out any) error {
	err := c.inbox.send(ctx, method, path, account(""), body, out)
	countCall(ctx, inboxCalls, err, attribute.String("acting_for", "bridge"))
	return err
}

// threadOf is where run shows, or no place.
func (c *Chat) threadOf(ctx context.Context, run string) (at chat.Place, err error) {
	err = c.ask(ctx, http.MethodGet, intake.ThreadPath+"?run="+url.QueryEscape(run), nil, &at)
	return at, err
}

// findMissed has the server's threads look for messages that no event brought them, each time that the bridge connects
// (TestAReplyThatNoEventBrings) and after an event that nobody stored (TestAReplyWhileTheServerIsDown). It asks again
// for the threads that the server couldn't ask.
func (b *Bridge) findMissed(ctx context.Context) error {
	var left []string
	for fails := 0; ; {
		select {
		case <-b.gaps:
			left = nil
		default:
			if fails > 0 {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-b.gaps:
			}
		}
		again, err := b.Chat().tellMissed(ctx, left)
		if err == nil {
			left = again
		}
		if err == nil && len(left) == 0 {
			fails = 0
		} else {
			fails++
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause(lookEvery, max(fails, 1), err)):
		}
	}
}

// tellMissed has the server ask threads, or all when there are none, and returns those to ask again.
func (c *Chat) tellMissed(ctx context.Context, threads []string) ([]string, error) {
	ctx, span := start(ctx, "slack missed messages")
	defer span.End()
	var left intake.Left
	me, err := c.self(ctx)
	if err == nil {
		err = c.ask(ctx, http.MethodPost, intake.MissedPath, intake.Missed{Service: service, Workspace: me.TeamID, Channels: c.config.served(), Threads: threads}, &left)
	}
	if err != nil && ctx.Err() == nil {
		fail(span, causeOf(err))
		c.logger.ErrorContext(ctx, "have the threads look for missed messages", "error", err)
	}
	return left.Threads, err
}

type deliver func(context.Context, chat.Event) error

func (d deliver) Deliver(ctx context.Context, e chat.Event) error { return d(ctx, e) }

// notStored tells whoever wrote e to the bot that nobody has it yet, when Slack sends it for the first time. Nobody can
// say then whether a record lists their account. After the last time it counts the message as lost, whoever wrote it
// (TestAMentionWhileTheServerIsDown). It does neither for a reply that findMissed finds
// (TestAReplyWhileTheServerIsDown). It does neither for a channel that the config doesn't name
// (TestUnlistedChannelsHaveNoNoteWhileTheServerIsDown).
func (c *Chat) notStored(ctx context.Context, e chat.Event, retry int, err error) {
	who, forBot := e.Message.Person, e.Direct || e.Message.Mention
	if e.Kind != chat.Written || !forBot || who == nil || !c.config.serves(e.Place.Channel) {
		return
	}
	if between := retry > 0 && retry < lastRetry; between || c.answersIn(ctx, e.Place, e.Message.ID) {
		return
	}
	if retry == 0 {
		c.tellWriter(ctx, e, who.ID, notNow)
		return
	}
	c.giveUp(ctx, lostEvent, causeOf(err), inThread(e.Place.Channel, e.Place.Thread)...)
}

// answersIn says that message is a reply in the thread at place and that the bot wrote there. The server knows such a
// thread.
func (c *Chat) answersIn(ctx context.Context, place chat.Place, message string) bool {
	if place.Thread == message {
		return false
	}
	// shortcut: only the first page, so a bot that came into a thread after 1,000 messages isn't seen.
	seen := c.read(ctx, chat.ReadCall{Place: place}, false)
	return slices.ContainsFunc(seen.Messages, func(m chat.Message) bool { return m.Key != "" || m.Unmarked })
}

// delivery is something that Slack sent, over either transport.
type delivery struct {
	// data is a slackevents.EventsAPIEvent, a slack.InteractionCallback or a slack.SlashCommand.
	data any
	// retry is how many times Slack sent it before.
	retry int
	// reply tells Slack whether the bridge took it. Slack sends an event again that the bridge didn't take.
	reply func(taken bool)
	// span is the span of the HTTP request that brought it, in webhook mode.
	span trace.Span
}

// handOver tells Slack that the bridge took d once the server has it, or nobody needs it. Slack sends no click again
// and warns the person after three seconds, so a click that takes longer is taken before the server has it. handOver
// returns false for what isn't an event of a thread.
func (b *Bridge) handOver(ctx context.Context, d delivery) bool {
	c := b.Chat()
	var take func(context.Context) error
	var e chat.Event
	ack, click := func() { d.reply(true) }, false
	switch data := d.data.(type) {
	case slackevents.EventsAPIEvent:
		take = func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, ackWithin)
			defer cancel()
			if err := c.TakeEvent(ctx, data, deliver(func(ctx context.Context, taken chat.Event) error {
				e = taken
				return c.Deliver(ctx, e)
			})); err != nil {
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
		switch {
		case err == nil || click && ctx.Err() == nil:
			ack()
		case !click:
			d.reply(false)
		}
		if err != nil {
			switch later := unconfirmedBy(err) || statusOf(err) == http.StatusTooManyRequests; {
			case ctx.Err() != nil:
			case click || !later:
				b.giveUp(ctx, lostEvent, causeOf(err))
			default:
				b.gaps.now()
				c.notStored(ctx, e, d.retry, err)
			}
		}
	}()
	return true
}
