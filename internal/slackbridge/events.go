package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"strings"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Events takes what people do in Slack to the thread where they did it. After an error, it has to be
// delivered again.
type Events interface {
	Deliver(ctx context.Context, e chat.Event) error
}

// TakeEvent delivers what a person wrote, edited or deleted.
func (c *Chat) TakeEvent(ctx context.Context, event slackevents.EventsAPIEvent, to Events) error {
	ctx, span := start(ctx, "slack event")
	defer span.End()
	msg, ok := event.InnerEvent.Data.(*slackevents.MessageEvent)
	if !ok {
		conclude(ctx, ignored, "not_a_message")
		return nil
	}
	span.SetAttributes(append(inThread(msg.Channel, threadOf(msg)), attribute.String("slack.message", msg.TimeStamp))...)
	if event.IsExtSharedChannel && !c.config.serves(msg.Channel) {
		// No text of another company leaves the bridge for a channel that the config doesn't name.
		conclude(ctx, ignored, "shared_channel")
		return nil
	}
	me, err := c.self(ctx)
	if err != nil {
		return c.lost(ctx, err)
	}
	e, ok := c.eventOf(me.TeamID, event.TeamID, msg)
	if !ok {
		conclude(ctx, ignored, "not_a_persons_message")
		return nil
	}
	return c.deliver(ctx, to, e)
}

func (c *Chat) deliver(ctx context.Context, to Events, e chat.Event) error {
	if err := to.Deliver(ctx, e); err != nil {
		return c.lost(ctx, err)
	}
	conclude(ctx, accepted, "")
	return nil
}

// lost records that nobody stored the event that ctx's span is about.
func (c *Chat) lost(ctx context.Context, err error) error {
	conclude(ctx, failed, causeOf(err))
	c.logger.ErrorContext(ctx, "store a slack event", "error", err)
	return err
}

// eventOf is msg as an event in the bot's own workspace. A person whose message has no workspace is in
// team. ok is false when no person did anything, such as when Slack adds a link's preview to a message.
func (c *Chat) eventOf(workspace, team string, msg *slackevents.MessageEvent) (e chat.Event, ok bool) {
	e = chat.Event{Kind: chat.Written, Direct: direct(msg.Channel),
		Place: chat.Place{Service: service, Workspace: workspace, Channel: msg.Channel, Thread: threadOf(msg)}}
	m, was := msg.Message, msg.PreviousMessage
	switch msg.SubType {
	case slack.MsgSubTypeChannelArchive:
		// Its user is whoever archived the channel, the bot included, and it is nobody's message
		// (TestAnArchiveIsNobodysMessage). A channel that the config names is the operator's.
		e.Kind, e.Place.Thread = chat.Closed, msg.Channel
		e.Message = chat.Message{ID: msg.TimeStamp, At: when(msg.TimeStamp)}
		return e, !c.config.serves(msg.Channel)
	case slack.MsgSubTypeMessageDeleted:
		e.Kind = chat.Deleted
	case slack.MsgSubTypeMessageChanged:
		if e.Kind = chat.Edited; m.SubType == removed {
			// Slack shows this in place of a deleted message that has replies.
			e.Kind = chat.Deleted
		} else if m.Edited == nil || was != nil && was.Text == m.Text {
			return e, false
		}
	}
	if e.Kind == chat.Deleted {
		id := cmp.Or(msg.DeletedTimeStamp, m.Timestamp)
		e.Message = chat.Message{ID: id, At: when(id)}
		return e, was == nil || byPerson(was.BotID, was.User, was.SubType)
	}
	e.Message = c.messageOf(e.Place, cmp.Or(msg.UserTeam, m.Team, team), *m)
	if reply := m.ThreadTimestamp != "" && m.ThreadTimestamp != m.Timestamp; reply && !c.config.serves(msg.Channel) && !e.Message.Mention {
		// A channel that the config doesn't name can be a whole one. There a reply without a mention counts only under the
		// bot's message (TestRepliesInAWholeChannel).
		return e, e.Message.Person != nil && m.ParentUserId == c.me.Load().UserID
	}
	return e, e.Message.Person != nil
}

// TakeClick delivers a click on a button of a chat.Post. The inbox takes an answer to a task or a stop
// first. When it doesn't, the bridge tells the person, and nobody else learns of the click
// (TestARefusedClickIsNoEvent). It tells them too when another click gets nowhere (TestAnEventThatNobodyTook).
func (c *Chat) TakeClick(ctx context.Context, cb slack.InteractionCallback, to Events) error {
	message, channel, thread := clickedAt(cb)
	ctx, span := start(ctx, "slack interaction", append(inThread(channel, thread), attribute.String("slack.message", message))...)
	defer span.End()
	notes := thread
	if thread == message && !c.config.serves(channel) {
		// A click outside a thread, in a channel that the config doesn't name, gets its notes in the channel
		// (TestAClickInAWholeChannel).
		notes = ""
	}
	if cb.Type != slack.InteractionTypeBlockActions || len(cb.ActionCallback.BlockActions) == 0 {
		conclude(ctx, ignored, "not_a_button")
		return nil
	}
	button := cb.ActionCallback.BlockActions[0]
	click, ok := clickOf(button)
	if !ok {
		conclude(ctx, ignored, "no_action_in_button")
		return nil
	}
	me, err := c.self(ctx)
	if err != nil {
		c.tell(ctx, channel, notes, cb.User.ID, clickLost)
		return c.lost(ctx, err)
	}
	at := spot{channel: channel, ts: notes}
	e := chat.Event{Kind: chat.Clicked, Direct: direct(channel), Click: &click,
		Place:   chat.Place{Service: service, Workspace: me.TeamID, Channel: channel, Thread: thread},
		Message: chat.Message{ID: message, At: when(message)}}
	if cb.Message.Timestamp == message {
		e.Message = c.messageOf(e.Place, me.TeamID, cb.Message.Msg)
	}
	// A Slack Connect user's own workspace is user.team_id.
	team := cmp.Or(cb.User.TeamID, cb.Team.ID)
	click.Person = personIn(e.Place, team, cb.User.ID)
	person, known := c.who(ctx, team, cb.User.ID)
	if asks := click.Action == chat.Answer || click.Action == chat.Stop; !asks {
		err := c.deliverClick(ctx, to, e)
		if err != nil {
			c.tell(ctx, channel, notes, cb.User.ID, clickLost)
		}
		return err
	}
	if !known {
		conclude(ctx, unmapped, "")
		text, blocks := c.unknown(ctx, team, cb.User.ID, runUnmapped)
		c.tell(ctx, channel, notes, cb.User.ID, text, blocks...)
		return nil
	}
	if click.Action == chat.Answer {
		var a answer
		_ = json.Unmarshal([]byte(button.Value), &a)
		span.SetAttributes(attribute.String("kworkflow.task", a.ID))
		_, ok = c.respond(ctx, at, cb.User.ID, person, a)
	} else {
		at.run = click.Value
		span.SetAttributes(attribute.String("kworkflow.run", at.run))
		ok = c.stopOnce(ctx, at, cb.User.ID, person)
	}
	if !ok {
		return nil
	}
	return c.deliverClick(ctx, to, e)
}

func (c *Chat) deliverClick(ctx context.Context, to Events, e chat.Event) error {
	ctx, cancel := context.WithTimeout(ctx, clickWithin)
	defer cancel()
	return c.deliver(ctx, to, e)
}

// stopOnce stops at.run. When someone else did, this click isn't what stops it, and the person hears that. The
// same person's click counts each time that Slack sends it (TestAClickThatComesAgain).
func (c *Chat) stopOnce(ctx context.Context, at spot, user string, person account) bool {
	var out inbox.Canceled
	if !c.stop(ctx, at, user, person, &out) {
		return false
	}
	if out.AlreadyStopping {
		conclude(ctx, ignored, "already_stopping")
		c.tell(ctx, at.channel, at.ts, user, standing(inbox.RunDetail{Stopping: true}, ""))
	}
	return !out.AlreadyStopping
}

// clickOf is what a button does, as buttonsOf wrote it. The person isn't in it. ok is false for a button
// that opens a page, which Slack does itself, and for one that says nothing the bridge knows.
func clickOf(button *slack.BlockAction) (click chat.Click, ok bool) {
	click = chat.Click{At: when(button.ActionTs), Value: button.Value}
	switch button.ActionID {
	case stopKey:
		click.Action = chat.Stop
	case startAction:
		click.Action = chat.Start
	case cancelAction:
		click.Action = chat.Cancel
	case string(chat.Interrupt):
		click.Action = chat.Interrupt
	default:
		if strings.HasPrefix(button.ActionID, beginAction) {
			click.Action = chat.Begin
			break
		}
		var a answer
		if !strings.HasPrefix(button.ActionID, answerAction) || json.Unmarshal([]byte(button.Value), &a) != nil || a.ID == "" {
			return click, false
		}
		click.Action, click.Value, click.Answer = chat.Answer, "", &chat.TaskAnswer{Task: a.ID, Approved: a.Approved}
		if len(a.Answers) == 1 && len(a.Answers[0]) == 1 {
			click.Answer.Choice = a.Answers[0][0]
		}
	}
	return click, !click.At.IsZero()
}
