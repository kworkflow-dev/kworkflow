package slackbridge

import (
	"context"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

// maxChannelName bounds the name of a code channel, in characters.
const maxChannelName = 200

// OpenChannel opens a code channel for call.Run from the message at call.Home. A call without that message, a run or a
// title goes no further (TestAnOpenNeedsItsOrigin). Only a public channel of this workspace alone gets one
// (TestAHomeThatGetsNoChannel). The run's ID gives the same channel each time, so the bridge keeps nothing
// (TestAnOpenWhoseAnswerGotLost, TestTwoOpensAtOnce).
func (c *Chat) OpenChannel(ctx context.Context, call chat.OpenCall) chat.Opened {
	at := spotOf(call.Home, call.Run)
	if r, ok := c.serves(ctx, "open_channel", at, call.Home); !ok {
		return chat.Opened{Result: r}
	}
	none := func(why string, r chat.Result, err error) chat.Opened {
		c.logger.WarnContext(ctx, "no code channel", "why", why, "run", at.run, "channel", at.channel, "thread", at.ts, "outcome", r.Outcome, "reason", r.Reason, "error", causeOf(err))
		return chat.Opened{Result: r}
	}
	invalid, unanswered := chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	switch {
	case at.ts == "":
		return none("the home isn't a message", invalid, nil)
	case call.Run == "":
		return none("the call has no run", invalid, nil)
	case call.Title == "":
		return none("the call has no title", invalid, nil)
	}
	home, err := c.slack.GetConversationInfoContext(ctx, &slack.GetConversationInfoInput{ChannelID: at.channel})
	if err != nil {
		return none("Slack didn't say what the home channel is", resultOf(err, false), err)
	}
	if home.ID == "" {
		return none("Slack's answer about the home channel has no channel", unanswered, nil)
	}
	if !public(home) {
		return none("the home channel isn't a public channel of this workspace alone", chat.Result{Outcome: chat.Refused, Reason: chat.Access}, nil)
	}
	name := []rune(call.Title)
	opened, err := c.slack.CreateAgentConversationContext(ctx, string(name[:min(len(name), maxChannelName)]),
		slack.CreateAgentConversationOptionSessionID(ids.Short(call.Run)),
		slack.CreateAgentConversationOptionOriginChannelID(at.channel),
		slack.CreateAgentConversationOptionOriginMessageTimestamp(at.ts))
	if err != nil {
		return none("Slack didn't open the channel", resultOf(err, false), err)
	}
	if opened.ChannelID == "" {
		return none("Slack's answer names no channel", unanswered, nil)
	}
	return chat.Opened{Outcome: chat.Done, Place: chat.Place{Service: service, Workspace: call.Home.Workspace, Channel: opened.ChannelID, Thread: opened.ChannelID}}
}

// public says that Slack calls c a channel, and none of private, a direct message, archived or shared.
func public(c *slack.Channel) bool {
	return c.IsChannel && !c.IsPrivate && !c.IsIM && !c.IsMpIM && !c.IsArchived && !c.IsShared && !c.IsExtShared && !c.IsPendingExtShared && !c.IsOrgShared
}
