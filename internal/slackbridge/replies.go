package slackbridge

import (
	"cmp"
	"context"
	"net/http"
	"strings"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// reply is what became of a person's reply in a run's thread, until a post in the thread says
// it.
type reply struct {
	ts string
}

const (
	// stopKey is the key of the post that says who stopped the run. Its title is their Slack ID.
	stopKey  = "stop"
	heardKey = "heard/"
	keepsOn  = "What I've already started can go on for a while."
	// howToStop is for the agent that answers in a run's thread.
	howToStop = "Someone who may send messages here presses Stop on the thread's first message, or replies with only the word stop. Slack then asks them to confirm. A stopped run can't be resumed."
)

// The replies that are for the bridge and not for the run, when they have no other word.
const (
	stopWord = "stop"
)

// unmentioned is text without its mentions of the bot.
func (b *apis) unmentioned(text string) string {
	if me := b.me.Load(); me != nil {
		text = strings.ReplaceAll(text, "<@"+me.UserID+">", "")
	}
	return text
}

// readRun is run as its channel's reader sees it.
func (b *apis) readRun(ctx context.Context, run string) (detail inbox.RunDetail, err error) {
	ch, _ := b.config.channel(run)
	err = b.inbox.read(ctx, runPath(run), ch, &detail)
	return detail, err
}

// stop has the inbox stop at.run for person, who clicked as user, and tells them when it doesn't. What the
// inbox says goes into out.
func (b *apis) stop(ctx context.Context, at spot, user string, person account, out any) bool {
	err := b.inbox.call(ctx, http.MethodPost, runPath(at.run)+"/cancel", person, nil, out)
	if err != nil {
		b.refusedBy(ctx, "stop a run", user, err)
		b.tell(ctx, at.channel, at.ts, user, stopRefusal(err))
	}
	return err == nil
}

func stopRefusal(err error) string {
	if unconfirmedBy(err) {
		return "I don't know whether that stopped me. Try again."
	}
	switch statusOf(err) {
	case http.StatusForbidden:
		return cmp.Or(accountNote(err), "I can't stop for you. Only people who may send messages here can stop me.")
	case http.StatusNotFound:
		return "I couldn't stop: this is long over, or you don't have access to it."
	case http.StatusConflict:
		return "This is already over."
	}
	return "I couldn't stop."
}

// standing is a sentence or two on where a run is.
func standing(run inbox.RunDetail, stopper string) string {
	step := run.Current()
	switch {
	case run.Close != nil:
		return "This is over."
	case stopper != "":
		return "<@" + stopper + "> asked me to stop, so I'm stopping. " + keepsOn
	case run.Stopping:
		return "I'm stopping. " + keepsOn
	case step == nil:
		return "I'm between two steps."
	}
	on := bold(named(run.Descriptions, step.Name)) + again(*step)
	switch {
	case step.Kind == ir.KindApproval:
		line := "I'm waiting for a decision: " + on + "."
		if step.MessagesTo != "" {
			return line
		}
		return line + " A reply here doesn't decide it."
	case step.Kind == ir.KindWaitEvent:
		return "I'm waiting for an event: " + on + "."
	case step.EndsLast():
		return "I'm on " + on + chat.EndsLastNow
	case step.TriesAgain():
		return "I'm on " + on + chat.TriesSoon
	case step.AsksSomeone() || len(run.Tasks) > 0:
		return "I'm on " + on + ", and I'm waiting for an answer. A reply here doesn't give it."
	}
	return "I'm on " + on + "."
}

func plainText(text string) *slack.TextBlockObject {
	return slack.NewTextBlockObject(slack.PlainTextType, text, false, false)
}
