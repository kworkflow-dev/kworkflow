package slackbridge

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/slack-go/slack"
)

// talkKey is the inbox's key for the conversation in a thread.
func talkKey(channel, ts string) string { return channel + ":" + ts }

func (a Agent) path() string {
	return "/v1/conversations/" + url.PathEscape(a.Namespace) + "/" + url.PathEscape(a.Name)
}

// working is the reaction on a message while the agent has it.
const working = "eyes"

var (
	// anyMention also finds a mention of a group or of everyone in the channel.
	anyMention = regexp.MustCompile(`<(?:@|!subteam\^|!here|!channel|!everyone)`)
)

// unconfirmedBy says whether err leaves open that the inbox did what it was asked.
func unconfirmedBy(err error) bool {
	status := statusOf(err)
	return status == 0 || status >= http.StatusInternalServerError
}

// pause is how long to wait after the last of fails failures in a row, err. base is the wait after the
// first. It is at least as long as Slack asks.
func pause(base time.Duration, fails int, err error) time.Duration {
	wait := min(base<<min(fails-1, 10), time.Minute)
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		wait = max(wait, limited.RetryAfter)
	}
	return wait
}

const replyPrefix = "reply/"

// noReply is the title of a post in which the bridge says that a turn failed or had no reply.
const noReply = "no reply"

// replyPost is a post with a part of a reply. text is what the blocks say, for notifications
// and for when Slack refuses the blocks.
type replyPost struct {
	text   string
	blocks []slack.Block
}

// rendering lets one reply render at a time. A hostile one can take most of the bridge's memory
// limit, so several at once could pass it.
var rendering sync.Mutex

// render is an agent's text as the posts that show it, all in a quote when quoted. whole is false when it is too long.
func (b *apis) render(ctx context.Context, text string, quoted bool) (posts []replyPost, whole bool) {
	rendering.Lock()
	defer rendering.Unlock()
	read := truncate(text, maxSource)
	nodes := b.pieces(ctx, read, markdown)
	if quoted {
		nodes = inQuote(nodes)
	}
	parts, whole := split(nodes)
	for _, part := range parts {
		posts = append(posts, replyPost{written(part), rendered(part)})
	}
	return posts, whole && read == text
}

// What the bridge once added to a reply. withoutHints cuts them from the posts of threads that it began.
const (
	noteReset        = "_The agent's session was gone, so it no longer knows what was said before._\n\n"
	noteReread       = "_The agent's session was gone, so it knows only what it could read in this thread._\n\n"
	hintDirect       = "\n\n_Reply in this thread to go on. A new message outside it starts a new conversation._"
	hintCalled       = "\n\n_Reply in this thread to go on. You don't need to mention me again. I don't answer a message that mentions only other people, but I read it with the next one I answer._"
	hintCalledAlone  = "\n\n_Reply in this thread to go on. You don't need to mention me again. I don't get a message that mentions only other people._"
	hintPartway      = "\n\n_Mention me again in this thread to go on. I answer only the messages that mention me, and read the others along with them._"
	hintPartwayAlone = "\n\n_Mention me again in this thread to go on. The agent gets only the messages that mention me._"
	hintNear         = "\n\n_I started nothing for that message. To start a run, write "
	hintGoOn         = "\n\n_Reply in this thread to go on._"
	hintGoOnPartway  = "\n\n_Mention me again in this thread to go on._"
	cutShort         = "\n\n_The rest of this reply is too long for Slack. Ask me for a shorter one._"
)

// withoutHints is a reply the bridge posted without what the bridge added.
func withoutHints(text string) string {
	for _, added := range []string{noteReset, noteReread, hintDirect, hintCalled, hintCalledAlone, hintPartway, hintPartwayAlone, hintGoOn, hintGoOnPartway} {
		text = strings.TrimSuffix(strings.TrimPrefix(text, added), added)
	}
	if i := strings.LastIndex(text, hintNear); i >= 0 {
		text = text[:i]
	}
	return text
}
