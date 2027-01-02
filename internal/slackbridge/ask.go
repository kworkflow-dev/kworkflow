package slackbridge

import (
	"context"
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

// place is where a person asked for a run. The thread is the run's from the message or the click
// at after on, and what was said before isn't for the run. about is the request's. after and about
// are "" for a thread that the bridge opened. by is the person who asked, or "" for a run that an older
// bridge started.
type place struct{ channel, ts, after, about, by string }

// String names p for the inbox, which gives it back with the run.
func (p place) String() string {
	s := strings.Join([]string{p.channel, p.ts, p.after, p.about}, ":")
	if p.by != "" {
		s += ":" + p.by
	}
	return s
}

// placeOf reads a place as String wrote it. A person who isn't one of Slack's IDs is nobody (TestWhoAskedForARun).
func placeOf(thread string) (place, bool) {
	parts := strings.Split(thread, ":")
	if len(parts) < 4 || len(parts) > 5 || slices.Contains(parts, "") {
		return place{}, false
	}
	p := place{parts[0], parts[1], parts[2], parts[3], ""}
	if len(parts) == 5 && isSlackID(parts[4]) {
		p.by = parts[4]
	}
	return p, true
}

// request is a run that a person asked for, and what the Start button of its card holds. Key names
// the message that asked, so a retry or a second click gets the same run.
type request struct {
	User      string         `json:"user"`
	Namespace string         `json:"namespace,omitempty"`
	Workflow  string         `json:"workflow,omitempty"`
	Version   string         `json:"version,omitempty"`
	Input     map[string]any `json:"input,omitempty"`
	Key       string         `json:"key,omitempty"`
}

// about names the work that r asks for, whoever asks.
func (r request) about() string {
	input, _ := json.Marshal(r.Input)
	return ids.Short(r.Namespace + "/" + r.Workflow + " " + string(input))
}

const (
	startAction  = "ask-start"
	cancelAction = "ask-cancel"
	// beginAction starts the action ID of a button that starts what its phrase asks for, and Slack wants one for each button in a block.
	beginAction = "begin-"
)

// shows says whether channel shows the runs of the Workflow namespace/name.
func (c Config) shows(channel, namespace, name string) bool {
	ch, ok := c.channel("run/" + namespace + "/" + name + "/")
	return ok && ch.Channel == channel
}

// namespaces are those whose runs channel shows.
func (c Config) namespaces(channel string) []string {
	var out []string
	for _, ch := range c.Channels {
		if ch.Channel == channel && !slices.Contains(out, ch.Namespace) {
			out = append(out, ch.Namespace)
		}
	}
	return out
}

// serves says whether the config names channel, or its direct messages. DirectMessages itself is no channel.
func (c Config) serves(channel string) bool {
	_, agent := c.agent(channel)
	return channel != DirectMessages && (agent || len(c.namespaces(channel)) > 0)
}

// served are the channels that the config names, as the server's grants name them.
func (c Config) served() []string {
	out := slices.Collect(maps.Keys(c.Agents))
	if i := slices.Index(out, DirectMessages); i >= 0 {
		out[i] = intake.Direct
	}
	for _, ch := range c.Channels {
		out = append(out, ch.Channel)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// alreadyOpen says that run was there first, with a link to its thread when it has one.
func (b *Bridge) alreadyOpen(ctx context.Context, run string) string {
	if at, ok := b.threadOf(ctx, run); ok {
		if _, err := b.self(ctx); err == nil {
			return "This is <" + b.threadLink(at) + "|already under way>, so I started nothing new."
		}
	}
	return "This is already under way in the run `" + escape(run) + "`, so I started nothing new."
}

// threadOf is where run shows. The server knows that when it keeps the threads.
func (b *Bridge) threadOf(ctx context.Context, run string) (place, bool) {
	at, err := b.Chat().threadOf(ctx, run)
	if err != nil {
		b.logger.WarnContext(ctx, "look for a run's thread", "run", run, "error", err)
	}
	return place{channel: at.Channel, ts: at.Thread}, at.Thread != ""
}

// threadLink leads to the thread at at, or to its channel when the thread is the whole channel (TestALinkToAChannel).
func (b *apis) threadLink(at place) string {
	if at.ts == at.channel {
		return b.channelLink(at.channel)
	}
	return b.permalink(at.channel, at.ts, at.ts)
}

// isSlackID says whether id is the ID of a user in Slack. A person from another workspace has its ID after a slash.
func isSlackID(id string) bool { return slackID.MatchString(slackUser(id)) }

var slackID = regexp.MustCompile(`^[A-Z0-9]+$`)

// slackLink finds a link as Slack writes it in a message.
var slackLink = regexp.MustCompile(`<((?:https?|mailto):[^|>]*)(?:\|[^>]*)?>`)

// asTyped is a message's text as its writer typed it.
func asTyped(text string) string { return unescape(slackLink.ReplaceAllString(text, "$1")) }
