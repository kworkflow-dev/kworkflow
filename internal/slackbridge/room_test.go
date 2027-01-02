package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// slackRoom is a chattest.Room on the fake Slack.
type slackRoom struct {
	*Chat
	t     *testing.T
	fs    *fakeSlack
	runs  *stubInbox
	talks *stubTalks
}

func newRoom(t *testing.T) *slackRoom {
	talks, runs, b, fs, _ := newTalkStub(t)
	fs.Gone = true
	return &slackRoom{b.Chat(), t, fs, runs, talks}
}

func TestSlackIsABridge(t *testing.T) {
	chattest.Suite(t, func(t *testing.T) chattest.Room { return newRoom(t) })
}

func (r *slackRoom) Channel() chat.Place {
	return chat.Place{Service: service, Workspace: "T1", Channel: "C1"}
}

// told are the events that Events took. It names who did each from records, as the server does.
type told struct {
	records map[string]string
	events  []chat.Event
	err     error
}

func (h *told) Deliver(_ context.Context, e chat.Event) error {
	if h.err != nil {
		return h.err
	}
	named := func(p *chat.Person) {
		team, user := accountIn(e.Place, p.ID)
		p.User = h.records[service+":"+team+"/"+user]
	}
	if e.Message.Person != nil {
		named(e.Message.Person)
	}
	if e.Click != nil {
		named(&e.Click.Person)
	}
	h.events = append(h.events, e)
	return nil
}

// event has the bridge take msg as Slack's Socket Mode sends it.
func (r *slackRoom) event(msg map[string]any) []chat.Event {
	r.t.Helper()
	msg["type"] = "message"
	raw, err := json.Marshal(map[string]any{"type": "event_callback", "team_id": "T1", "event": msg})
	require.NoError(r.t, err)
	e, err := slackevents.ParseEvent(raw, slackevents.OptionNoVerifyToken())
	require.NoError(r.t, err)
	got := told{records: r.runs.records}
	require.NoError(r.t, r.TakeEvent(r.t.Context(), e, &got))
	return got.events
}

func (r *slackRoom) post(id string) fakeslack.Post {
	r.t.Helper()
	got := r.fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" && p.TS == id })
	require.Len(r.t, got, 1)
	return got[0]
}

func only(t *testing.T, events []chat.Event) chat.Event {
	t.Helper()
	require.Len(t, events, 1)
	return events[0]
}

func (r *slackRoom) Say(place chat.Place, person chat.Person, text string) chat.Event {
	return only(r.t, r.say(place, person, text))
}

func (r *slackRoom) say(place chat.Place, person chat.Person, text string) []chat.Event {
	id := r.fs.Add(fakeslack.Post{Channel: place.Channel, Thread: place.Thread, User: person.ID, Text: typedIn(text), Bot: fakeslack.Human})
	msg := fakeslack.Message(r.post(id), false)
	msg["channel"] = place.Channel
	return r.event(msg)
}

var escapedMention = regexp.MustCompile(`&lt;([@!][^&]+)&gt;`)

// typedIn is what Slack sends for text whose mentions its writer picked from Slack's list.
func typedIn(text string) string {
	return escapedMention.ReplaceAllString(escape(text), "<$1>")
}

func (r *slackRoom) Edit(e chat.Event, text string) chat.Event {
	before := fakeslack.Message(r.post(e.Message.ID), false)
	r.fs.Mu.Lock()
	for i := range r.fs.Posts {
		if p := &r.fs.Posts[i]; p.TS == e.Message.ID {
			p.Text, p.More = typedIn(text), map[string]any{"edited": map[string]any{"user": p.User, "ts": fmt.Sprintf("%d.000000", time.Now().Unix())}}
		}
	}
	r.fs.Mu.Unlock()
	return only(r.t, r.event(map[string]any{"subtype": "message_changed", "channel": e.Place.Channel, "message": fakeslack.Message(r.post(e.Message.ID), false), "previous_message": before}))
}

func (r *slackRoom) Delete(place chat.Place, id string) chat.Event {
	before := r.post(id)
	r.fs.Remove(id)
	events := r.event(map[string]any{"subtype": "message_deleted", "channel": place.Channel, "deleted_ts": id, "previous_message": fakeslack.Message(before, false)})
	if before.Bot != fakeslack.Human {
		require.Empty(r.t, events)
		return chat.Event{}
	}
	return only(r.t, events)
}

func (r *slackRoom) Shown(id string) string {
	p := r.post(id)
	if len(p.Blocks.BlockSet) == 0 {
		return unescape(p.Text)
	}
	text, _ := flatten(p.Blocks)
	out := []string{text}
	for _, block := range p.Blocks.BlockSet {
		actions, ok := block.(*slack.ActionBlock)
		if !ok {
			continue
		}
		for _, element := range actions.Elements.ElementSet {
			button := element.(*slack.ButtonBlockElement)
			out = append(out, button.Text.Text, button.URL)
			if button.Confirm != nil {
				out = append(out, button.Confirm.Text.Text)
			}
		}
	}
	return strings.Join(out, "\n")
}

var pinged = regexp.MustCompile(`<@([^>|]+)|<!([^>|]+)`)

func (r *slackRoom) Mentioned(id string) (out []string) {
	p := r.post(id)
	var look func(v any)
	look = func(v any) {
		text := ""
		switch v := v.(type) {
		case string:
			text = v
		case []any:
			for _, e := range v {
				look(e)
			}
		case map[string]any:
			switch v["type"] {
			case "user":
				text = fmt.Sprintf("<@%s>", v["user_id"])
			case "broadcast", "usergroup":
				text = "<!everyone>"
			case "mrkdwn":
				text = fmt.Sprint(v["text"])
			case "text", "plain_text", "link":
			default:
				for _, e := range v {
					look(e)
				}
			}
		}
		for _, m := range pinged.FindAllStringSubmatch(text, -1) {
			if who := m[1] + m[2]; !strings.HasPrefix(who, "date^") && !slices.Contains(out, who) {
				out = append(out, who)
			}
		}
	}
	look(p.Text)
	encoded, err := json.Marshal(p.Blocks)
	require.NoError(r.t, err)
	var blocks any
	require.NoError(r.t, json.Unmarshal(encoded, &blocks))
	look(blocks)
	return out
}

func (r *slackRoom) Pings(person string) []string {
	return []string{"<@" + person + ">", "<!channel>", "<!here|here>", "<!subteam^S1>", "@channel"}
}

func (r *slackRoom) Mention() string { return strings.TrimSpace(mention) }

func (r *slackRoom) Marked(id string) bool {
	return len(reactions(r.fs, "reactions.add", id)) > len(reactions(r.fs, "reactions.remove", id))
}

func (r *slackRoom) Notes(person string) (out []string) {
	for _, p := range toldTo(r.fs, person) {
		out = append(out, p.Text)
	}
	return out
}

func (r *slackRoom) Press(id string, person chat.Person, label string) chat.Event {
	r.t.Helper()
	got := told{records: r.runs.records}
	require.NoError(r.t, r.TakeClick(r.t.Context(), pressed(r.t, r.post(id), person.ID, label), &got))
	return only(r.t, got.events)
}

func (r *slackRoom) Offer(requests ...chat.Request) {
	r.runs.requests = map[string][]inbox.RequestItem{}
	for _, q := range requests {
		r.config.Channels = append(r.config.Channels, Channel{Namespace: q.Namespace, Name: q.Workflow, Channel: r.Channel().Channel, Reader: Reader{User: "watcher"}})
		r.runs.requests["alice"] = append(r.runs.requests["alice"], q.RequestItem)
	}
}

func (r *slackRoom) AgentAnswers() {
	r.config.Agents = map[string]Agent{r.Channel().Channel: {Namespace: "team-a", Name: "coder"}}
}

func (r *slackRoom) Started() []string { return slices.Collect(maps.Keys(r.runs.starts)) }

func (r *slackRoom) Sent(run string) []string { return slices.Collect(maps.Values(r.runs.texts[run])) }

// Tab is the text of each block of the tab key in place's channel, one to a line.
func (r *slackRoom) Tab(place chat.Place, key string) string {
	r.fs.Mu.Lock()
	defer r.fs.Mu.Unlock()
	view, ok := r.fs.Views[place.Channel][key]
	if !ok {
		return ""
	}
	var out []string
	for _, b := range view.Blocks.BlockSet {
		switch b := b.(type) {
		case *slack.SectionBlock:
			out = append(out, b.Text.Text)
		case *slack.MarkdownBlock:
			out = append(out, b.Text)
		}
	}
	return strings.Join(out, "\n")
}

func (r *slackRoom) Bar(place chat.Place) []string {
	r.fs.Mu.Lock()
	defer r.fs.Mu.Unlock()
	var out []string
	for _, item := range r.fs.Bars[place.Channel] {
		out = append(out, item.Label+" "+item.URL)
	}
	return out
}
