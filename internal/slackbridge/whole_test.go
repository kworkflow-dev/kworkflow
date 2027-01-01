package slackbridge

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// wholeIn is the whole channel C9, whose home is the first message of place.
func wholeIn(place chat.Place) chat.Place {
	return chat.Place{Service: service, Workspace: place.Workspace, Channel: "C9", Thread: "C9", Home: chat.Home{Channel: place.Channel, Message: place.Thread}}
}

// TestAChannelReadsInOrder reads a whole channel of 200 messages, 7 to a page of Slack's, while more arrive. Each comes
// once, oldest first, with its writer's name, and a read from a time begins there.
func TestAChannelReadsInOrder(t *testing.T) {
	e, c, place := chatting(t)
	e.slack.PageCap = 7
	whole := wholeIn(place)
	say := func(i int) string {
		return e.slack.Add(fakeslack.Post{Channel: "C9", User: "UALICE", Text: fmt.Sprint(i), Bot: fakeslack.Human})
	}
	var want []string
	for i := range 200 {
		want = append(want, say(i))
	}
	var got []string
	for call, pages := (chat.ReadCall{Place: whole}), 0; ; pages++ {
		page := c.ReadThread(t.Context(), call)
		require.Equal(t, chat.Done, page.Outcome)
		for _, m := range page.Messages {
			got = append(got, m.ID)
			require.Equal(t, "alice", m.Person.User)
		}
		if pages == 3 {
			want = append(want, say(200), say(201))
		}
		if call.Cursor = page.Next; call.Cursor == "" {
			break
		}
	}
	require.Equal(t, want, got)

	page := c.ReadThread(t.Context(), chat.ReadCall{Place: whole, Since: when(want[195])})
	require.Equal(t, want[195:202], idsOf(page.Messages))
}

// TestABigChannelReadsInParts reads a channel whose messages don't fit in one answer. Each message comes once, in order.
func TestABigChannelReadsInParts(t *testing.T) {
	e, c, place := chatting(t)
	big := strings.Repeat("a", 200<<10)
	var want []string
	for range 12 {
		want = append(want, e.slack.Add(fakeslack.Post{Channel: "C9", User: "UALICE", Text: big, Bot: fakeslack.Human}))
	}
	var got []string
	for call, pages := (chat.ReadCall{Place: wholeIn(place)}), 0; ; pages++ {
		page := c.ReadThread(t.Context(), call)
		require.Equal(t, chat.Done, page.Outcome)
		require.Less(t, len(page.Messages), len(want), "a page holds at most chat.MaxPage")
		got = append(got, idsOf(page.Messages)...)
		if call.Cursor = page.Next; call.Cursor == "" {
			break
		}
	}
	require.Equal(t, want, got)
}

func idsOf(messages []chat.Message) (ids []string) {
	for _, m := range messages {
		ids = append(ids, m.ID)
	}
	return ids
}

// originBlocks are the blocks of Slack's copy of the message that C9 was made for, as Slack sent them.
func originBlocks() slack.Blocks {
	return slack.Blocks{BlockSet: []slack.Block{
		slack.NewContextBlock(originID, slack.NewTextBlockObject(slack.MarkdownType, "<https://example.slack.com/archives/C1/p1|Context> from <#C1>:", false, false)),
		slack.NewSectionBlock(slack.NewTextBlockObject(slack.MarkdownType, "&gt; <@UKWORKFLOW> make a channel", false, false), nil, nil, slack.SectionBlockOptionBlockID("agent_channel_origin_status_1")),
	}}
}

// TestSlacksCopyIsNobodysMessage reads and hears Slack's copy of the message that a channel was made for. Its user is
// the person, but it is nobody's message. Without its block, a message like it is the person's.
func TestSlacksCopyIsNobodysMessage(t *testing.T) {
	e, c, place := chatting(t)
	text := "<https://example.slack.com/archives/C1/p1|Context> from <#C1>: > <@UKWORKFLOW> make a channel"
	origin := e.slack.Add(fakeslack.Post{Channel: "C9", User: "UALICE", Text: text, Bot: fakeslack.Human, Blocks: originBlocks()})
	plain := e.slack.Add(fakeslack.Post{Channel: "C9", User: "UALICE", Text: text, Bot: fakeslack.Human})
	page := c.ReadThread(t.Context(), chat.ReadCall{Place: wholeIn(place)})
	require.Equal(t, []string{origin, plain}, idsOf(page.Messages))
	require.Nil(t, page.Messages[0].Person)
	require.NotNil(t, page.Messages[1].Person)

	r := newRoom(t)
	copied := map[string]any{"channel": "C9", "user": "UALICE", "ts": "1700000000.000100", "text": text, "blocks": originBlocks().BlockSet}
	require.Empty(t, r.event(copied))
	changed := map[string]any{"subtype": "message_changed", "channel": "C9", "message": copied, "previous_message": copied}
	require.Empty(t, r.event(changed), "making or archiving the channel changes the copy's blocks")
}

// TestRepliesInAWholeChannel sends replies in threads of a channel that the config doesn't name, which can be a whole
// channel. The run takes one under the bot's message, and one that mentions it. In a listed channel and in a direct
// message each is the reply of a thread, as before.
func TestRepliesInAWholeChannel(t *testing.T) {
	r := newRoom(t)
	reply := func(channel, parent, text string) map[string]any {
		return map[string]any{"channel": channel, "user": "UALICE", "ts": "1700000000.000200", "thread_ts": "1700000000.000100", "parent_user_id": parent, "text": text}
	}
	for _, tt := range []struct {
		channel, parent, text string
		taken                 bool
	}{
		{"C9", fakeslack.BotUser, "yes", true},
		{"C9", "UBOB", "yes", false},
		{"C9", "UBOB", mention + "yes", true},
		{"C9", "UOTHERBOT", "yes", false},
		{"C1", "UBOB", "yes", true},
		{"D1", "UBOB", "yes", true},
	} {
		name := fmt.Sprintf("%s under %s: %s", tt.channel, tt.parent, tt.text)
		events := r.event(reply(tt.channel, tt.parent, tt.text))
		require.Equal(t, tt.taken, len(events) == 1, name)
		edit := map[string]any{"subtype": "message_changed", "channel": tt.channel, "message": with(reply(tt.channel, tt.parent, tt.text+"!"), "edited", map[string]any{"user": "UALICE", "ts": "1700000000.000300"}),
			"previous_message": reply(tt.channel, tt.parent, tt.text)}
		require.Equal(t, tt.taken, len(r.event(edit)) == 1, "an edit of "+name)
	}
	top := map[string]any{"channel": "C9", "user": "UALICE", "ts": "1700000000.000400", "text": "hi"}
	require.Equal(t, "1700000000.000400", only(t, r.event(top)).Place.Thread, "the server makes it the whole channel's")
	gone := map[string]any{"subtype": "message_deleted", "channel": "C9", "deleted_ts": "1700000000.000400", "previous_message": top}
	require.Equal(t, chat.Deleted, only(t, r.event(gone)).Kind)
	archived := map[string]any{"subtype": "channel_archive", "channel": "C9", "user": fakeslack.BotUser, "ts": "1700000000.000500", "text": "archived the channel"}
	require.Equal(t, chat.Closed, only(t, r.event(archived)).Kind, "TestAnArchiveIsNobodysMessage has the rest")
}

func with(m map[string]any, key string, value any) map[string]any {
	out := maps.Clone(m)
	out[key] = value
	return out
}

// TestAClickInAWholeChannel presses a button of a post in C9, without replies and with them. The note for the person
// is in the channel, not in a thread. In C1, a listed channel, and in a direct message, it is in the thread of the post,
// as before. A click on a post in a thread inside C9 is answered in that thread.
func TestAClickInAWholeChannel(t *testing.T) {
	r := newRoom(t)
	stop := chat.Post{Key: "open", Run: stubRun, Parts: []chat.Part{lineOf("A run")}, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}}}
	for _, tt := range []struct {
		channel        string
		replies, under bool
	}{{"C9", false, false}, {"C9", true, false}, {"C1", true, true}, {"D1", false, true}} {
		id := r.fs.Add(fakeslack.Post{Channel: tt.channel, Bot: fakeslack.Bot, Text: "A run"})
		p := r.post(id)
		p.Blocks = slack.Blocks{BlockSet: r.layout(t.Context(), stop, true)[0].blocks}
		if tt.replies {
			p.Thread = id
		}
		cb := pressed(t, p, "UNOBODY", "Stop")
		require.NoError(t, r.TakeClick(t.Context(), cb, deliver(func(context.Context, chat.Event) error { return nil })))
		notes := toldTo(r.fs, "UNOBODY")
		require.NotEmpty(t, notes)
		want := ""
		if tt.under {
			want = id
		}
		require.Equal(t, want, notes[len(notes)-1].Thread, fmt.Sprint(tt.channel, " with replies: ", tt.replies))
	}
	root := r.fs.Add(fakeslack.Post{Channel: "C9", User: "UALICE", Bot: fakeslack.Human, Text: "a question"})
	id := r.fs.Add(fakeslack.Post{Channel: "C9", Thread: root, Bot: fakeslack.Bot, Text: "A run"})
	p := r.post(id)
	p.Blocks, p.Thread = slack.Blocks{BlockSet: r.layout(t.Context(), stop, true)[0].blocks}, root
	require.NoError(t, r.TakeClick(t.Context(), pressed(t, p, "UNOBODY", "Stop"), deliver(func(context.Context, chat.Event) error { return nil })))
	notes := toldTo(r.fs, "UNOBODY")
	require.Equal(t, root, notes[len(notes)-1].Thread)
}

// TestAWholeChannelHasNoThread posts, changes a post and tells a person in a whole channel: all in the channel. A long
// post there takes several messages, as in a thread. The bridge shows no status line in a whole channel.
func TestAWholeChannelHasNoThread(t *testing.T) {
	e, c, place := chatting(t)
	whole := wholeIn(place)
	post := chat.Post{Key: "a", Run: stubRun, Parts: []chat.Part{lineOf("One"), lineOf("Two")}}
	out := c.Post(t.Context(), chat.PostCall{Place: whole, Post: post}, nil)
	require.Equal(t, chat.Done, out.Outcome)
	require.Equal(t, chat.Done, c.Change(t.Context(), chat.ChangeCall{Place: whole, Post: post, Message: out.Messages[0]}).Outcome)
	require.Equal(t, chat.Done, c.Tell(t.Context(), chat.TellCall{Place: whole, Person: "UALICE", Post: post}).Outcome)
	long := chat.Post{Key: "reply/1", Parts: slices.Repeat([]chat.Part{{Markdown: strings.Repeat("a ", 1500)}}, 3)}
	require.Len(t, c.Post(t.Context(), chat.PostCall{Place: whole, Post: long}, nil).Messages, 3)
	sent := e.slack.Sent(func(p fakeslack.Post) bool { return p.Channel == "C9" && p.Bot == "" })
	require.NotEmpty(t, sent)
	for _, p := range sent {
		require.Empty(t, p.Thread, p.Method)
	}
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}, c.Status(t.Context(), chat.StatusCall{Place: whole, Text: "is reading"}))
	require.Equal(t, chat.Done, c.Status(t.Context(), chat.StatusCall{Place: place, Text: "is reading"}).Outcome)
}

// asksInC1 has Alice write text at the top of C1 and the bridge give it to the agent, with what came before in C1.
func (e *traced) asksInC1(text string) []string {
	e.Helper()
	ask := adds(e.slack, "", "UALICE", text)
	adds(e.slack, "", "UBOB", "later")
	place := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	out := e.Chat().MessageAgent(e.Context(), chat.AgentMessageCall{Place: place, Person: "UALICE", Message: ask, Text: text})
	require.Equal(e, chat.Done, out.Outcome)
	var kept []string
	for _, m := range e.talks.last().Messages {
		name, _, _ := strings.Cut(m.Text, " ")
		kept = append(kept, name)
	}
	return kept
}

// In a whole channel the agent reads what came before it in the channel. When that is long, it keeps the newest.
func TestAWholeChannelsContext(t *testing.T) {
	e := newTraced(t)
	for i := range 100 {
		adds(e.slack, "", "UBOB", fmt.Sprintf("m%d %s", i, strings.Repeat("x", 900)))
	}
	kept := e.asksInC1("and?")
	require.Equal(t, "m99", kept[len(kept)-1])
	require.Equal(t, fmt.Sprint("m", 100-len(kept)), kept[0], "the newest, with no gap and no first message")
	require.Equal(t, 100-len(kept), e.talks.last().Omitted)
	require.Greater(t, len(kept), 12)
}

// The context of a message in a whole channel costs one read however old the channel is. It is the page of the newest
// messages up to that message, oldest first.
func TestAWholeChannelReadsOnePageForContext(t *testing.T) {
	e := newTraced(t)
	e.slack.PageCap = 7
	for i := range 30 {
		adds(e.slack, "", "UBOB", fmt.Sprint("m", i))
	}
	calls := e.slack.calls("/api/conversations.history")
	require.Equal(t, []string{"m24", "m25", "m26", "m27", "m28", "m29"}, e.asksInC1("and?"))
	require.Equal(t, calls+1, e.slack.calls("/api/conversations.history"))
}

// Slack's copy of the message a channel was made for stays in the agent's context, because nothing else in the
// channel shows what the person asked for.
func TestTheAgentReadsSlacksCopy(t *testing.T) {
	e := newTraced(t)
	e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "Context from C1: make a channel", Bot: fakeslack.Human, Blocks: originBlocks()})
	require.Equal(t, []string{"Context"}, e.asksInC1("and?"))
}
