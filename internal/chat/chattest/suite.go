package chattest

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// Room is a chat.Bridge with the people and the screen of its chat service, such as a fake of that service,
// and an inbox behind it.
type Room interface {
	chat.Bridge
	// Channel is a channel that the bot can read and post in.
	Channel() chat.Place
	Say(place chat.Place, person chat.Person, text string) chat.Event
	Edit(e chat.Event, text string) chat.Event
	Delete(place chat.Place, id string) chat.Event
	// Shown is all that a person can read of the message with id: its text, and for each button its label,
	// the question before the click counts, and the page that it opens.
	Shown(id string) string
	// Mentioned are the IDs of the people whom the message with id mentions, with "everyone" for a whole
	// channel.
	Mentioned(id string) []string
	// Pings are the texts that mention the person with the ID person, or everyone, when somebody types them.
	// The person's own is first.
	Pings(person string) []string
	// Mention is what somebody types to mention the bot.
	Mention() string
	// Marked says that the message with id has the bot's mark.
	Marked(id string) bool
	// Notes are what the chat service showed to the person with the ID person and to nobody else.
	Notes(person string) []string
	// Tab is all that a person can read in the tab key of the whole channel at place, or "" for none, and Bar each
	// link over its message box as its label, a space and its page.
	Tab(place chat.Place, key string) string
	Bar(place chat.Place) []string
	// Press has person press the button that says label under the message with id, and answer yes when the
	// service asks. It returns the event that the bridge makes of it.
	Press(id string, person chat.Person, label string) chat.Event
	// Offer has the inbox list requests in Channel, and AgentAnswers has an agent answer there.
	Offer(requests ...chat.Request)
	AgentAnswers()
	// Started are the runs that the inbox started, and Sent the texts of the messages that run took.
	Started() []string
	Sent(run string) []string
}

// Suite checks what a thread's workflow needs of every bridge. newRoom returns a room without messages.
func Suite(t *testing.T, newRoom func(t *testing.T) Room) {
	alice, bob := chat.Person{ID: "UALICE", User: "alice"}, chat.Person{ID: "UBOB"}
	line := func(pieces ...chat.Piece) chat.Part { return chat.Part{Line: pieces} }
	for name, check := range map[string]func(t *testing.T, r *room){
		"a whole channel has tabs and a bar": func(t *testing.T, r *room) {
			whole := r.Channel()
			whole.Thread = whole.Channel
			show := func(p chat.Place, text string) chat.Result {
				post := chat.Post{Key: "tab/progress", Parts: []chat.Part{line(chat.Piece{Text: "Write the fix"}), {Markdown: text}}}
				return r.ShowTab(context.Background(), chat.TabCall{Place: p, Key: "progress", Name: "Progress", Post: post})
			}
			require.Equal(t, chat.Done, show(whole, "**one**").Outcome)
			require.Equal(t, chat.Done, show(whole, "**two**").Outcome)
			shows := r.Tab(whole, "progress")
			require.Contains(t, shows, "Write the fix")
			require.Contains(t, shows, "two")
			require.NotContains(t, shows, "one", "a tab shows its newest post alone")
			thread := r.Channel()
			thread.Thread = r.Say(thread, alice, "hi").Message.ID
			require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}, show(thread, "three"), "a thread has no tabs")
			links := []chat.BarLink{{Label: "Issue 7", URL: "https://example.com/7"}}
			require.Equal(t, chat.Done, r.SetBar(context.Background(), chat.BarCall{Place: whole, Links: links}).Outcome)
			require.Equal(t, []string{"Issue 7 https://example.com/7"}, r.Bar(whole))
		},
		"a post keeps its marks": func(t *testing.T, r *room) {
			asked := r.Say(r.Channel(), alice, "review 7")
			post := chat.Post{Key: "news/1", Run: "run/ns/w/1", Kind: "agent", Answers: []string{asked.Message.ID}, Parts: []chat.Part{line(chat.Piece{Text: "On it."})}}
			id := r.post(asked.Place, post)[0]
			got := r.read(asked.Place)
			require.Len(t, got, 2)
			require.Equal(t, asked.Message, got[0], "an event and a read give a message one identity")
			require.Empty(t, got[0].Key+got[0].Run, "a person's message has no marks")
			require.Equal(t, chat.Message{ID: id, At: got[1].At, Text: got[1].Text, Key: post.Key, Run: post.Run, Answers: post.Answers}, got[1])
		},
		"a post begins a thread": func(t *testing.T, r *room) {
			ids := r.post(r.Channel(), chat.Post{Key: "first", Run: "run/ns/w/1", Parts: []chat.Part{line(chat.Piece{Text: "A run"})}})
			require.Len(t, ids, 1)
			place := r.Channel()
			place.Thread = ids[0]
			reply := r.Say(place, alice, "hello")
			require.Equal(t, []string{ids[0], reply.Message.ID}, idsOf(r.read(place)))
			require.Equal(t, ids, idsOf(r.read(r.Channel())), "a channel has the messages that begin a thread")
		},
		"a long post goes on from what is there": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			long := chat.Post{Key: "reply/1"}
			for _, letter := range "abcdefgh" {
				long.Parts = append(long.Parts, chat.Part{Markdown: "begin-" + string(letter) + " " + strings.Repeat("word ", 400) + "end-" + string(letter)})
			}
			ids := r.post(place, long)
			r.showsOnce(ids, long)
			for i, m := range r.read(place)[1:] {
				require.Equal(t, i, m.Part)
			}
			for _, id := range ids[1:] {
				r.Delete(place, id)
			}
			again := r.Post(t.Context(), chat.PostCall{SendBy: time.Now().Add(time.Minute), Place: place, Post: long}, ids[:1])
			require.Equal(t, chat.Done, again.Outcome)
			require.Len(t, again.Messages, len(ids)-1)
			r.showsOnce(append(ids[:1:1], again.Messages...), long)
		},
		"nothing goes out late": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			post := chat.Post{Key: "news/1", Parts: []chat.Part{line(chat.Piece{Text: "a"})}}
			id := r.post(place, post)[0]
			over, cancel := context.WithCancel(t.Context())
			cancel()
			post.Parts = []chat.Part{line(chat.Piece{Text: "too late"})}
			require.NotEqual(t, chat.Done, r.Post(over, chat.PostCall{Place: place, Post: post}, nil).Outcome)
			require.NotEqual(t, chat.Done, r.Change(over, chat.ChangeCall{Place: place, Message: id, Post: post}).Outcome)
			require.Len(t, r.read(place), 2)
			require.NotContains(t, r.Shown(id), "too late")
			require.NotEqual(t, chat.Done, r.Tell(over, chat.TellCall{Place: place, Person: alice.ID, Post: post}).Outcome)
			require.Empty(t, r.Notes(alice.ID))
		},
		"a changed post": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			post := chat.Post{Key: "task/1", Run: "run/ns/w/1", Parts: []chat.Part{line(chat.Piece{Text: "Merge it?"})},
				Buttons: []chat.Button{{Action: chat.Answer, Label: "Approve", Answer: &chat.TaskAnswer{Task: "t", Approved: true}}}}
			id := r.post(place, post)[0]
			require.Contains(t, r.Shown(id), "Approve")
			post.Buttons, post.Note = nil, []chat.Piece{{Text: "It ran out of time."}}
			require.Equal(t, chat.Done, r.Change(t.Context(), chat.ChangeCall{Place: place, Message: id, Post: post}).Outcome)
			require.Contains(t, r.Shown(id), "Merge it?")
			require.Contains(t, r.Shown(id), "It ran out of time.")
			require.NotContains(t, r.Shown(id), "Approve")
			got := r.read(place)
			require.Equal(t, []string{id, "task/1", "run/ns/w/1"}, []string{got[1].ID, got[1].Key, got[1].Run})
			r.Delete(place, id)
			require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Gone}, r.Change(t.Context(), chat.ChangeCall{Place: place, Message: id, Post: post}))
		},
		"what a button does shows": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			id := r.post(place, chat.Post{Key: "first", Parts: []chat.Part{line(chat.Piece{Text: "A run"})}, Buttons: []chat.Button{
				{Action: chat.Stop, Label: "Stop", Value: "run/ns/w/1", Confirm: &chat.Confirm{Title: "Stop this run?", Text: "You can't undo this.", Yes: "Stop it", No: "Let it run"}},
				{Action: chat.Open, Label: "View it", Value: "https://example.com/o/r/pull/4"},
			}})[0]
			for _, want := range []string{"Stop", "You can't undo this.", "View it", "https://example.com/o/r/pull/4"} {
				require.Contains(t, r.Shown(id), want)
			}
		},
		"only a line mentions people": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			post := chat.Post{Key: "news/1", Parts: []chat.Part{line(chat.Piece{Person: alice.ID}, chat.Piece{Text: " asked."})}}
			for _, ping := range r.Pings(bob.ID) {
				post.Parts = append(post.Parts, line(chat.Piece{Text: ping}), chat.Part{Markdown: "hey " + ping}, chat.Part{Typed: ping}, chat.Part{Markdown: "- hey " + ping, Quote: true})
			}
			var mentioned []string
			for _, id := range r.post(place, post) {
				mentioned = append(mentioned, r.Mentioned(id)...)
			}
			require.Equal(t, []string{alice.ID}, mentioned)
		},
		"a private note leaves no trace": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			note := chat.Post{Parts: []chat.Part{line(chat.Piece{Text: "psst"})}}
			require.Equal(t, chat.Done, r.Tell(t.Context(), chat.TellCall{Place: place, Person: alice.ID, Post: note}).Outcome)
			require.Len(t, r.read(place), 1)
			require.Len(t, r.Notes(alice.ID), 1)
			require.Contains(t, r.Notes(alice.ID)[0], "psst")
			require.Empty(t, r.Notes(bob.ID))
		},
		"what the bot does shows": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			for _, text := range []string{"is working: <!channel> " + strings.Repeat("x", 100), ""} {
				require.Equal(t, chat.Done, r.Status(t.Context(), chat.StatusCall{Place: place, Text: text}).Outcome)
			}
			require.Len(t, r.read(place), 1, "a status is no message")
		},
		"a message has a mark until the bot takes it off": func(t *testing.T, r *room) {
			e := r.Say(r.Channel(), alice, "fix issue 78")
			for _, on := range []bool{true, true, false, false} {
				require.Equal(t, chat.Done, r.Mark(t.Context(), chat.MarkCall{Place: e.Place, Message: e.Message.ID, On: on}).Outcome, "a repeat does nothing")
				require.Equal(t, on, r.Marked(e.Message.ID))
			}
		},
		"a try takes a while to show": func(t *testing.T, r *room) {
			require.Positive(t, r.Settle(), "a second try at a post waits for this long and then looks for the first")
		},
		"a click has what the button is for": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			run := r.start(place, "m1")
			answer := &chat.TaskAnswer{Task: "t/1", Approved: true, Choice: "blue"}
			for _, b := range []chat.Button{
				{Action: chat.Answer, Label: "Blue", Answer: answer},
				{Action: chat.Stop, Label: "Stop", Value: run},
				{Action: chat.Start, Label: "Start", Value: "m2"},
				{Action: chat.Cancel, Label: "Cancel", Value: "m2"},
				{Action: chat.Interrupt, Label: "Interrupt now", Value: "3"},
			} {
				id := r.post(place, chat.Post{Key: "key/" + b.Label, Run: run, Parts: []chat.Part{line(chat.Piece{Text: "Well?"})}, Buttons: []chat.Button{b}})[0]
				e := r.Press(id, alice, b.Label)
				require.Equal(t, chat.Clicked, e.Kind)
				require.Equal(t, place, e.Place)
				require.Equal(t, id, e.Message.ID)
				require.False(t, e.Click.At.IsZero(), "it tells two clicks of a person apart")
				require.Equal(t, chat.Click{Person: alice, At: e.Click.At, Action: b.Action, Value: b.Value, Answer: b.Answer}, *e.Click)
			}
		},
		"a mention of the bot": func(t *testing.T, r *room) {
			first := r.Say(r.Channel(), alice, r.Mention()+" fix issue 78")
			other := r.Say(first.Place, alice, r.Pings(bob.ID)[0]+" look")
			require.Equal(t, []chat.Message{first.Message, other.Message}, r.read(first.Place))
			require.Equal(t, "fix issue 78", first.Message.Text, "a phrase has no mention")
			require.Equal(t, []bool{true, false}, []bool{first.Message.Mention, first.Message.Others})
			require.Equal(t, []bool{false, true}, []bool{other.Message.Mention, other.Message.Others})
		},
		"a read of what is new": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			old := r.Say(place, bob, "one")
			r.later(old)
			next := r.Say(place, bob, "two")
			got := r.ReadThread(t.Context(), chat.ReadCall{Place: place, Since: next.Message.At})
			require.Equal(t, chat.Done, got.Outcome)
			// The first message can come with every page.
			got.Messages = slices.DeleteFunc(got.Messages, func(m chat.Message) bool { return m.ID == place.Thread })
			require.Equal(t, []chat.Message{next.Message}, got.Messages)
		},
		"a second try does nothing twice": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			run := r.start(place, "m1")
			require.Equal(t, run, r.start(place, "m1"))
			require.NotEqual(t, run, r.start(place, "m2"))
			require.Len(t, r.Started(), 2)
			for range 2 {
				require.Equal(t, chat.Done, r.MessageRun(t.Context(), chat.RunMessageCall{Place: place, Person: alice.ID, Message: "m3", Text: "use a channel", Run: run}).Outcome)
			}
			require.Equal(t, []string{"use a channel"}, r.Sent(run))
			r.AgentAnswers()
			for turn, message := range []string{"", "m4", "m5"} {
				for range 2 * min(turn, 1) {
					out := r.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: alice.ID, Message: message, Text: "why?"})
					require.Equal(t, chat.Done, out.Outcome)
					require.Equal(t, turn, out.Turn)
				}
			}
			turns := r.ReadTurns(t.Context(), chat.TurnsCall{Place: place, Person: alice.ID}).Conversation.Turns
			require.Len(t, turns, 2)
			require.Equal(t, "why?", turns[0].Text)
		},
		"a read": func(t *testing.T, r *room) {
			first := r.Say(r.Channel(), alice, "hello")
			second := r.Edit(r.Say(first.Place, bob, "go on"), "go on, please")
			require.False(t, second.Message.Edited.IsZero())
			require.Equal(t, []chat.Message{first.Message, second.Message}, r.read(first.Place))
			require.Equal(t, second.Message.At, r.Edit(second, "stop").Message.At, "an edit keeps a message's time")
			r.Delete(first.Place, first.Message.ID)
			require.Equal(t, []string{second.Message.ID}, idsOf(r.read(first.Place)))
			r.Delete(first.Place, second.Message.ID)
			require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Gone}, r.ReadThread(t.Context(), chat.ReadCall{Place: first.Place}).Result)
		},
		"a long thread comes in pages": func(t *testing.T, r *room) {
			place := r.Say(r.Channel(), alice, "hello").Place
			want := []string{place.Thread}
			for range 50 {
				want = append(want, r.Say(place, bob, strings.Repeat("a", 30_000)).Message.ID)
			}
			require.Equal(t, want, idsOf(r.read(place)))
		},
	} {
		t.Run(name, func(t *testing.T) { check(t, &room{newRoom(t), t}) })
	}
}

type room struct {
	Room
	t *testing.T
}

// start starts a run for message, which it returns.
func (r *room) start(place chat.Place, message string) string {
	r.t.Helper()
	r.Offer(chat.Request{Namespace: "team-a", Workflow: "fix", Version: "v1", Text: "fix issue <issue:number>"})
	out := r.StartRun(r.t.Context(), chat.StartCall{Place: place, Person: "UALICE", Message: message, Namespace: "team-a", Workflow: "fix", Version: "v1", Input: map[string]any{"issue": 78}})
	require.Equal(r.t, chat.Done, out.Outcome)
	require.NotEmpty(r.t, out.Run.ID)
	return out.Run.ID
}

// later waits until the chat service gives the next message another time than e's.
func (r *room) later(e chat.Event) {
	r.t.Helper()
	require.Eventually(r.t, func() bool { return time.Since(e.Message.At) > time.Millisecond }, time.Minute, time.Millisecond)
}

func (r *room) post(place chat.Place, p chat.Post) []string {
	r.t.Helper()
	out := r.Post(r.t.Context(), chat.PostCall{SendBy: time.Now().Add(time.Minute), Place: place, Post: p}, nil)
	require.Equal(r.t, chat.Done, out.Outcome)
	require.NotEmpty(r.t, out.Messages, "nothing can change a post whose message nobody knows")
	return out.Messages
}

func (r *room) read(place chat.Place) (out []chat.Message) {
	r.t.Helper()
	for call := (chat.ReadCall{Place: place}); ; {
		page := r.ReadThread(r.t.Context(), call)
		require.Equal(r.t, chat.Done, page.Outcome)
		b, err := json.Marshal(page)
		require.NoError(r.t, err)
		require.LessOrEqual(r.t, len(b), chat.MaxPage)
		if out = append(out, page.Messages...); page.Next == "" {
			return out
		}
		call.Cursor = page.Next
	}
}

// showsOnce checks that the messages ids have each part of p once and in order.
func (r *room) showsOnce(ids []string, p chat.Post) {
	r.t.Helper()
	var all strings.Builder
	for _, id := range ids {
		all.WriteString(r.Shown(id) + "\n")
	}
	at := -1
	for _, part := range p.Parts {
		begin, end := part.Markdown[:strings.Index(part.Markdown, " ")], part.Markdown[strings.LastIndex(part.Markdown, " ")+1:]
		for _, word := range []string{begin, end} {
			require.Equal(r.t, 1, strings.Count(all.String(), word), word)
			i := strings.Index(all.String(), word)
			require.Greater(r.t, i, at, word)
			at = i
		}
	}
}

func idsOf(messages []chat.Message) []string {
	var ids []string
	for _, m := range messages {
		ids = append(ids, m.ID)
	}
	return ids
}
