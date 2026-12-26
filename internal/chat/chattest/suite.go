package chattest

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// Room is a chat.Bridge with the people and the screen of its chat service, such as a fake of that service.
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
	Pings(person string) []string
}

// Suite checks what a thread's workflow needs of every bridge. newRoom returns a room without messages.
func Suite(t *testing.T, newRoom func(t *testing.T) Room) {
	alice, bob := chat.Person{ID: "UALICE", User: "alice"}, chat.Person{ID: "UBOB"}
	line := func(pieces ...chat.Piece) chat.Part { return chat.Part{Line: pieces} }
	for name, check := range map[string]func(t *testing.T, r *room){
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
			for _, letter := range "abcdefghijkl" {
				long.Parts = append(long.Parts, chat.Part{Markdown: "begin-" + string(letter) + " " + strings.Repeat("word ", 400) + "end-" + string(letter)})
			}
			ids := r.post(place, long)
			r.showsOnce(ids, long)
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
				post.Parts = append(post.Parts, line(chat.Piece{Text: ping}), chat.Part{Markdown: "hey " + ping}, chat.Part{Typed: ping, Quote: true})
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
		require.LessOrEqual(r.t, len(b), 1<<20, "a page takes at most MaxPage")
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
