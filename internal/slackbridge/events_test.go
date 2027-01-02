package slackbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// TestWhatAPersonWrites has Slack's own IDs and times, as a read of the thread gives them.
func TestWhatAPersonWrites(t *testing.T) {
	r := newRoom(t)
	first := r.Say(r.Channel(), chat.Person{ID: "UALICE"}, "hi")
	raw := map[string]any{"channel": "C1", "user": "UALICE", "ts": "1700000000.000200", "thread_ts": first.Message.ID,
		"text": "<@UKWORKFLOW> see <https://example.com/a?b=1&amp;c=2|this> with <@UALICE> &amp; <@UEVE>", "files": []map[string]any{{"id": "F1", "name": "plan.md"}},
		"subtype": "file_share", "attachments": []map[string]any{{"is_share": true, "text": "older"}}}
	require.Equal(t, chat.Event{Kind: chat.Written, Place: chat.Place{Service: "slack", Workspace: "T1", Channel: "C1", Thread: first.Message.ID},
		Message: chat.Message{ID: "1700000000.000200", At: time.Unix(1700000000, 200_000).UTC(), Person: &chat.Person{ID: "UALICE", User: "alice"},
			Text: "see https://example.com/a?b=1&c=2 with <@UALICE> & <@UEVE>", Mention: true, Others: true, Files: []string{"plan.md"}, Forwarded: true}},
		only(t, r.event(raw)))
	broadcast := only(t, r.event(map[string]any{"channel": "C1", "user": "UALICE", "ts": "1700000000.000250", "thread_ts": first.Message.ID, "subtype": "thread_broadcast", "text": "also here"}))
	require.Equal(t, chat.Written, broadcast.Kind, "a reply that Slack also sends to the channel is a reply")
	require.Equal(t, first.Message.ID, broadcast.Place.Thread)
	require.True(t, only(t, r.event(map[string]any{"channel": "D1", "user": "UALICE", "ts": "1700000000.000300", "text": "hi"})).Direct)
	require.Equal(t, "T2/UALICE", only(t, r.event(map[string]any{"channel": "C1", "user": "UALICE", "user_team": "T2", "ts": "1700000000.000300", "text": "hi"})).Message.Person.ID)
	for _, everyone := range []string{"<!here>", "<!subteam^S1>"} {
		require.True(t, only(t, r.event(map[string]any{"channel": "C1", "user": "UALICE", "ts": "1700000000.000300", "text": everyone})).Message.Others)
	}
}

func TestWhatIsNoEvent(t *testing.T) {
	r := newRoom(t)
	written := map[string]any{"user": "UALICE", "ts": "1700000000.000100", "text": "hi"}
	for name, msg := range map[string]map[string]any{
		"a bot's message":   {"bot_id": "B1", "ts": "1700000000.000100", "text": "hi"},
		"the bridge's own":  {"bot_id": fakeslack.Bot, "user": fakeslack.BotUser, "ts": "1700000000.000100", "text": "hi"},
		"somebody joined":   {"subtype": "channel_join", "user": "UALICE", "ts": "1700000000.000100", "text": "joined"},
		"a link's preview":  {"subtype": "message_changed", "message": written, "previous_message": written},
		"a reply counted":   {"subtype": "message_changed", "message": map[string]any{"user": "UALICE", "ts": "1700000000.000100", "text": "hi", "edited": map[string]any{"ts": "1700000000.000000"}}, "previous_message": written},
		"the bridge's edit": {"subtype": "message_changed", "message": map[string]any{"bot_id": fakeslack.Bot, "ts": "1700000000.000100", "text": "b", "edited": map[string]any{"ts": "1700000000.000000"}}},
		"a bot's deletion":  {"subtype": "message_deleted", "deleted_ts": "1700000000.000100", "previous_message": map[string]any{"bot_id": "B1", "ts": "1700000000.000100"}},
	} {
		msg["channel"] = "C1"
		require.Empty(t, r.event(msg), name)
	}
}

// TestADeletedFirstMessage has replies, so Slack shows a tombstone in its place.
func TestADeletedFirstMessage(t *testing.T) {
	r := newRoom(t)
	id := "1700000000.000100"
	got := only(t, r.event(map[string]any{"subtype": "message_changed", "channel": "C1", "message": map[string]any{"subtype": "tombstone", "user": "USLACKBOT", "ts": id, "thread_ts": id, "text": "This message was deleted."},
		"previous_message": map[string]any{"user": "UALICE", "ts": id, "thread_ts": id, "text": "hi"}}))
	require.Equal(t, chat.Event{Kind: chat.Deleted, Place: chat.Place{Service: "slack", Workspace: "T1", Channel: "C1", Thread: id}, Message: chat.Message{ID: id, At: when(id)}}, got)
}

// pressed is who pressing the button of p that says label, as Slack sends it.
func pressed(t *testing.T, p fakeslack.Post, who, label string) slack.InteractionCallback {
	t.Helper()
	for _, block := range p.Blocks.BlockSet {
		actions, ok := block.(*slack.ActionBlock)
		if !ok {
			continue
		}
		for _, element := range actions.Elements.ElementSet {
			b := element.(*slack.ButtonBlockElement)
			if b.Text.Text != label {
				continue
			}
			raw, err := json.Marshal(map[string]any{"type": "block_actions", "team": map[string]any{"id": "T1"}, "user": map[string]any{"id": who, "team_id": "T1"},
				"container": map[string]any{"type": "message", "message_ts": p.TS, "channel_id": p.Channel, "thread_ts": p.Thread}, "message": fakeslack.Message(p, true),
				"actions": []map[string]any{{"type": "button", "block_id": "b", "action_id": b.ActionID, "value": b.Value, "action_ts": "1700000009.000007"}}})
			require.NoError(t, err)
			var cb slack.InteractionCallback
			require.NoError(t, json.Unmarshal(raw, &cb))
			return cb
		}
	}
	t.Fatalf("no button %q", label)
	return slack.InteractionCallback{}
}

// TestAClickSaysWhatTheButtonHeld posts a button for each action and presses it.
func TestAClickSaysWhatTheButtonHeld(t *testing.T) {
	question := approve("Which one?")
	question.Buttons = []chat.Button{{Action: chat.Answer, Label: "Blue", Answer: &chat.TaskAnswer{Task: "1", Approved: true, Choice: "blue; or so"}}}
	stop := chat.Post{Key: "open", Run: stubRun, Parts: []chat.Part{lineOf("A run")}, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}, {Action: chat.Open, Label: "View", Value: "https://example.com"}}}
	begin := chat.Post{Key: "reply/1", Parts: []chat.Part{lineOf("Sounds clear.")}, Buttons: []chat.Button{{Action: chat.Begin, Label: "Build this", Value: "build this"}}}
	for _, tt := range []struct {
		post  chat.Post
		label string
	}{{approve("Merge it?"), "Approve"}, {approve("Merge it?"), "Reject"}, {question, "Blue"}, {card(), "Start"}, {card(), "Cancel"}, {begin, "Build this"}, {stop, "Stop"}, {stop, "View"}} {
		t.Run(tt.label, func(t *testing.T) {
			e, c, place := chatting(t)
			e.runs.open(running("review"))
			require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: tt.post}, nil).Outcome)
			p := e.posted()[0]
			got := told{records: e.runs.records}
			require.NoError(t, c.TakeClick(t.Context(), pressed(t, p, "UALICE", tt.label), &got))
			var button chat.Button
			for _, b := range tt.post.Buttons {
				if b.Label == tt.label {
					button = b
				}
			}
			if button.Action == chat.Open {
				require.Empty(t, got.events, "Slack opens the page")
				return
			}
			click := only(t, got.events)
			require.Equal(t, chat.Clicked, click.Kind)
			require.Equal(t, place, click.Place)
			require.Equal(t, []string{p.TS, tt.post.Key, tt.post.Run}, []string{click.Message.ID, click.Message.Key, click.Message.Run})
			require.Equal(t, &chat.Click{Person: chat.Person{ID: "UALICE", User: "alice"}, At: time.Unix(1700000009, 7000).UTC(), Action: button.Action, Value: button.Value, Answer: button.Answer}, click.Click)
			if button.Action == chat.Stop {
				require.Equal(t, []string{stubRun + " as alice"}, e.runs.canceled)
			}
		})
	}
}

// TestARefusedClickIsNoEvent has the inbox, or the bridge's list of people, refuse an answer and a stop.
func TestARefusedClickIsNoEvent(t *testing.T) {
	e, c, place := chatting(t)
	e.runs.open(running("review"))
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: approve("Merge it?")}, nil).Outcome)
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: chat.Post{Key: "open", Parts: []chat.Part{lineOf("A run")}, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}}}}, nil).Outcome)
	n := 0
	for _, tt := range []struct {
		who, label string
		status     int
		says       string
	}{
		{"UALICE", "Approve", 403, "I couldn't take your answer: overridden."},
		{"UALICE", "Approve", 503, answerUnconfirmed},
		{"UALICE", "Stop", 403, "I can't stop for you. Only people who may send messages here can stop me."},
		{"UALICE", "Stop", 503, "I don't know whether that stopped me. Try again."},
		{"UEVE", "Approve", 0, runUnmapped},
		{"UEVE", "Stop", 0, runUnmapped},
	} {
		e.status = func(r *http.Request) int {
			if r.Method == http.MethodPost {
				return tt.status
			}
			return 0
		}
		p := e.posted()[0]
		if tt.label == "Stop" {
			p = e.posted()[1]
		}
		var got told
		require.NoError(t, c.TakeClick(t.Context(), pressed(t, p, tt.who, tt.label), &got))
		require.Empty(t, got.events)
		n++
		told := e.slack.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" })
		require.Len(t, told, n)
		require.Equal(t, []string{tt.who, tt.says}, []string{told[n-1].User, told[n-1].Text})
	}
	require.Empty(t, e.runs.canceled)

	// Somebody else stopped it.
	e.runs.stoppedBy = "bob"
	var got told
	require.NoError(t, c.TakeClick(t.Context(), pressed(t, e.posted()[1], "UALICE", "Stop"), &got))
	require.Empty(t, got.events)
	require.Equal(t, "I'm stopping. "+keepsOn, toldTo(e.slack, "UALICE")[4].Text)
}

// TestAClickThatComesAgain has the server miss a click that the inbox took.
func TestAClickThatComesAgain(t *testing.T) {
	e, c, place := chatting(t)
	e.runs.open(running("review"))
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: chat.Post{Key: "open", Parts: []chat.Part{lineOf("A run")}, Buttons: []chat.Button{{Action: chat.Stop, Label: "Stop", Value: stubRun}}}}, nil).Outcome)
	click := pressed(t, e.posted()[0], "UALICE", "Stop")
	require.Error(t, c.TakeClick(t.Context(), click, &told{err: errors.New("down")}))
	e.runs.stoppedBy = "alice"
	stopping := running("review")
	stopping.Stopping = true
	e.runs.open(stopping)
	var got told
	require.NoError(t, c.TakeClick(t.Context(), click, &got))
	require.Equal(t, "UALICE", only(t, got.events).Click.Person.ID)
	require.Empty(t, toldTo(e.slack, "UALICE"))
}

func TestAnAnswerButtonWithoutItsTask(t *testing.T) {
	e, c, place := chatting(t)
	question := approve("Merge it?")
	question.Buttons[0].Answer = &chat.TaskAnswer{Approved: true}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: question}, nil).Outcome)
	var got told
	require.NoError(t, c.TakeClick(t.Context(), pressed(t, e.posted()[0], "UALICE", question.Buttons[0].Label), &got))
	require.Empty(t, got.events)
	require.Empty(t, toldTo(e.slack, "UALICE"), "nothing went to the inbox")
}

// TestAGuestsClickAndEdit has a person of another workspace, whose ID is Alice's here.
func TestAGuestsClickAndEdit(t *testing.T) {
	e, c, place := chatting(t)
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: card()}, nil).Outcome)
	click := pressed(t, e.posted()[0], "UALICE", "Start")
	click.User.TeamID = "T2"
	var got told
	require.NoError(t, c.TakeClick(t.Context(), click, &got))
	require.Equal(t, chat.Person{ID: "T2/UALICE"}, only(t, got.events).Click.Person)

	was := map[string]any{"user": "UALICE", "team": "T2", "ts": "1700000000.000100", "text": "hi"}
	edited := newRoom(t).event(map[string]any{"subtype": "message_changed", "channel": "C1", "previous_message": was,
		"message": map[string]any{"user": "UALICE", "team": "T2", "ts": "1700000000.000100", "text": "bye", "edited": map[string]any{"ts": "1700000001.000000"}}})
	require.Equal(t, &chat.Person{ID: "T2/UALICE"}, only(t, edited).Message.Person)
}

// TestAClickOnAnotherMessage has a callback whose message isn't the one that its container names.
func TestAClickOnAnotherMessage(t *testing.T) {
	e, c, place := chatting(t)
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: card()}, nil).Outcome)
	click := pressed(t, e.posted()[0], "UALICE", "Start")
	click.Container.MessageTs = "1700000000.000200"
	var got told
	require.NoError(t, c.TakeClick(t.Context(), click, &got))
	require.Equal(t, chat.Message{ID: "1700000000.000200", At: when("1700000000.000200")}, only(t, got.events).Message)
}

// TestAnEventThatNobodyTook is an error, so that whoever has the event can deliver it again. Slack never sends a click
// again, so the person hears that it can be lost, unless the inbox has it.
func TestAnEventThatNobodyTook(t *testing.T) {
	e, c, place := chatting(t)
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: card()}, nil).Outcome)
	down := &told{err: errors.New("hunter")}
	require.Error(t, c.TakeClick(t.Context(), pressed(t, e.posted()[0], "UALICE", "Start"), down))
	require.Error(t, c.TakeEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "ts": "1700000000.000300", "text": "hi"}), down))
	require.NotContains(t, fmt.Sprint(e.facts()), "hunter")
	require.Len(t, toldTo(e.slack, "UALICE"), 1)
	require.Equal(t, clickLost, toldTo(e.slack, "UALICE")[0].Text)

	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: approve("Merge it?")}, nil).Outcome)
	require.Error(t, c.TakeClick(t.Context(), pressed(t, e.posted()[1], "UALICE", "Approve"), down))
	require.Len(t, toldTo(e.slack, "UALICE"), 1)
}
