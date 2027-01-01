package slackbridge

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// talkAsked is a bridge whose Alice may start the Workflow w with a phrase that reads the thread into input.talk,
// and the place of a thread in C1 in which Alice and Bob have said a few things.
func talkAsked(t *testing.T) (*traced, *Chat, chat.Place, chat.StartCall) {
	e, c, place := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "build this", ThreadInput: "talk"}}}
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "the button is too small", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UEVE", Text: "I agree, a <b>big</b> one", Bot: fakeslack.Human})
	ask := e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this", Bot: fakeslack.Human})
	return e, c, place, chat.StartCall{Place: place, Person: "UALICE", Message: ask, Namespace: "team-a", Workflow: "w", Version: "v1", ThreadInput: "talk", Input: map[string]any{"repo": "web"}}
}

// talkOfRun is what the run that the inbox started has as input.talk.
func talkOfRun(t *testing.T, e *traced, run string) (messages [][]string, talk map[string]any) {
	t.Helper()
	e.runs.mu.Lock()
	defer e.runs.mu.Unlock()
	talk, ok := e.runs.starts[run].Input["talk"].(map[string]any)
	require.True(t, ok, "the run has no talk: %v", e.runs.starts[run].Input)
	for _, m := range talk["messages"].([]any) {
		m := m.(map[string]any)
		messages = append(messages, []string{m["kind"].(string), m["author"].(string), m["text"].(string)})
	}
	return messages, talk
}

// TestARunThatReadsItsThread starts a run as the person who wrote the phrase, with what the thread said as input, marked
// as the agent of the channel gets it, and counts the run once when the call comes again or comes from another process.
func TestARunThatReadsItsThread(t *testing.T) {
	e, c, place, call := talkAsked(t)
	first := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, first.Outcome, first.Reason)
	messages, talk := talkOfRun(t, e, first.Run.ID)
	require.Equal(t, [][]string{
		{"person", "alice", "<@UKWORKFLOW> hello"},
		{"person", "bob", "the button is too small"},
		{"unmapped", "UEVE", "I agree, a <b>big</b> one"},
		{"person", "alice", "build this"},
	}, messages)
	require.Zero(t, talk["omitted"])
	require.Equal(t, "alice", e.runs.starts[first.Run.ID].as, "the starter is the person who wrote the phrase")
	require.Equal(t, "web", e.runs.starts[first.Run.ID].Input["repo"])

	before := e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "and make it blue", Bot: fakeslack.Human})
	require.NotEmpty(t, before)
	for _, again := range []*Chat{c, e.Chat()} {
		second := again.StartRun(t.Context(), call)
		require.Equal(t, first, second, "a message that Slack delivers twice, or a bridge that restarts, gets one run")
	}
	again, _ := talkOfRun(t, e, first.Run.ID)
	require.Equal(t, messages, again, "the run keeps what the first read found")
	require.Len(t, e.runs.starts, 1)

	at, ok := placeOf(e.runs.starts[first.Run.ID].Thread)
	require.True(t, ok)
	require.Equal(t, request{Namespace: "team-a", Workflow: "w", Version: "v1", Input: call.Input}.about(), at.about, "the place names what was asked, and not what was said")

	for _, secret := range []string{"button is too small", "big"} {
		require.NotContains(t, e.logs.String(), secret)
		for _, facts := range e.facts() {
			require.NotContains(t, strings.Join(facts, " "), secret)
		}
	}
}

// TestARunWithoutAThreadReadsOneMessage gives the run the phrase's message and none of the channel's other messages,
// as a message in a direct message or a channel without a thread has none.
func TestARunWithoutAThreadReadsOneMessage(t *testing.T) {
	e, c, place := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "build this", ThreadInput: "talk"}}}
	whole := wholeIn(place)
	e.slack.Add(fakeslack.Post{Channel: "C9", User: "UBOB", Text: "something said before", Bot: fakeslack.Human})
	ask := e.slack.Add(fakeslack.Post{Channel: "C9", User: "UALICE", Text: "build this", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C9", User: "UBOB", Text: "something said after", Bot: fakeslack.Human})
	out := c.StartRun(t.Context(), chat.StartCall{Place: whole, Person: "UALICE", Message: ask, Namespace: "team-a", Workflow: "w", Version: "v1", ThreadInput: "talk"})
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	messages, _ := talkOfRun(t, e, out.Run.ID)
	require.Equal(t, [][]string{{"person", "alice", "build this"}}, messages)
}

// TestARunThatReadsALinkedMessage gives the run a message of the same channel that a person linked in the thread, and
// no message of another channel.
func TestARunThatReadsALinkedMessage(t *testing.T) {
	e, c, place, call := talkAsked(t)
	other := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "the design is in this thread", Bot: fakeslack.Human})
	link := func(channel, ts string) string {
		return fmt.Sprintf("<https://team.slack.com/archives/%s/p%s>", channel, strings.ReplaceAll(ts, ".", ""))
	}
	elsewhere := e.slack.Add(fakeslack.Post{Channel: "C2", User: "UBOB", Text: "said in another channel", Bot: fakeslack.Human})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this, see " + link("C1", other) + " and " + link("C2", elsewhere), Bot: fakeslack.Human})
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	messages, _ := talkOfRun(t, e, out.Run.ID)
	require.Contains(t, messages, []string{"person", "bob", "the design is in this thread"})
	for _, m := range messages {
		require.NotContains(t, m[2], "said in another channel", "a message of another channel isn't read")
	}
	e.runs.mu.Lock()
	defer e.runs.mu.Unlock()
	var linked []string
	for _, m := range e.runs.starts[out.Run.ID].Input["talk"].(map[string]any)["messages"].([]any) {
		if l, _ := m.(map[string]any)["linked"].(string); l != "" {
			linked = append(linked, l)
		}
	}
	require.Equal(t, []string{engine.LinkedMessage}, linked)
}

// TestARunThatCannotReadItsThread starts no run, and says so to the person in a way that says what to do, and a failed read
// shows in the trace without any of the words.
func TestARunThatCannotReadItsThread(t *testing.T) {
	e, c, _, call := talkAsked(t)
	ctx, span := otel.Tracer("test").Start(t.Context(), "start")
	e.slack.Limited = func(p fakeslack.Post) bool { return p.Method == "conversations.replies" }
	out := c.StartRun(ctx, call)
	span.End()
	require.Equal(t, chat.Later, out.Outcome)
	require.Equal(t, chat.Limited, out.Reason)
	require.Equal(t, "I couldn't read this thread, and this run needs what it says. Ask again in a minute", out.Why)
	require.Empty(t, e.runs.starts)
	require.True(t, slices.ContainsFunc(e.facts(), func(f []string) bool { return slices.Contains(f, "slack.context.error=ratelimited") }), e.facts())

	e.slack.Limited = nil
	c.readMu.Lock()
	c.readWait = time.Now()
	c.readMu.Unlock()
	e.slack.Scopes = slices.DeleteFunc(slices.Clone(e.slack.Scopes), func(s string) bool { return strings.HasSuffix(s, ":history") })
	out = c.StartRun(t.Context(), call)
	require.Equal(t, chat.Refused, out.Outcome)
	require.Contains(t, out.Why, "Ask an operator")
	require.Empty(t, e.runs.starts)
}

// TestARunWhoseMessageSlackDoesNotShowYet waits for the message instead of starting a run that lacks it.
func TestARunWhoseMessageSlackDoesNotShowYet(t *testing.T) {
	e, c, _, call := talkAsked(t)
	call.Message = fmt.Sprintf("%d.000009", time.Now().Unix()+5)
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Later, out.Outcome)
	require.Empty(t, e.runs.starts)
}

// TestALongThreadFitsTheRunsInput leaves out the oldest messages of a thread that is too long for the input of a run, says
// how many, and keeps the input under what the inbox takes even when each character counts six bytes.
func TestALongThreadFitsTheRunsInput(t *testing.T) {
	e, c, place, call := talkAsked(t)
	for range 60 {
		e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: strings.Repeat("&lt;", 900), Bot: fakeslack.Human})
	}
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this", Bot: fakeslack.Human})
	call.Input = map[string]any{"repo": strings.Repeat("&", 4_000)}
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	messages, talk := talkOfRun(t, e, out.Run.ID)
	encoded, err := json.Marshal(e.runs.starts[out.Run.ID].Input)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), inbox.MaxStartInput)
	require.Positive(t, talk["omitted"], "the value says that messages are left out")
	require.Equal(t, []string{"person", "alice", "build this"}, messages[len(messages)-1], "the newest message stays")
}
