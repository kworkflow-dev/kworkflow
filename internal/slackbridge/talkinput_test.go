package slackbridge

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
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
	ctx, span := otel.Tracer("test").Start(t.Context(), "start")
	first := c.StartRun(ctx, call)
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
		second := again.StartRun(ctx, call)
		require.Equal(t, first, second, "a message that Slack delivers twice, or a bridge that restarts, gets one run")
	}
	again, _ := talkOfRun(t, e, first.Run.ID)
	require.Equal(t, messages, again, "the run keeps what the first read found")
	require.Len(t, e.runs.starts, 1)

	at, ok := placeOf(e.runs.starts[first.Run.ID].Thread)
	require.True(t, ok)
	require.Equal(t, request{Namespace: "team-a", Workflow: "w", Version: "v1", Input: call.Input}.about(), at.about, "the place names what was asked, and not what was said")

	span.End()
	require.NotEmpty(t, e.facts(), "the run's start is traced")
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

// TestARunThatCannotReadItsThread starts no run and says so at once, in words that say what to do, and a failed read
// shows in the trace without any of the words.
func TestARunThatCannotReadItsThread(t *testing.T) {
	e, c, _, call := talkAsked(t)
	ctx, span := otel.Tracer("test").Start(t.Context(), "start")
	e.slack.Limited = func(p fakeslack.Post) bool { return p.Method == "conversations.replies" }
	out := c.StartRun(ctx, call)
	span.End()
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Unreadable}, out.Result)
	require.Equal(t, "I couldn't read this thread, so I started nothing. Ask again in a minute", out.Why)
	require.Empty(t, e.runs.starts)
	require.True(t, slices.ContainsFunc(e.facts(), func(f []string) bool { return slices.Contains(f, "slack.context.error=ratelimited") }), e.facts())

	e.slack.Limited = nil
	c.readMu.Lock()
	c.readWait = time.Now()
	c.readMu.Unlock()
	e.slack.Scopes = slices.DeleteFunc(slices.Clone(e.slack.Scopes), func(s string) bool { return strings.HasSuffix(s, ":history") })
	out = c.StartRun(t.Context(), call)
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Unreadable}, out.Result)
	require.Equal(t, "I can't read this thread, so I started nothing. Ask an operator to check my access to this channel", out.Why)
	require.Empty(t, e.runs.starts)
}

// TestAnEarlierTryThatCannotReadTheThreadWaits answers Later, and not that nothing started, because an earlier try may
// have started the run and lost its answer.
func TestAnEarlierTryThatCannotReadTheThreadWaits(t *testing.T) {
	e, c, _, call := talkAsked(t)
	call.Again = true
	e.slack.Limited = func(p fakeslack.Post) bool { return p.Method == "conversations.replies" }
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Later, out.Outcome)
	require.Empty(t, out.Why)

	e.slack.Limited = nil
	c.readMu.Lock()
	c.readWait = time.Now()
	c.readMu.Unlock()
	e.slack.Scopes = slices.DeleteFunc(slices.Clone(e.slack.Scopes), func(s string) bool { return strings.HasSuffix(s, ":history") })
	out = c.StartRun(t.Context(), call)
	require.Equal(t, chat.Later, out.Outcome, "a refusal on a later try isn't final")
	require.Empty(t, e.runs.starts)
}

// TestARunWhoseMessageSlackDoesNotShowYet starts nothing, and says to ask again.
func TestARunWhoseMessageSlackDoesNotShowYet(t *testing.T) {
	e, c, _, call := talkAsked(t)
	call.Message = fmt.Sprintf("%d.000009", time.Now().Unix()+5)
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Unreadable, out.Reason)
	require.Empty(t, e.runs.starts)
}

// TestARunFollowsTheLinksOfTheWholeThread reads a message that an earlier message of the thread links to, newest links
// first and at most as many as an agent follows, and says what it left out. Those of another channel and those over
// the limit show as missing.
func TestARunFollowsTheLinksOfTheWholeThread(t *testing.T) {
	e, c, place := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "build this", ThreadInput: "talk"}}}
	link := func(channel, ts string) string {
		return fmt.Sprintf("<https://team.slack.com/archives/%s/p%s>", channel, strings.ReplaceAll(ts, ".", ""))
	}
	for i := range 4 {
		ts := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: fmt.Sprintf("design %d", i), Bot: fakeslack.Human})
		e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "see " + link("C1", ts), Bot: fakeslack.Human})
	}
	elsewhere := e.slack.Add(fakeslack.Post{Channel: "C2", User: "UBOB", Text: "said elsewhere", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "and " + link("C2", elsewhere), Bot: fakeslack.Human})
	ask := e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this", Bot: fakeslack.Human})
	out := c.StartRun(t.Context(), chat.StartCall{Place: place, Person: "UALICE", Message: ask, Namespace: "team-a", Workflow: "w", Version: "v1", ThreadInput: "talk"})
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	messages, talk := talkOfRun(t, e, out.Run.ID)
	var texts []string
	for _, m := range messages {
		texts = append(texts, m[2])
	}
	require.NotContains(t, texts, "said elsewhere")
	require.Contains(t, texts, "design 3", "the newest link is followed")
	require.Equal(t, []any{engine.MissingLink}, talk["missing"], "the link of another channel and those over the limit show as missing")
	followed := 0
	for _, text := range texts {
		if strings.HasPrefix(text, "design ") {
			followed++
		}
	}
	require.Equal(t, maxLinks, followed, "the link of the other channel doesn't use up the limit")
}

// TestALinkThatCannotBeReadForNow starts nothing, and a link that Slack refuses is missing.
func TestALinkThatCannotBeReadForNow(t *testing.T) {
	e, c, place, call := talkAsked(t)
	other := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "the design", Bot: fakeslack.Human})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this " + fmt.Sprintf("<https://team.slack.com/archives/C1/p%s>", strings.ReplaceAll(other, ".", "")), Bot: fakeslack.Human})
	e.slack.Fail = func(p fakeslack.Post) bool { return p.Method == "conversations.replies" && p.TS == other }
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Unreadable, out.Reason)
	require.Empty(t, e.runs.starts)

	e.slack.Fail = nil
	e.slack.Gone = true
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this <https://team.slack.com/archives/C1/p1700000000999999>", Bot: fakeslack.Human})
	out = c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	_, talk := talkOfRun(t, e, out.Run.ID)
	require.Equal(t, []any{engine.MissingLink}, talk["missing"])
}

// TestTheThreadGoesUpToTheClick leaves out what was said after the moment in the call, in the thread and in a linked
// thread, and keeps the message that asked.
func TestTheThreadGoesUpToTheClick(t *testing.T) {
	e, c, place, call := talkAsked(t)
	at := func(offset int) string {
		return fmt.Sprintf("%d.000001", time.Now().Add(-time.Hour).Unix()+int64(offset))
	}
	for _, m := range []struct {
		offset int
		text   string
	}{{-30, "before the phrase"}, {-10, "while the card was open"}, {10, "after the click"}} {
		e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", TS: at(m.offset), Text: m.text, Bot: fakeslack.Human})
	}
	design := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", TS: at(-40), Text: "the design", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: design, User: "UBOB", TS: at(-15), Text: "design note", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: design, User: "UBOB", TS: at(15), Text: "design note after the click", Bot: fakeslack.Human})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", TS: at(-20), Text: "build this <https://team.slack.com/archives/C1/p" + strings.ReplaceAll(design, ".", "") + ">", Bot: fakeslack.Human})
	call.Until = time.Unix(time.Now().Add(-time.Hour).Unix(), 0)
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	messages, _ := talkOfRun(t, e, out.Run.ID)
	var texts []string
	for _, m := range messages {
		texts = append(texts, m[2])
	}
	require.NotContains(t, texts, "after the click")
	require.NotContains(t, texts, "design note after the click")
	require.Contains(t, texts, "while the card was open")
	require.Contains(t, texts, "the design")
}

// TestARunWithNoRoomForItsMessage starts nothing, and says what to do.
func TestARunWithNoRoomForItsMessage(t *testing.T) {
	e, c, _, call := talkAsked(t)
	call.Input = map[string]any{"repo": strings.Repeat("&", 10_900)}
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.TooLarge}, out.Result)
	require.Equal(t, "there is no room left for this message beside the rest of the run's input, so I started nothing. Write less after the phrase, or ask an operator to shorten the phrase's input", out.Why)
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
	raw, marks := 0, 0
	for _, m := range messages {
		raw += len(m[2])
		marks += strings.Count(m[2], "<")
	}
	require.Positive(t, marks, "Slack's &lt; reaches the run as <")
	require.GreaterOrEqual(t, len(encoded), raw+5*marks, "each < takes 6 bytes of the JSON that the limit measures")
	require.Greater(t, len(encoded), inbox.MaxStartInput/2, "the input is filled, not emptied")
}

// TestTheThreadGoesUpToThePhraseWithoutACard leaves out what was said after the phrase's message, in the thread and in a
// linked thread.
func TestTheThreadGoesUpToThePhraseWithoutACard(t *testing.T) {
	e, c, place, call := talkAsked(t)
	design := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "the design", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: design, User: "UBOB", Text: "design note before", Bot: fakeslack.Human})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this <https://team.slack.com/archives/C1/p" + strings.ReplaceAll(design, ".", "") + ">", Bot: fakeslack.Human})
	time.Sleep(1100 * time.Millisecond)
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: design, User: "UBOB", Text: "design note after", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "said after the phrase", Bot: fakeslack.Human})
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	messages, _ := talkOfRun(t, e, out.Run.ID)
	var texts []string
	for _, m := range messages {
		texts = append(texts, m[2])
	}
	require.NotContains(t, texts, "said after the phrase")
	require.NotContains(t, texts, "design note after")
	require.Contains(t, texts, "the design")
}

// TestWhatOthersSaidWhileTheCardWasOpenDoesNotCrowdOutThePhrase keeps the phrase's own message, and leaves out the
// oldest of the others first.
func TestWhatOthersSaidWhileTheCardWasOpenDoesNotCrowdOutThePhrase(t *testing.T) {
	e, c, place, call := talkAsked(t)
	for range 20 {
		e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UEVE", Text: strings.Repeat("&lt;", 900), Bot: fakeslack.Human})
	}
	call.Until = time.Now().Add(time.Minute)
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Why)
	messages, talk := talkOfRun(t, e, out.Run.ID)
	require.Contains(t, messages, []string{"person", "alice", "build this"})
	require.Positive(t, talk["omitted"])
}

// TestLinksOfStrangersAndOfOtherChannelsDoNotUseUpTheLimit follows a person's link before those of a stranger, and a
// link to another channel is only missing.
func TestLinksOfStrangersAndOfOtherChannelsDoNotUseUpTheLimit(t *testing.T) {
	e, c, place, call := talkAsked(t)
	link := func(channel, ts string) string {
		return fmt.Sprintf("<https://team.slack.com/archives/%s/p%s>", channel, strings.ReplaceAll(ts, ".", ""))
	}
	design := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "THE DESIGN", Bot: fakeslack.Human})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this " + link("C1", design), Bot: fakeslack.Human})
	var noise string
	for i := range 3 {
		ts := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: fmt.Sprint("NOISE ", i), Bot: fakeslack.Human})
		noise += link("C1", ts)
	}
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UEVE", Text: "look " + noise + link("C2", "1700000000.000001") + link("C2", "1700000000.000002"), Bot: fakeslack.Human})
	call.Until = time.Now().Add(time.Minute)
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Why)
	messages, talk := talkOfRun(t, e, out.Run.ID)
	require.Contains(t, fmt.Sprint(messages), "THE DESIGN", "a person's link comes before a stranger's")
	require.Contains(t, talk["missing"], engine.MissingLink)

	e, c, place, call = talkAsked(t)
	first := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "THE DESIGN", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "see " + link("C1", first), Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "and " + link("C2", "1700000000.000001") + link("C2", "1700000000.000002") + link("C2", "1700000000.000003"), Bot: fakeslack.Human})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this", Bot: fakeslack.Human})
	out = c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Why)
	messages, _ = talkOfRun(t, e, out.Run.ID)
	require.Contains(t, fmt.Sprint(messages), "THE DESIGN", "links to other channels don't use up the limit")
}

// TestALinkedThreadWithAPostWithoutMetadataIsMissing starts the run without that thread, because no wait helps.
func TestALinkedThreadWithAPostWithoutMetadataIsMissing(t *testing.T) {
	e, c, place, call := talkAsked(t)
	design := e.slack.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: "THE DESIGN", Bot: fakeslack.Human})
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: design, Text: "posted by a script with the bridge's token"})
	call.Message = e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UALICE", Text: "build this <https://team.slack.com/archives/C1/p" + strings.ReplaceAll(design, ".", "") + ">", Bot: fakeslack.Human})
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, out.Why)
	_, talk := talkOfRun(t, e, out.Run.ID)
	require.Contains(t, talk["missing"], engine.MissingLink)
}

// hangs is a transport that holds each read of a thread until its request ends.
type hangs struct{ http.RoundTripper }

func (h hangs) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.Contains(r.URL.Path, "conversations.replies") {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return h.RoundTripper.RoundTrip(r)
}

// TestAReadThatHangsEndsWithinTheTimeOfACall gives a first try the person's note, and a later try Later.
func TestAReadThatHangsEndsWithinTheTimeOfACall(t *testing.T) {
	e, c, _, call := talkAsked(t)
	_, _ = c.self(t.Context())
	c.slack = slack.New("xoxb-test", slack.OptionAPIURL(e.slack.URL+"/api/"), slack.OptionHTTPClient(&http.Client{Transport: hangs{http.DefaultTransport}}))
	within := slackWithin
	slackWithin = 200 * time.Millisecond
	t.Cleanup(func() { slackWithin = within })
	began := time.Now()
	out := c.StartRun(t.Context(), call)
	require.Less(t, time.Since(began), 5*time.Second)
	require.Equal(t, chat.Refused, out.Outcome)
	require.Equal(t, unreadWhy, out.Why)
	call.Again = true
	require.Equal(t, chat.Later, c.StartRun(t.Context(), call).Outcome)
	require.Empty(t, e.runs.starts)
}
