package slackbridge

import (
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// TestWhoAskedForARun keeps the person who asked with the place, and reads a place from before without one. A person
// who isn't one of Slack's IDs is nobody.
func TestWhoAskedForARun(t *testing.T) {
	for thread, want := range map[string]place{
		"C1:1.1:1.2:about":            {"C1", "1.1", "1.2", "about", ""},
		"C1:1.1:1.2:about:UALICE":     {"C1", "1.1", "1.2", "about", "UALICE"},
		"C1:1.1:1.2:about:T2/UGUEST":  {"C1", "1.1", "1.2", "about", "T2/UGUEST"},
		"C1:1.1:1.2:about:<!channel>": {"C1", "1.1", "1.2", "about", ""},
	} {
		got, ok := placeOf(thread)
		require.True(t, ok, thread)
		require.Equal(t, want, got, thread)
	}
	for _, p := range []place{{"C1", "1.1", "1.2", "about", ""}, {"C1", "1.1", "1.2", "about", "UALICE"}} {
		got, ok := placeOf(p.String())
		require.True(t, ok)
		require.Equal(t, p, got)
	}
	_, ok := placeOf("C1:1.1:1.2:about:UALICE:more")
	require.False(t, ok)
}

// TestAMentionThatIsNoID shows an ID that Slack wouldn't give as text, so that it can't mention anyone else.
func TestAMentionThatIsNoID(t *testing.T) {
	require.Equal(t, "<@UALICE>", mentionOf("UALICE"))
	require.Equal(t, "<@UGUEST>", mentionOf("T2/UGUEST"))
	evil := "U1> <!channel"
	require.Equal(t, escape(evil), mentionOf(evil))
	for _, text := range []string{bits{{Person: evil}}.mrkdwn(), bits{{Person: evil}}.typed()} {
		require.NotContains(t, text, "<!channel")
	}
	require.Equal(t, []slack.RichTextSectionElement{slack.NewRichTextSectionTextElement(evil, nil)}, bits{{Person: evil}}.elements())
	require.Equal(t, []slack.RichTextSectionElement{slack.NewRichTextSectionUserElement("UGUEST", nil)}, bits{{Person: "T2/UGUEST"}}.elements())
}

// TestALinkToAChannel shows a whole channel by its name, which Slack fills in, and a run there as a link to it.
func TestALinkToAChannel(t *testing.T) {
	_, c, _ := chatting(t)
	to := chat.Piece{Link: &chat.Link{Place: chat.Place{Service: service, Workspace: "T1", Channel: "C9", Thread: "C9"}}}
	line := c.line([]chat.Piece{{Text: "in "}, to})
	require.Equal(t, "in <#C9>", line.mrkdwn())
	require.Equal(t, "in #C9", line.typed())
	require.Equal(t, []slack.RichTextSectionElement{slack.NewRichTextSectionTextElement("in ", nil), slack.NewRichTextSectionChannelElement("C9", nil)}, line.elements())
	for _, channel := range []string{"C9>", "x> <!channel>/C9"} {
		odd := to
		odd.Link = &chat.Link{Place: chat.Place{Channel: channel, Thread: channel}}
		require.NotContains(t, bits{odd}.mrkdwn(), "<#")
		require.NotContains(t, bits{odd}.mrkdwn(), "<!channel")
	}
	_, err := c.self(t.Context())
	require.NoError(t, err)
	require.Equal(t, "https://team.slack.com/archives/C9", c.threadLink(place{channel: "C9", ts: "C9"}), "as alreadyOpen links to it")
	require.Equal(t, c.permalink("C1", "1.1", "1.1"), c.threadLink(place{channel: "C1", ts: "1.1"}))
}

// TestReadRunSaysWhoAsked gives back the person who asked for a run in a channel that shows it, as the place that the
// inbox keeps with the run names them.
func TestReadRunSaysWhoAsked(t *testing.T) {
	e, c, asked := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "fix issue <n>"}}}
	out := c.StartRun(t.Context(), chat.StartCall{Place: asked, Person: "UALICE", Message: asked.Thread, Namespace: "team-a", Workflow: "w", Version: "v1", Input: map[string]any{"n": "7"}})
	require.Equal(t, chat.Done, out.Outcome)
	e.runs.mu.Lock()
	d := e.runs.details[out.Run.ID]
	d.Thread = e.runs.starts[out.Run.ID].Thread
	e.runs.details[out.Run.ID] = d
	e.runs.mu.Unlock()
	read := c.ReadRun(t.Context(), chat.RunCall{Run: out.Run.ID})
	require.Equal(t, chat.Done, read.Outcome)
	require.Equal(t, "UALICE", read.Asker)
	require.Equal(t, asked.Thread, read.Place.Thread)
}

// TestAWholeChannelsRunAndTalk: a run that somebody asked for at the top of a whole channel has that message as its
// thread and its asker, and the channel's agent has one conversation there.
func TestAWholeChannelsRunAndTalk(t *testing.T) {
	e, c, asked := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "fix issue <n>"}}}
	whole := wholeIn(asked)
	agent := Agent{Namespace: "a", Name: "b"}
	require.Equal(t, agent.path()+"/C9:", agent.talk(spotOf(whole, "")))
	start := chat.StartCall{Place: whole, Person: "UALICE", Message: "1700000000.000009", Namespace: "team-a", Workflow: "w", Version: "v1", Input: map[string]any{"n": "7"}}
	out := c.StartRun(t.Context(), start)
	require.Equal(t, chat.Done, out.Outcome, out.Reason)
	at, ok := placeOf(e.runs.starts[out.Run.ID].Thread)
	require.True(t, ok)
	require.Equal(t, place{channel: "C9", ts: start.Message, after: start.Message, about: at.about, by: "UALICE"}, at)
}
