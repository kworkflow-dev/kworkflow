package slackbridge

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// TestATabOfAWholeChannel shows a post's lines as text and its Markdown in one markdown block, under a name of at most
// 40 characters. The Markdown mentions nobody, and the same key changes the same tab.
func TestATabOfAWholeChannel(t *testing.T) {
	e, c, _ := opening(t)
	whole := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	post := chat.Post{Parts: []chat.Part{
		{Line: []chat.Piece{{Text: "Version 2, changed at 10:38 AM"}}},
		{Markdown: "## Plan\n\nAsk <!channel> and <@UBOB> in <#C2>."},
		{Typed: "go test ./..."},
	}}
	name := strings.Repeat("P", 50)
	require.Equal(t, chat.Done, c.ShowTab(t.Context(), chat.TabCall{Place: whole, Key: "plan", Name: name, Post: post}).Outcome)
	e.slack.Mu.Lock()
	view := e.slack.Views["C1"]["plan"]
	e.slack.Mu.Unlock()
	require.Equal(t, strings.Repeat("P", maxTabName), view.Name)
	require.Len(t, view.Blocks.BlockSet, 2)
	require.Equal(t, "Version 2, changed at 10:38 AM", view.Blocks.BlockSet[0].(*slack.SectionBlock).Text.Text)
	markdown := view.Blocks.BlockSet[1].(*slack.MarkdownBlock).Text
	require.Equal(t, "## Plan\n\nAsk <\u200b!channel> and <\u200b@UBOB> in <\u200b#C2>.\n\n```\ngo test ./...\n```", markdown)

	post.Parts = post.Parts[:1]
	require.Equal(t, chat.Done, c.ShowTab(t.Context(), chat.TabCall{Place: whole, Key: "plan", Name: "Plan", Post: post}).Outcome)
	e.slack.Mu.Lock()
	defer e.slack.Mu.Unlock()
	require.Len(t, e.slack.Views["C1"], 1)
	require.Len(t, e.slack.Views["C1"]["plan"].Blocks.BlockSet, 1, "the same key shows the newest post alone")
}

// TestATabNeedsAWholeChannel calls Slack for no tab and no bar in a thread.
func TestATabNeedsAWholeChannel(t *testing.T) {
	e, c, place := opening(t)
	invalid := chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}
	require.Equal(t, invalid, c.ShowTab(t.Context(), chat.TabCall{Place: place, Key: "plan", Name: "Plan"}))
	require.Equal(t, invalid, c.SetBar(t.Context(), chat.BarCall{Place: place}))
	e.slack.Mu.Lock()
	defer e.slack.Mu.Unlock()
	require.Zero(t, e.slack.Methods["agents.conversations.setView"]+e.slack.Methods["agents.conversations.setProperties"])
}

// TestABarHasFiveLinks sends the first 5 links, each label cut to 75 characters.
func TestABarHasFiveLinks(t *testing.T) {
	e, c, _ := opening(t)
	whole := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	var links []chat.BarLink
	for i := range 7 {
		links = append(links, chat.BarLink{Label: strings.Repeat("l", 80), URL: "https://example.com/" + string(rune('a'+i))})
	}
	require.Equal(t, chat.Done, c.SetBar(t.Context(), chat.BarCall{Place: whole, Links: links}).Outcome)
	e.slack.Mu.Lock()
	defer e.slack.Mu.Unlock()
	items := e.slack.Bars["C1"]
	require.Len(t, items, maxBarLinks)
	require.Equal(t, "https://example.com/e", items[4].URL)
	for _, item := range items {
		require.Len(t, item.Label, maxBarLabel)
	}
}

// TestALongTab cuts Markdown over the limit at the end of a paragraph, closes a code block that the cut leaves open,
// and says that the rest is in the inbox, with a link when the call has one.
func TestALongTab(t *testing.T) {
	short := "One.\n\nTwo."
	require.Equal(t, short, cutMarkdown(short, 100, ""))
	long := strings.Repeat("a", 40) + "\n\n```\n" + strings.Repeat("b", 100) + "\n\n" + strings.Repeat("c", 100) + "\n```"
	got := cutMarkdown(long, 184, "")
	require.LessOrEqual(t, utf8.RuneCountInString(got), 184)
	require.Equal(t, strings.Repeat("a", 40)+"\n\n```\n"+strings.Repeat("b", 100)+"\n```\n\n_The rest is in the inbox._", got)
	linked := cutMarkdown(long, 220, "https://inbox.example.com")
	require.LessOrEqual(t, utf8.RuneCountInString(linked), 220)
	require.True(t, strings.HasSuffix(linked, "\n```\n\n_The rest is in the [inbox](https://inbox.example.com)._"), "the rest links to the page that has it")
}
