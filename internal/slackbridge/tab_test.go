package slackbridge

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// TestATabOfAWholeChannel shows a post's lines in one section and its Markdown in a markdown block, under a name of at
// most 40 characters. The Markdown mentions nobody, a task's box is a plain bullet, and the same key changes the same
// tab.
func TestATabOfAWholeChannel(t *testing.T) {
	e, c, _ := opening(t)
	whole := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	post := chat.Post{Parts: []chat.Part{
		{Line: []chat.Piece{{Text: "Version 2, changed at 10:38 AM"}}},
		{Line: []chat.Piece{{Text: "after a message"}}},
		{Markdown: "## Plan\n\nAsk <!channel> and <@UBOB> in <#C2>.\n\n- [x] Read it\n  * [ ] Fix it\n- [link](x)"},
		{Typed: "go test ./..."},
	}}
	name := strings.Repeat("P", 50)
	require.Equal(t, chat.Done, c.ShowTab(t.Context(), chat.TabCall{Place: whole, Key: "plan", Name: name, Post: post}).Outcome)
	e.slack.Mu.Lock()
	view := e.slack.Views["C1"]["plan"]
	e.slack.Mu.Unlock()
	require.Equal(t, strings.Repeat("P", maxTabName), view.Name)
	require.Len(t, view.Blocks.BlockSet, 2)
	require.Equal(t, "Version 2, changed at 10:38 AM\nafter a message", view.Blocks.BlockSet[0].(*slack.SectionBlock).Text.Text)
	markdown := view.Blocks.BlockSet[1].(*slack.MarkdownBlock).Text
	require.Equal(t, "## Plan\n\nAsk <\u200b!channel> and <\u200b@UBOB> in <\u200b#C2>.\n\n- Read it\n  * Fix it\n- [link](x)\n\n```\ngo test ./...\n```", markdown)

	post.Parts = post.Parts[:1]
	require.Equal(t, chat.Done, c.ShowTab(t.Context(), chat.TabCall{Place: whole, Key: "plan", Name: "Plan", Post: post}).Outcome)
	e.slack.Mu.Lock()
	defer e.slack.Mu.Unlock()
	require.Len(t, e.slack.Views["C1"], 1)
	require.Len(t, e.slack.Views["C1"]["plan"].Blocks.BlockSet, 1, "the same key shows the newest post alone")
}

// TestATabNeedsAWholeChannel calls Slack for no tab and no bar in a thread, and for no tab with nothing to show, which
// Slack shows as an error.
func TestATabNeedsAWholeChannel(t *testing.T) {
	e, c, place := opening(t)
	invalid := chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}
	shows := chat.Post{Parts: []chat.Part{{Markdown: "Plan"}}}
	require.Equal(t, invalid, c.ShowTab(t.Context(), chat.TabCall{Place: place, Key: "plan", Name: "Plan", Post: shows}))
	whole := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	empty := chat.Post{Parts: []chat.Part{{Markdown: " \n"}, {Typed: ""}}}
	require.Equal(t, invalid, c.ShowTab(t.Context(), chat.TabCall{Place: whole, Key: "plan", Name: "Plan", Post: empty}), "an empty tab")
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

// TestALongTab splits Markdown over 12,000 characters at paragraphs into markdown blocks, with a code block that a cut
// leaves open closed and opened again. A tab has at most 50 blocks, and the last says where the rest is.
func TestALongTab(t *testing.T) {
	require.Equal(t, []string{"One.\n\nTwo."}, chunks("One.\n\nTwo.", 100, "\n\n"))
	long := strings.Repeat("a", 40) + "\n\n```\n" + strings.Repeat("b", 100) + "\n\n" + strings.Repeat("c", 100) + "\n```"
	got := chunks(long, 160, "\n\n")
	require.Equal(t, []string{
		strings.Repeat("a", 40) + "\n\n```\n" + strings.Repeat("b", 100) + "\n```",
		"```\n" + strings.Repeat("c", 100) + "\n```",
	}, got)
	for _, piece := range got {
		require.LessOrEqual(t, utf8.RuneCountInString(piece), 160)
	}
	require.Equal(t, []string{strings.Repeat("d", 10), strings.Repeat("d", 9)}, chunks(strings.Repeat("d", 19), 14, "\n\n"),
		"a paragraph longer than a piece is cut where the piece ends")

	c := &Chat{}
	paragraph := strings.Repeat("e", 7000)
	blocks := c.tabBlocks(chat.Post{Parts: []chat.Part{{Markdown: strings.Repeat(paragraph+"\n\n", 10)}}}, "")
	require.Len(t, blocks, 10, "each block holds one paragraph of 7,000 characters")
	for _, b := range blocks {
		require.LessOrEqual(t, utf8.RuneCountInString(b.(*slack.MarkdownBlock).Text), maxTabMarkdown)
	}

	line := chat.Part{Line: []chat.Piece{{Text: strings.Repeat("f", 2000)}}}
	post := chat.Post{Parts: []chat.Part{line, line, line, {Markdown: strings.Repeat(paragraph+"\n\n", 60)}}}
	blocks = c.tabBlocks(post, "https://inbox.example.com")
	require.Len(t, blocks, maxTabBlocks)
	require.IsType(t, &slack.SectionBlock{}, blocks[1], "lines fill a section up to 3,000 characters")
	require.IsType(t, &slack.MarkdownBlock{}, blocks[3])
	last := blocks[maxTabBlocks-1].(*slack.MarkdownBlock).Text
	require.True(t, strings.HasSuffix(last, "\n\n_The rest is in the [inbox](https://inbox.example.com)._"), "the rest links to the page that has it")
	require.LessOrEqual(t, utf8.RuneCountInString(last), maxTabMarkdown)
	require.True(t, strings.HasSuffix(withRest(paragraph, maxTabMarkdown, ""), paragraph+"\n\n_The rest is in the inbox._"))
}

// TestATabTooMany refuses a tab that Slack has no room for as invalid, which nobody tries again.
func TestATabTooMany(t *testing.T) {
	e, c, _ := opening(t)
	e.slack.Refusal = func(p fakeslack.Post) string {
		if p.Method == "agents.conversations.setView" {
			return "too_many_views"
		}
		return ""
	}
	whole := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	post := chat.Post{Parts: []chat.Part{{Markdown: "Plan"}}}
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}, c.ShowTab(t.Context(), chat.TabCall{Place: whole, Key: "plan", Name: "Plan", Post: post}))
	require.Contains(t, e.logs.String(), "too_many_views")
}
