package slackbridge

import (
	"context"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

const (
	// maxTabName and maxBarLabel bound the name of a tab and the label of a link over the message box, in
	// characters, and maxBarLinks the links, as Slack takes them.
	maxTabName  = 40
	maxBarLabel = 75
	maxBarLinks = 5
	// maxTabMarkdown bounds the text of one markdown block and maxTabSection that of one section, in characters, and
	// maxTabBlocks the blocks of a tab. Slack refused each one over these in the test workspace on 2027-01-02.
	maxTabMarkdown = 12000
	maxTabSection  = 3000
	maxTabBlocks   = 50
)

// box is the box of a task in a Markdown list, which Slack shows crossed out when it is ticked.
var box = regexp.MustCompile(`(?m)^(\s*[-*+] )\[[ xX]\] `)

// ShowTab shows call.Post in the tab call.Key of a whole channel: its lines as text, and its Markdown in markdown
// blocks that Slack formats (TestATabOfAWholeChannel). Markdown mentions nobody. Slack shows an empty tab as an error,
// so a post with nothing to show is refused (TestATabNeedsAWholeChannel).
func (c *Chat) ShowTab(ctx context.Context, call chat.TabCall) chat.Result {
	at := spotOf(call.Place, call.Post.Run)
	if r, ok := c.serves(ctx, "show_tab", at, call.Place); !ok {
		return r
	}
	blocks := c.tabBlocks(call.Post, call.More)
	if at.ts != "" || len(blocks) == 0 {
		return c.refuse(ctx, "show_tab", at, chat.Invalid)
	}
	_, err := c.slack.SetAgentConversationViewContext(ctx, at.channel,
		slack.SetAgentConversationViewOptionViewKey(call.Key),
		slack.SetAgentConversationViewOptionName(clipped(call.Name, maxTabName)),
		slack.SetAgentConversationViewOptionType(slack.AgentViewTypeBlockKit),
		slack.SetAgentConversationViewOptionBlocks(blocks...))
	return c.ended(ctx, "show_tab", at, err, false)
}

// SetBar shows call.Links over the message box of a whole channel, the first 5 of them.
func (c *Chat) SetBar(ctx context.Context, call chat.BarCall) chat.Result {
	at := spotOf(call.Place, "")
	if r, ok := c.serves(ctx, "set_bar", at, call.Place); !ok {
		return r
	}
	if at.ts != "" {
		return c.refuse(ctx, "set_bar", at, chat.Invalid)
	}
	items := []slack.AgentContextBarItem{}
	for i, l := range call.Links[:min(len(call.Links), maxBarLinks)] {
		items = append(items, slack.AgentContextBarItem{Key: string(rune('a' + i)), Label: clipped(l.Label, maxBarLabel), URL: l.URL})
	}
	_, err := c.slack.SetAgentConversationPropertiesContext(ctx, at.channel,
		slack.SetAgentConversationPropertiesOptionCodeChannel(slack.AgentCodeChannelProperties{ContextBarItems: items}))
	return c.ended(ctx, "set_bar", at, err, false)
}

// tabBlocks are the blocks of a tab that shows p: its lines in sections, then its Markdown, at most maxTabBlocks in
// all. When the Markdown needs more, the last block says that the rest is on the page more (TestALongTab).
func (c *Chat) tabBlocks(p chat.Post, more string) []slack.Block {
	var lines, text []string
	for _, part := range p.Parts {
		switch {
		case len(part.Line) > 0:
			lines = append(lines, c.line(part.Line).mrkdwn())
		case strings.TrimSpace(part.Markdown) != "":
			text = append(text, box.ReplaceAllString(unmention(part.Markdown), "$1"))
		case strings.TrimSpace(part.Typed) != "":
			text = append(text, "```\n"+unmention(part.Typed)+"\n```")
		}
	}
	var blocks []slack.Block
	for _, s := range chunks(strings.Join(lines, "\n"), maxTabSection, "\n") {
		blocks = append(blocks, slack.NewSectionBlock(mrkdwn(s), nil, nil))
	}
	blocks = blocks[:min(len(blocks), maxTabBlocks-1)]
	pieces := chunks(strings.Join(text, "\n\n"), maxTabMarkdown, "\n\n")
	if room := maxTabBlocks - len(blocks); len(pieces) > room {
		pieces = append(pieces[:room-1], withRest(pieces[room-1], maxTabMarkdown, more))
	}
	for _, piece := range pieces {
		blocks = append(blocks, slack.NewMarkdownBlock("", piece))
	}
	return blocks
}

// unmention puts a zero-width space after the "<" of each mention in text, so that Slack shows it as written.
func unmention(text string) string {
	return strings.NewReplacer("<!", "<\u200b!", "<@", "<\u200b@", "<#", "<\u200b#").Replace(text)
}

// fence opens and closes a code block in Markdown.
const fence = "```"

// chunks is text in pieces of at most limit characters, each cut at the last sep that fits, or at limit when none does.
// A code block that a cut leaves open is closed at the end of its piece and opened again at the start of the next.
func chunks(text string, limit int, sep string) []string {
	var out []string
	open := false
	for text != "" {
		head := ""
		if open {
			head = fence + "\n"
		}
		room := limit - utf8.RuneCountInString(head) - len("\n"+fence)
		piece := text
		if r := []rune(text); len(r) > room {
			piece = string(r[:room])
			if i := strings.LastIndex(piece, sep); i > 0 {
				piece = piece[:i]
			}
		}
		text = strings.TrimLeft(text[len(piece):], "\n")
		piece = head + piece
		if open = strings.Count(piece, fence)%2 == 1; open {
			piece += "\n" + fence
		}
		out = append(out, piece)
	}
	return out
}

// withRest is piece, a piece from chunks, cut at a paragraph so that a line that says where the rest is fits after it
// within limit. The rest is on the page more, or in the inbox without one.
func withRest(piece string, limit int, more string) string {
	rest := "\n\n_The rest is in the inbox._"
	if more != "" {
		rest = "\n\n_The rest is in the [inbox](" + more + ")._"
	}
	if utf8.RuneCountInString(piece+rest) > limit {
		piece = chunks(piece, limit-utf8.RuneCountInString(rest), "\n\n")[0]
	}
	return piece + rest
}

// clipped is text cut to at most n characters.
func clipped(text string, n int) string {
	r := []rune(text)
	return string(r[:min(len(r), n)])
}
