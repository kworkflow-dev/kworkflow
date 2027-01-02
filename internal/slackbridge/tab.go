package slackbridge

import (
	"context"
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
	// maxTabMarkdown bounds the text of all markdown blocks of a tab, in characters, as Slack documents for one call.
	maxTabMarkdown = 12000
)

// ShowTab shows call.Post in the tab call.Key of a whole channel: each line as text, and the Markdown in one markdown
// block that Slack formats (TestATabOfAWholeChannel). Markdown mentions nobody.
func (c *Chat) ShowTab(ctx context.Context, call chat.TabCall) chat.Result {
	at := spotOf(call.Place, call.Post.Run)
	if r, ok := c.serves(ctx, "show_tab", at, call.Place); !ok {
		return r
	}
	if at.ts != "" {
		return c.refuse(ctx, "show_tab", at, chat.Invalid)
	}
	_, err := c.slack.SetAgentConversationViewContext(ctx, at.channel,
		slack.SetAgentConversationViewOptionViewKey(call.Key),
		slack.SetAgentConversationViewOptionName(clipped(call.Name, maxTabName)),
		slack.SetAgentConversationViewOptionType(slack.AgentViewTypeBlockKit),
		slack.SetAgentConversationViewOptionBlocks(c.tabBlocks(call.Post, call.More)...))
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

// tabBlocks are the blocks of a tab that shows p, with a link to the page more when it cuts p.
func (c *Chat) tabBlocks(p chat.Post, more string) []slack.Block {
	var blocks []slack.Block
	var text []string
	for _, part := range p.Parts {
		switch {
		case len(part.Line) > 0:
			blocks = append(blocks, slack.NewSectionBlock(mrkdwn(c.line(part.Line).mrkdwn()), nil, nil))
		case part.Markdown != "":
			text = append(text, unmention(part.Markdown))
		case part.Typed != "":
			text = append(text, "```\n"+unmention(part.Typed)+"\n```")
		}
	}
	if len(text) > 0 {
		blocks = append(blocks, slack.NewMarkdownBlock("", cutMarkdown(strings.Join(text, "\n\n"), maxTabMarkdown, more)))
	}
	return blocks
}

// unmention puts a zero-width space after the "<" of each mention in text, so that Slack shows it as written.
func unmention(text string) string {
	return strings.NewReplacer("<!", "<\u200b!", "<@", "<\u200b@", "<#", "<\u200b#").Replace(text)
}

// cutMarkdown is text cut to at most limit characters at the end of a paragraph, with a code block that it leaves open
// closed and a line that says where the rest is: the page more, or the inbox (TestALongTab).
func cutMarkdown(text string, limit int, more string) string {
	rest := "\n\n_The rest is in the inbox._"
	if more != "" {
		rest = "\n\n_The rest is in the [inbox](" + more + ")._"
	}
	if utf8.RuneCountInString(text) <= limit {
		return text
	}
	fits := string([]rune(text)[:limit-utf8.RuneCountInString(rest)-4])
	if i := strings.LastIndex(fits, "\n\n"); i > 0 {
		fits = fits[:i]
	}
	if strings.Count(fits, "```")%2 == 1 {
		fits += "\n```"
	}
	return fits + rest
}

// clipped is text cut to at most n characters.
func clipped(text string, n int) string {
	r := []rune(text)
	return string(r[:min(len(r), n)])
}
