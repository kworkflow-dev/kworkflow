package slackbridge

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

var toolMarks = map[chat.Mark]slack.TaskCardStatus{chat.ToDo: slack.TaskCardStatusPending, chat.Working: slack.TaskCardStatusInProgress, chat.Did: slack.TaskCardStatusComplete, chat.Failed: slack.TaskCardStatusError}

// toolsChunk is the calls of p as one block that opens on a click, because Slack takes one such block in a message.
// A name is plain text in the block, and an input is code in a rich text element, where Slack reads no mention and no
// link (TestToolCallsStayHarmless). The message's own text has the names escaped and no inputs, so that it stays short.
func toolsChunk(p chat.Part) chunk {
	failed, all := 0, p.Before+len(p.Tools)
	title := fmt.Sprintf("Ran %d tools", all)
	if all == 1 {
		title = "Ran 1 tool"
	}
	var cards []*slack.TaskCardBlock
	var names []string
	for i, t := range p.Tools {
		switch t.Mark {
		case chat.Working:
			title = "Running " + t.Name
		case chat.ToDo:
			title = "Started " + t.Name
		case chat.Failed:
			failed++
		}
		card := slack.NewTaskCardBlock(fmt.Sprint("tool-", p.Before+i), t.Name).WithStatus(toolMarks[t.Mark])
		if t.Input != "" {
			card.WithDetails(slack.NewRichTextBlock("", slack.NewRichTextSection(slack.NewRichTextSectionTextElement(t.Input, &slack.RichTextSectionTextStyle{Code: true}))))
		}
		cards, names = append(cards, card), append(names, t.Name)
	}
	if failed > 0 {
		title += fmt.Sprintf(", %d failed", failed)
	}
	if p.Before > 0 {
		title += fmt.Sprintf(" (the last %d are here)", len(p.Tools))
	}
	text := escape(title + ": " + strings.Join(names, ", "))
	return chunk{text: text, blocks: []slack.Block{slack.NewPlanBlock(title).WithTasks(cards...)}, ours: true, size: utf8.RuneCountInString(text)}
}
