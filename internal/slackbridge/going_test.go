package slackbridge

import (
	"log/slog"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestTheLineOfTheWorkIsALineOfItsOwn has an approval's note and the line of the work in one post. Slack shows two small
// lines, the note first. An agent that reads the thread gets the note as the outcome, and not the line of the work.
func TestTheLineOfTheWorkIsALineOfItsOwn(t *testing.T) {
	b := &apis{logger: slog.New(slog.DiscardHandler)}
	post := chat.Post{Key: "task/t1", Kind: engine.KindDecision,
		Parts: []chat.Part{{Line: []chat.Piece{{Text: "Go ahead?"}}}},
		Note:  []chat.Piece{{Text: "Bob approved. I'm on it."}},
		After: []chat.Piece{{Text: "Write the fix · 14 tool calls"}}}
	messages := b.layout(t.Context(), post, true)
	require.Len(t, messages, 1)
	var contexts []string
	for _, block := range messages[0].blocks {
		if c, ok := block.(*slack.ContextBlock); ok {
			for _, e := range c.ContextElements.Elements {
				if text, ok := e.(*slack.TextBlockObject); ok {
					contexts = append(contexts, text.Text)
				}
			}
		}
	}
	require.Equal(t, []string{"Bob approved. I'm on it.", "Write the fix · 14 tool calls"}, contexts)
	body, last := messages[0].marks.body(messages[0].text)
	require.Equal(t, "Go ahead?", body)
	require.Equal(t, "Bob approved. I'm on it.", last)
}
