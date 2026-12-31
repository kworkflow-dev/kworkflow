package slackbridge

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat/thread"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestAPostIsOneMessage for whatever people write in a comment, however it is built, so that the post can change and
// nothing of it lands in a second message. The posts are what the thread makes of events that the engine cut.
func TestAPostIsOneMessage(t *testing.T) {
	b := &apis{logger: slog.New(slog.DiscardHandler)}
	for name, unit := range map[string]string{
		"words": "word ", "less-than": "<", "bullets": "- a\n", "headings": "# h\n\n", "fences": "```\nx\n```\n\n", "lines": "a\n\n",
		"nested lists": "  - a\n", "quotes": "> a\n\n", "short paragraphs": "ab\n\n", "tables": "| a | b |\n", "code spans": "`x` ", "links": "[a](https://a.example) ",
	} {
		raw := strings.Repeat(unit, 3000)
		require.True(t, strings.HasSuffix(engine.Fit(raw, 2000), "…"), "a cut comment says so")
		event := func(i int, limit int) engine.ShownEvent {
			return engine.ShownEvent{Author: fmt.Sprint("person", i), Text: engine.Fit(raw, limit), Link: fmt.Sprintf("https://code.example/pull/7#%d", i), Queued: true}
		}
		for shape, events := range map[string][]engine.ShownEvent{
			"one comment":       {event(0, 2000)},
			"two comments":      {event(0, 2000), event(1, 2000)},
			"eight of a review": {event(0, 500), event(1, 500), event(2, 500), event(3, 500), event(4, 500), event(5, 500), event(6, 500), event(7, 500)},
			"a long one first":  {event(0, 2000), event(1, 500), event(2, 500), event(3, 500)},
		} {
			t.Run(name+" "+shape, func(t *testing.T) {
				post := thread.EventPost(engine.ShownPost{Number: 1, Events: events, More: 4, MoreLink: "https://code.example/pull/7#9"}, true)
				require.Len(t, b.layout(t.Context(), post, false), 1)
			})
		}
	}
}
