package thread

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestTheFirstTurnsHints pins the words of the hint under the agent's first answer, which a person reads in a thread
// and in a whole channel alike.
func TestTheFirstTurnsHints(t *testing.T) {
	for _, c := range []struct {
		name   string
		ask    Ask
		called bool
		want   string
	}{
		{"direct", Ask{Turn: 1, Direct: true}, false, "Reply in this thread to go on. A new message outside it starts a new conversation."},
		{"called", Ask{Turn: 1}, true, "Write here to go on. You don't need to mention me. I don't answer a message that mentions only other people, but I read it with the next one I answer."},
		{"called alone", Ask{Turn: 1, Alone: true}, true, "Write here to go on. You don't need to mention me. I don't get a message that mentions only other people."},
		{"called near", Ask{Turn: 1, Near: []string{"deploy"}}, true, "Write here to go on."},
		{"partway", Ask{Turn: 1}, false, "Mention me again in this thread to go on. I answer only the messages that mention me, and read the others along with them."},
		{"partway alone", Ask{Turn: 1, Alone: true}, false, "Mention me again in this thread to go on. I get only the messages that mention me."},
		{"partway near", Ask{Turn: 1, Near: []string{"deploy"}}, false, "Mention me again in this thread to go on."},
	} {
		t.Run(c.name, func(t *testing.T) {
			parts := c.ask.hints(c.called)
			var text string
			for _, p := range parts[len(parts)-1].Line {
				text += p.Text
			}
			require.Equal(t, c.want, text)
		})
	}
	require.Empty(t, Ask{Turn: 2}.hints(true), "only the first turn has a hint")
}
