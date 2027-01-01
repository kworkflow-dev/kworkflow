package thread

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// TestAWholeChannelHearsWhatCameBefore writes in a whole channel before its thread exists, then once more. The channel
// has no first message, and every message there is for the bot. Its agent gets each message once, also after the
// thread continues as new and after it ends and starts again, and nobody hears that the thread lost its first message.
// A reply in a thread inside the channel, which a read of the channel doesn't have, gets to the agent too, and the
// bot's hint says that nobody needs to mention it.
func TestAWholeChannelHearsWhatCameBefore(t *testing.T) {
	t.Parallel()
	s := newTalkService(t)
	s.continueAfter = 20
	whole := s.channel.WholeChannel()
	s.Say(whole, alice, "before one")
	s.Say(whole, bob, "before two")
	s.write(whole, alice, "now")
	got := func() map[string]int {
		n := map[string]int{}
		for _, a := range s.Asked() {
			n[a.Text]++
		}
		return n
	}
	s.eventually(func() bool { return len(got()) == 3 })
	s.answers(whole, 1, "ok")
	s.eventually(func() bool {
		return slices.ContainsFunc(s.shown(whole), func(p string) bool { return strings.Contains(p, hintCalled) })
	})
	require.NoError(t, s.Deliver(t.Context(), chat.Event{Kind: chat.Written, Place: whole, Message: chat.Message{ID: "9.9", At: time.Now().UTC(), Person: &bob, Text: "in a thread"}}))
	s.eventually(func() bool { return got()["in a thread"] == 1 })
	// Temporal refuses a continue-as-new while events keep coming, so the test sends them all before it waits.
	first, sent := s.runID(whole), 4
	for turn := 2; s.historyLength(whole) < s.continueAfter; turn++ {
		sent++
		s.write(whole, bob, fmt.Sprint("more ", sent))
		s.answers(whole, turn, "ok")
	}
	s.eventually(func() bool { return s.runID(whole) != first })
	s.eventually(func() bool { return len(got()) == sent })
	require.NoError(t, s.Client.TerminateWorkflow(t.Context(), whole.ThreadID(), "", "the test ends it"))
	s.write(whole, alice, "after the end")
	s.eventually(func() bool { return len(got()) == sent+1 })
	s.idle(whole)
	for text, n := range got() {
		require.Equal(t, 1, n, text)
	}
	require.Empty(t, s.told(alice))
	require.Empty(t, s.told(bob))
}

func (s *service) historyLength(place chat.Place) int {
	s.t.Helper()
	d, err := s.Client.DescribeWorkflow(s.t.Context(), place.ThreadID(), "")
	require.NoError(s.t, err)
	return int(d.HistoryLength)
}
