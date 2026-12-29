package thread

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// sayLong delivers messages of size bytes each, and returns their texts.
func (s *service) sayLong(place chat.Place, messages, size int) (texts []string) {
	s.t.Helper()
	for i := range messages {
		texts = append(texts, s.say(place, fmt.Sprint(i, " ", strings.Repeat("x", size))).Message.Text)
	}
	return texts
}

// once checks that the run got texts in order and that one post answers each.
func (s *service) once(place chat.Place, texts []string) {
	s.t.Helper()
	s.reaches(len(texts), s.answered)
	s.close(place)
	s.ends(place)
	got := s.Sent(s.id)
	require.Len(s.t, got, len(texts))
	require.True(s.t, slices.Equal(texts, got), "the run got each message once and in order")
	require.Equal(s.t, len(texts), s.answered())
}

// TestLongMessagesForABusyAgent are more text than Temporal lets a workflow carry. It isn't parallel, because its
// megabytes slow other tests down.
func TestLongMessagesForABusyAgent(t *testing.T) {
	s := newService(t, 0)
	place := s.begin(atWork())
	texts := s.sayLong(place, 70, 40_000-3)
	s.reaches(len(texts), func() int { return len(s.Sent(s.id)) })
	texts = append(texts, s.say(place, "is anybody there?").Message.Text)
	s.eventually(func() bool { return len(s.Sent(s.id)) == len(texts) })
	for i := range texts {
		s.Reply(place, s.id, i+1, "Got it.")
	}
	// A turn comes in a signal of its own, and the thread reads what fits in one call at a time.
	require.Eventually(t, func() bool { s.signals(place); return s.answered() >= len(texts) }, testutil.Scale(time.Minute), 200*time.Millisecond)
	s.once(place, texts)
}

// TestLongMessagesInAChatOutage wait for their answers, while the thread continues as new. It isn't parallel, because its
// megabytes slow other tests down.
func TestLongMessagesInAChatOutage(t *testing.T) {
	s := newService(t, 60)
	place := s.begin(fixing())
	began := s.runID(place)
	s.Always("Post", chattest.Unreadable)
	texts := s.sayLong(place, 20, 120<<10)
	s.reaches(len(texts), func() int { return len(s.Sent(s.id)) })
	s.eventually(func() bool { return s.runID(place) != began })
	s.Always("Post", chattest.Fault{})
	texts = append(texts, s.say(place, "after").Message.Text)
	s.once(place, texts)
}

// TestEachLongTextFits sends the 40,000 characters that a chat service may allow, of each kind that takes more bytes as JSON.
func TestEachLongTextFits(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(fixing())
	var texts []string
	for _, c := range []string{"<", ">", "&", `"`, `\`, "\n", "\x01", "\u2028", "\U0001F600"} {
		texts = append(texts, s.say(place, "a"+strings.Repeat(c, 39_998)+"z").Message.Text)
	}
	s.once(place, texts)
}
