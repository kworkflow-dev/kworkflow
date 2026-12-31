package slackbridge

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/cache"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

func mentionIn(channel string) chat.Event {
	alice := chat.Person{ID: "UALICE"}
	return chat.Event{Kind: chat.Written, Place: chat.Place{Service: service, Workspace: "T1", Channel: channel, Thread: "1.1"},
		Message: chat.Message{ID: "1.1", At: when("1.1"), Person: &alice, Mention: true, Text: "hi"}}
}

// TestUnlistedChannelsHaveNoNoteWhileTheServerIsDown has the bridge tell a writer in a listed channel that nobody has
// the message yet, and say nothing in a channel that the config doesn't name, where nobody asked the bot anything.
func TestUnlistedChannelsHaveNoNoteWhileTheServerIsDown(t *testing.T) {
	e, c, _ := chatting(t)
	for _, tt := range []struct {
		channel string
		notes   int
		gaveUp  float64
	}{{"C1", 1, 0}, {"C9", 0, 0}} {
		notes := func() int {
			return len(e.slack.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" && p.Channel == tt.channel }))
		}
		c.notStored(t.Context(), mentionIn(tt.channel), 0, http.ErrHandlerTimeout)
		require.Equal(t, tt.notes, notes(), tt.channel)
		before := series(t, "kw_slack_gave_up_total", "kind", lostEvent)
		c.notStored(t.Context(), mentionIn(tt.channel), lastRetry, http.ErrHandlerTimeout)
		require.InDelta(t, before+float64(tt.notes), series(t, "kw_slack_gave_up_total", "kind", lostEvent), 0, tt.channel)
	}
}

// TestAListedChannelWithoutAGrantIsAnError has the server answer not_our_channel for a channel that the config
// names. That is a grant that nobody gave, and the bridge gets the 403 of before. For an unlisted channel it is no
// error.
func TestAListedChannelWithoutAGrantIsAnError(t *testing.T) {
	e, c, _ := chatting(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, intake.Outcome{Reason: intake.NotOurChannel})
	}))
	t.Cleanup(srv.Close)
	e.inbox.URL, e.inbox.HTTP = srv.URL, srv.Client()
	require.Equal(t, http.StatusForbidden, statusOf(c.Deliver(t.Context(), mentionIn("C1"))))
	require.NoError(t, c.Deliver(t.Context(), mentionIn("C9")))
}

// TestAnUnlistedChannelCostsOneCallInAWhile has the bridge drop the events of a channel that the server called nobody's,
// without a call, until the time is over. An error of the server isn't remembered, and nor is the answer for a
// channel that the config names.
func TestAnUnlistedChannelCostsOneCallInAWhile(t *testing.T) {
	e, c, _ := chatting(t)
	clk := clocktesting.NewFakeClock(time.Now())
	c.notOurs = cache.NewLRUExpireCacheWithClock(maxNotOurs, clk)
	var calls atomic.Int32
	var answer atomic.Value
	answer.Store(intake.Outcome{Reason: intake.NotOurChannel})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if out := answer.Load().(intake.Outcome); out.Reason == "" && !out.Stored {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		writeJSON(w, answer.Load())
	}))
	t.Cleanup(srv.Close)
	e.inbox.URL, e.inbox.HTTP = srv.URL, srv.Client()
	for range 50 {
		require.NoError(t, c.Deliver(t.Context(), mentionIn("C9")))
	}
	require.EqualValues(t, 1, calls.Load())
	clk.Step(notOursFor + time.Second)
	answer.Store(intake.Outcome{Stored: true})
	require.NoError(t, c.Deliver(t.Context(), mentionIn("C9")), "a channel that got a home")
	require.EqualValues(t, 2, calls.Load())
	require.NoError(t, c.Deliver(t.Context(), mentionIn("C9")))
	require.EqualValues(t, 3, calls.Load())

	answer.Store(intake.Outcome{})
	require.Error(t, c.Deliver(t.Context(), mentionIn("C8")))
	require.Error(t, c.Deliver(t.Context(), mentionIn("C8")))
	require.EqualValues(t, 5, calls.Load(), "an error is no answer")

	answer.Store(intake.Outcome{Reason: intake.NotOurChannel})
	for range 3 {
		require.Error(t, c.Deliver(t.Context(), mentionIn("C1")))
	}
	require.EqualValues(t, 8, calls.Load(), "a channel in the config")
}

// TestNoTextOfAForeignCompanyLeavesTheBridge drops the message of a shared channel that the config doesn't name, and
// takes one of a shared channel that it names.
func TestNoTextOfAForeignCompanyLeavesTheBridge(t *testing.T) {
	e, c, _ := chatting(t)
	var channels []string
	e.status = func(r *http.Request) int {
		if r.URL.Path == intake.EventsPath {
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			r.Body = io.NopCloser(bytes.NewReader(body))
			var got chat.Event
			require.NoError(t, json.Unmarshal(body, &got))
			channels = append(channels, got.Place.Channel)
		}
		return 0
	}
	for _, channel := range []string{"C9", "C1"} {
		ev := event(t, map[string]any{"type": "message", "channel": channel, "user": "UALICE", "text": "hi", "ts": "1.1"})
		ev.IsExtSharedChannel = true
		_ = c.TakeEvent(t.Context(), ev, c)
	}
	require.Equal(t, []string{"C1"}, channels)
}
