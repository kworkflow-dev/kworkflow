package slackbridge

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// TestAnArchiveIsNobodysMessage takes Slack's note that somebody archived a channel as the channel's end, also when the
// bot archived it itself. In a channel that the config names, it is the operator's, and no event. The payload is as
// Slack sent it over Socket Mode on 2026-12-31, with other IDs.
func TestAnArchiveIsNobodysMessage(t *testing.T) {
	r := newRoom(t)
	ts := "1798736139.767139"
	archived := func(channel string) map[string]any {
		return map[string]any{"type": "message", "subtype": "channel_archive", "user": fakeslack.BotUser, "text": "archived the channel", "ts": ts, "channel": channel, "event_ts": ts, "channel_type": "channel"}
	}
	got := only(t, r.event(archived("C9")))
	require.Equal(t, chat.Event{Kind: chat.Closed, Place: chat.Place{Service: "slack", Workspace: "T1", Channel: "C9", Thread: "C9"}, Message: chat.Message{ID: ts, At: when(ts)}}, got)
	require.Empty(t, r.event(archived("C1")))
}
