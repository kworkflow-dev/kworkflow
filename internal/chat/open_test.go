package chat_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// TestOpenChannelOverHTTP opens a channel through a bridge. A call that gets no answer can go out again, because a
// repeat opens nothing new.
func TestOpenChannelOverHTTP(t *testing.T) {
	fake := chattest.New(time.Now)
	client := fake.Serve(t)
	home := chat.Place{Service: "chat", Workspace: "T1", Channel: "C1", Thread: "1.1"}
	call := chat.OpenCall{Home: home, Run: "r1", Title: "Fix the build"}
	require.Equal(t, chat.Opened{Outcome: chat.Done, Place: chat.Place{Service: "chat", Workspace: "T1", Channel: "Cr1", Thread: "Cr1"}}, client.OpenChannel(t.Context(), call))

	fake.Fail("OpenChannel", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Access}})
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, client.OpenChannel(t.Context(), call).Result)

	gone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}))
	t.Cleanup(gone.Close)
	lost := chat.NewClient(gone.URL, chattest.Token(t), time.Second, slog.New(slog.DiscardHandler))
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.NoAnswer}, lost.OpenChannel(t.Context(), call).Result)
}
