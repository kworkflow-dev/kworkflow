package engine_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestAPlaceWithAHome has a thread's workflow ID leave the home out, and a whole channel be its own thread.
func TestAPlaceWithAHome(t *testing.T) {
	thread := engine.ChatPlace{Service: "slack", Workspace: "T1", Channel: "C1", Thread: "1.1"}
	whole := engine.ChatPlace{Service: "slack", Workspace: "T1", Channel: "C9", Thread: "C9", Home: engine.ChatHome{Channel: "C1", Message: "1.1"}}

	require.Equal(t, "chat/slack/T1/C9/C9", whole.ThreadID())
	require.Equal(t, whole.ThreadID(), whole.WholeChannel().ThreadID())
	require.Equal(t, "C1", thread.WholeChannel().Thread)
	require.Equal(t, "C1", whole.HomeChannel())
	require.Equal(t, "C1", thread.HomeChannel())
	require.NoError(t, whole.Check())

	back, err := engine.PlaceOf(whole.ThreadID())
	require.NoError(t, err)
	require.Empty(t, back.Home)

	out, err := json.Marshal(thread)
	require.NoError(t, err)
	require.NotContains(t, string(out), "home", "a thread's JSON is as it was")

	for _, h := range []engine.ChatHome{{Channel: "C1"}, {Message: "1.1"}, {Channel: "\xff", Message: "1.1"}} {
		bad := whole
		bad.Home = h
		require.Error(t, bad.Check(), h)
	}
}
