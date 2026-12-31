package thread

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// TestAWholeChannelKeepsItsHome starts the thread of a whole channel with a home, and has it continue as new and end.
// A thread that comes back under the same ID has the home again, in its memo and in its input, though the event that
// starts it names none.
func TestAWholeChannelKeepsItsHome(t *testing.T) {
	t.Parallel()
	const continueAfter = 20
	s := newService(t, continueAfter)
	home := chat.Home{Channel: s.channel.Channel, Message: "1.1"}
	whole := chat.Place{Service: "fake", Workspace: s.channel.Workspace, Channel: "W" + s.channel.Channel}
	whole.Thread = whole.Channel
	sent := 0
	deliver := func(at chat.Place) {
		sent++
		bob := bob
		require.NoError(t, s.Deliver(t.Context(), chat.Event{Kind: chat.Written, Place: at,
			Message: chat.Message{ID: fmt.Sprintf("%d.0", sent), At: time.Now().UTC(), Person: &bob, Text: "hi"}}))
	}
	runOf := func() string {
		d, err := s.Client.DescribeWorkflow(t.Context(), whole.ThreadID(), "")
		require.NoError(t, err)
		return d.WorkflowExecution.RunID
	}
	homed := func() {
		t.Helper()
		got, err := s.Home(t.Context(), whole)
		require.NoError(t, err)
		require.Equal(t, home, got)
		first, err := s.Client.GetWorkflowHistory(t.Context(), whole.ThreadID(), runOf(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		require.NoError(t, err)
		var in Input
		require.NoError(t, json.Unmarshal(first.GetWorkflowExecutionStartedEventAttributes().GetInput().GetPayloads()[0].GetData(), &in))
		require.Equal(t, home, in.Place.Home)
	}

	at := whole
	at.Home = home
	deliver(at)
	first := runOf()
	homed()
	// Temporal refuses to continue a workflow as new when an event arrives meanwhile, so the test sends them all before it waits.
	for range continueAfter {
		deliver(whole)
	}
	s.eventually(func() bool {
		d, err := s.Client.DescribeWorkflow(t.Context(), whole.ThreadID(), "")
		return err == nil && d.WorkflowExecution.RunID != first
	})
	homed()

	require.NoError(t, s.Client.TerminateWorkflow(t.Context(), whole.ThreadID(), "", "the test ends it"))
	again := runOf()
	deliver(whole)
	require.NotEqual(t, again, runOf())
	homed()
}
