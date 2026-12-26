package thread

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// TestReplayRecordedThreads replays histories of real runs of the workflows. A change to the commands that
// they issue fails it, and then hack/record-histories.sh records new ones. The unbounded one is from before the bound on
// what a thread carries, so that a thread that got stuck for want of it goes on.
func TestReplayRecordedThreads(t *testing.T) {
	files, err := filepath.Glob("testdata/*.json")
	require.NoError(t, err)
	require.Len(t, files, 10)
	events := func() float64 { return metricstest.Value(t, "kw_chat_thread_events_total", nil) }
	before := events()
	replayer := worker.NewWorkflowReplayer()
	registerWorkflows(replayer)
	for _, file := range files {
		data, err := os.Open(file)
		require.NoError(t, err)
		h, err := client.HistoryFromJSON(data, client.HistoryJSONOptions{})
		require.NoError(t, err)
		require.NoError(t, data.Close())
		id, err := os.ReadFile(strings.TrimSuffix(file, ".json") + ".workflowid")
		require.NoError(t, err)
		require.NoError(t, replayer.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{
			OriginalExecution: workflow.Execution{ID: string(id), RunID: "replay"},
		}), file)
	}
	require.InDelta(t, before, events(), 0, "a replay counts nothing again")
}

// TestNoServiceByName keeps the chat packages free of any one service, because each has a bridge of its
// own.
func TestNoServiceByName(t *testing.T) {
	require.NoError(t, filepath.WalkDir("..", func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		for _, name := range []string{"sla" + "ck", "disc" + "ord"} {
			require.NotContains(t, strings.ToLower(string(data)), name, path)
		}
		return err
	}))
}
