package engine_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestReplayRecordedHistories replays histories recorded from a real run through the
// current workflow code. A failure means a changed workflow can't continue the runs that
// are open now. After a change that means to do that, re-record testdata with
// hack/record-histories.sh. The replayer trusts no response key, so the recorded human tasks
// prove that a replay never checks a signature, and a key rotation can't change one.
func TestReplayRecordedHistories(t *testing.T) {
	files, err := filepath.Glob("testdata/*.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no recorded histories found")
	}
	replayer := newReplayer(t, &engine.Activities{})
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
			if err != nil {
				t.Fatal(err)
			}
			// Child workflow IDs derive from the workflow's own, so it must be the original.
			id, err := os.ReadFile(strings.TrimSuffix(file, ".json") + ".workflowid")
			if err != nil {
				t.Fatal(err)
			}
			err = replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{
				OriginalExecution: workflow.Execution{ID: string(id), RunID: "replay"},
			})
			if err != nil {
				t.Fatalf("recorded history no longer replays: %v", err)
			}
		})
	}
}

// TestReplayRetryBehindTimerAtShortLinger replays the lane history with the linger it was
// recorded with, so the timer that fired with e2's retry buffered ends e2's window. The lane
// must keep e2 and start e3. TestReplayRecordedHistories can't see that decision, because
// with the production linger nothing leaves the window.
func TestReplayRetryBehindTimerAtShortLinger(t *testing.T) {
	got := replayLogged(t, filepath.Join("testdata", "run_lane_retry_behind_timer_v1"), laneBounds(30*time.Second, 5*time.Second))
	for _, want := range []string{"event duplicate run=/t/e2", "run started run=/t/e3", "timer of 5s"} {
		if !slices.Contains(got, want) {
			t.Errorf("replay logged %q, want %q", got, want)
		}
	}
}

// TestAWorkersBoundsReachItsRuns checks that Register passes the bounds to a run.
// TestReplayRetryBehindTimerAtShortLinger checks it for a lane.
func TestAWorkersBoundsReachItsRuns(t *testing.T) {
	b := engine.ProductBounds()
	b.Cancel = 77 * time.Second
	got := replayLogged(t, filepath.Join("testdata", "workflow_run_calls_cancelled_v1"), b)
	if want := "timer of 1m17s"; !slices.Contains(got, want) {
		t.Errorf("replay logged %q, want %q", got, want)
	}
}

// replayLogged replays the history at base and returns each line the workflow logged: the
// message, then run= and by= without the namespace part of their values. A timer that the
// workflow started is a line too.
func replayLogged(t *testing.T, base string, b engine.Bounds) []string {
	t.Helper()
	data, err := os.ReadFile(base + ".json")
	if err != nil {
		t.Fatal(err)
	}
	history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
	if err != nil {
		t.Fatal(err)
	}
	id, err := os.ReadFile(base + ".workflowid")
	if err != nil {
		t.Fatal(err)
	}
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{EnableLoggingInReplay: true, DisableDeadlockDetection: true}) //nolint:forbidigo // Only this replayer logs.
	if err != nil {
		t.Fatal(err)
	}
	engine.Register(replayer, engine.Within(&engine.Activities{}, b), nil)
	logger := &lineLogger{}
	err = replayer.ReplayWorkflowHistoryWithOptions(logger, history, worker.ReplayWorkflowHistoryOptions{
		OriginalExecution: workflow.Execution{ID: string(id), RunID: "replay"},
	})
	if err != nil {
		t.Fatalf("recorded history no longer replays: %v", err)
	}
	return logger.lines
}

type lineLogger struct{ lines []string }

func (l *lineLogger) Debug(msg string, kv ...any) {
	if i := slices.Index(kv, any("Duration")); msg == "NewTimer" {
		l.lines = append(l.lines, fmt.Sprint("timer of ", kv[i+1]))
	}
}
func (l *lineLogger) Info(msg string, kv ...any)  { l.add(msg, kv) }
func (l *lineLogger) Warn(msg string, kv ...any)  { l.add(msg, kv) }
func (l *lineLogger) Error(msg string, kv ...any) { l.add(msg, kv) }

func (l *lineLogger) add(msg string, kv []any) {
	for i := 0; i+1 < len(kv); i += 2 {
		if k := kv[i]; k == "run" || k == "by" {
			v := fmt.Sprint(kv[i+1])
			msg += fmt.Sprintf(" %s=%s", k, v[max(strings.LastIndex(v, "/t/"), 0):])
		}
	}
	l.lines = append(l.lines, msg)
}
