package engine_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	sdklog "go.temporal.io/sdk/log"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// The runbook finds a failed run by one ERROR line naming the failed step.
func TestFailedRunLogsOneErrorLine(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: failed}))
	t.Cleanup(fake.Close)
	var out bytes.Buffer
	suite := newSuite()
	suite.SetLogger(sdklog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&out, nil))))
	env := testutil.WorkflowEnv(suite)
	engine.Register(env, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if _, err := run(t, env, definition(agentStep("review", "go")), nil); err == nil {
		t.Fatal("run succeeded")
	}
	var found []map[string]any
	for raw := range bytes.SplitSeq(bytes.TrimSpace(out.Bytes()), []byte("\n")) {
		var line map[string]any
		if json.Unmarshal(raw, &line) == nil && line["msg"] == "run failed" {
			found = append(found, line)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d run failed lines in %s", len(found), out.String())
	}
	line := found[0]
	if line["level"] != "ERROR" || line["workflow"] != "wf" {
		t.Errorf("fields missing: %v", line)
	}
	if msg, _ := line["error"].(string); !strings.Contains(msg, "step review failed") {
		t.Errorf("error = %q, want it to name the step", msg)
	}
}
