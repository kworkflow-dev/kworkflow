package engine_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

func TestAuditLineIsOneObjectWithTemporalTags(t *testing.T) {
	var out bytes.Buffer
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(sdklog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&out, nil))))
	env := suite.NewTestActivityEnvironment()
	a := &engine.Activities{}
	env.RegisterActivity(a)
	in := engine.TaskInput{Namespace: "n", Workflow: "w", Step: "s", Kind: engine.KindApproval}
	if _, err := env.ExecuteActivity(a.Audit, in, engine.Decision{Responder: "alice", Replied: true}); err != nil {
		t.Fatal(err)
	}
	for raw := range bytes.SplitSeq(bytes.TrimSpace(out.Bytes()), []byte("\n")) {
		var line map[string]any
		if err := json.Unmarshal(raw, &line); err != nil {
			t.Fatalf("not one JSON object: %s", raw)
		}
		if line["msg"] != "human task decided" {
			continue
		}
		if line["audit"] != true || line["responder"] != "alice" || line["workflow"] != "w" || line["replied"] != true || line["approved"] != false {
			t.Errorf("audit fields missing: %s", raw)
		}
		if id, _ := line["WorkflowID"].(string); id == "" {
			t.Errorf("no Temporal WorkflowID tag: %s", raw)
		}
		return
	}
	t.Fatalf("no audit line in %s", out.String())
}
