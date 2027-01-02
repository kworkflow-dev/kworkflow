package engine_test

import (
	"net/http"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// A run that makes a document replays on the current code, and hack/record-histories.sh keeps its history
// in testdata. The coder gets the second version, and the spaces at the ends of lines make none.
func TestADocumentOnTheDevServer(t *testing.T) {
	c := dialTemporal(t)
	queue := "documents-" + time.Now().Format("150405.000000")
	replies := []string{`{"plan": "Step one.\n- a"}`, `{"plan": "Step one. \n- a\n"}`, `{"plan": "Step one.\n- b"}`}
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i < len(replies) {
			return []fakea2a.Stage{reply(replies[i])}
		}
		return []fakea2a.Stage{reply("done")}
	})
	t.Cleanup(fake.Close)
	w := testutil.Worker(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	id := "run/" + queue
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: documented(planText, len(replies))})
	if err != nil {
		t.Fatal(err)
	}
	var res runResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if got, want := messages(fake)[len(replies)], "Code 2: Step one.\n- b"; got != want {
		t.Errorf("the coder got %q, want %q", got, want)
	}
	r := newReplayer(t, &engine.Activities{})
	if err := r.ReplayWorkflowHistoryWithOptions(nil, c.history(id), worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id, RunID: "replay"}}); err != nil {
		t.Fatalf("the run with a document can't replay: %v", err)
	}
	c.record(id, "workflow_run_document_v1")
}
