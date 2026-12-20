package engine_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// The repro from #77: two replies of 1.1 MB once put the run's result over Temporal's 2 MB
// limit, and the run retried its last workflow task forever.
func TestAnOversizedReplyFailsTheRunOnTheDevServer(t *testing.T) {
	c := dialTemporal(t)
	queue := "oversize-" + time.Now().Format("150405.000000")
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: strings.Repeat("x", 1100<<10)}))
	t.Cleanup(fake.Close)
	w := worker.New(c.Client, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	id := "run/" + queue
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowRunTimeout: time.Minute},
		engine.RunWorkflowName, engine.RunInput{Definition: definition(agentStep("a", "go"), agentStep("b", "go"))})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(t.Context(), nil); engine.ErrorType(err) != engine.ErrOutputTooLarge {
		t.Fatalf("error = %v, want %s", err, engine.ErrOutputTooLarge)
	}
	for _, e := range c.history(id).Events {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED {
			t.Errorf("a workflow task failed: %v", e.GetWorkflowTaskFailedEventAttributes().GetFailure())
		}
	}
	if n := len(fake.Opens()); n != 1 {
		t.Errorf("%d agent tasks opened, want the run to stop at the first step", n)
	}
}

func TestAnOversizedReplyIsRetried(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: completed, Text: strings.Repeat("x", engine.MaxReplyBytes+1)}}
		}
		return []fakea2a.Stage{{State: completed, Text: "short"}}
	})
	step := agentStep("a", "go")
	step.MaxAttempts = 2
	res, err := run(t, newEnv(t, fake), definition(step), nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Steps["a"].Output["text"] != "short" {
		t.Errorf("output = %v, want the second attempt's reply", res.Steps["a"].Output)
	}
}

func TestAResultOverTheLimitFailsTheRun(t *testing.T) {
	reply := strings.Repeat("x", 200<<10)
	def := definition(forEachStep(5, false, agentStep("review", "PR ${{ item.number }}")))
	t.Run("without external storage", func(t *testing.T) {
		fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: reply}))
		_, err := run(t, newEnv(t, fake), def, prs(10))
		if engine.ErrorType(err) != engine.ErrResultTooLarge {
			t.Fatalf("error = %v, want %s", err, engine.ErrResultTooLarge)
		}
	})
	t.Run("with external storage", func(t *testing.T) {
		fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: strings.Repeat("x", engine.MaxReplyBytes+1)}))
		t.Cleanup(fake.Close)
		env := newSuite().NewTestWorkflowEnvironment()
		engine.Register(env, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}, ExternalStorage: true}, inboxkey.Keys)
		if _, err := run(t, env, def, prs(10)); err != nil {
			t.Fatal(err)
		}
	})
}

// The result keeps a JSON reply's text and not the data parsed from it, which later steps
// still read.
func TestAJSONReplyIsStoredOnce(t *testing.T) {
	reply := fmt.Sprintf(`{"risk": "high", "notes": %q}`, strings.Repeat("n", 100<<10))
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: reply}))
	each := forEachStep(1, false, agentStep("review", "PR ${{ item.number }}"))
	next := agentStep("next", "${{ steps.first.output.data.risk }} ${{ size(steps.first.output.text) }} ${{ steps.each.output.items[0].steps.review.output.data.risk }}")
	res, err := run(t, newEnv(t, fake), definition(agentStep("first", "go"), each, next), prs(1))
	if err != nil {
		t.Fatal(err)
	}
	opens := fake.Opens()
	if got, want := opens[len(opens)-1]["parts"].([]map[string]any)[0]["text"], fmt.Sprintf("high %d high", len(reply)); got != want {
		t.Errorf("the last message is %q, want %q", got, want)
	}
	item := res.Steps["each"].Output["items"].([]any)[0].(map[string]any)["steps"].(map[string]any)["review"].(map[string]any)["output"].(map[string]any)
	for name, out := range map[string]map[string]any{"first": res.Steps["first"].Output, "each review": item} {
		if _, ok := out["data"]; ok || out["text"] != reply {
			t.Errorf("%s keeps %v, want only the text", name, slices.Collect(maps.Keys(out)))
		}
	}
	// Each of the three replies is in the result once, not twice.
	b, _ := json.Marshal(res)
	t.Logf("the result is %d bytes for three %d byte replies", len(b), len(reply))
	if len(b) > 4*len(reply) {
		t.Errorf("the result is %d bytes, want about 3 x %d", len(b), len(reply))
	}
}
