package engine_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// Each value too large for history fails its step or run with a named error in the
// workflow task that made it. Before, the task failed and Temporal retried it forever.
func TestOversizedValuesFailWithinOneWorkflowTask(t *testing.T) {
	reply := strings.Repeat("x", 250<<10)
	output := definition(agentStep("a", "go"))
	output.Output = map[string]string{"o": strings.Repeat("${{ steps.a.output.text }}", 9)}
	items := prs(200)
	for _, it := range items["prs"].([]any) {
		it.(map[string]any)["body"] = strings.Repeat("b", 8<<10)
	}
	for _, tc := range []struct {
		name  string
		reply fakea2a.Stage
		def   ir.Definition
		input map[string]any
		want  string
		opens int
	}{{
		// The repro from #77: two replies of 1.1 MB put the run's result over 2 MB.
		name:  "a reply over the cap",
		reply: fakea2a.Stage{State: completed, Text: strings.Repeat("x", 1100<<10)},
		def:   definition(agentStep("a", "go"), agentStep("b", "go")),
		want:  engine.ErrOutputTooLarge,
		opens: 1,
	}, {
		name:  "a message that templates a reply nine times",
		reply: fakea2a.Stage{State: completed, Text: reply},
		def:   definition(agentStep("a", "go"), agentStep("b", strings.Repeat("${{ steps.a.output.text }}", 9))),
		want:  engine.ErrInputTooLarge,
		opens: 1,
	}, {
		name:  "an output that templates a reply nine times",
		reply: fakea2a.Stage{State: completed, Text: reply},
		def:   output,
		want:  engine.ErrResultTooLarge,
		opens: 1,
	}, {
		name:  "a request for input over the cap",
		reply: fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r", strings.Repeat("q", 3<<20), "A")},
		def:   definition(agentStep("a", "go")),
		want:  engine.ErrOutputTooLarge,
		opens: 1,
	}, {
		name:  "forEach items over the limit",
		reply: fakea2a.Stage{State: completed, Text: "ok"},
		def:   definition(forEachStep(5, false, agentStep("review", "PR ${{ item.number }}"))),
		input: items,
		want:  engine.ErrInputTooLarge,
		opens: 0,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			c := dialTemporal(t)
			queue := "oversize-" + uuid.NewString()
			fake := fakea2a.New(always(tc.reply))
			t.Cleanup(fake.Close)
			w := worker.New(c.Client, queue, worker.Options{})
			engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}}, inboxkey.Keys)
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			defer w.Stop()
			id := "run/" + queue
			run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowRunTimeout: time.Minute},
				engine.RunWorkflowName, engine.RunInput{Definition: tc.def, Input: tc.input})
			if err != nil {
				t.Fatal(err)
			}
			if err := run.Get(t.Context(), nil); engine.ErrorType(err) != tc.want {
				t.Fatalf("error = %v, want %s", err, tc.want)
			}
			for _, e := range c.history(id).Events {
				if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED {
					t.Errorf("a workflow task failed: %v", e.GetWorkflowTaskFailedEventAttributes().GetFailure())
				}
			}
			if n := len(fake.Opens()); n != tc.opens {
				t.Errorf("%d agent tasks opened, want %d", n, tc.opens)
			}
		})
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

// The run fails at the item that takes its results over the limit, even under
// continueOnFailure, and starts no further item.
func TestAResultFailsAsSoonAsItPassesTheLimit(t *testing.T) {
	reply := strings.Repeat("x", 200<<10)
	def := definition(forEachStep(1, true, agentStep("review", "PR ${{ item.number }}")))
	t.Run("without external storage", func(t *testing.T) {
		fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: reply}))
		_, err := run(t, newEnv(t, fake), def, prs(10))
		if engine.ErrorType(err) != engine.ErrResultTooLarge {
			t.Fatalf("error = %v, want %s", err, engine.ErrResultTooLarge)
		}
		// Seven replies of 200 KiB fit in 1.5 MiB, and the eighth doesn't.
		if n := len(fake.Opens()); n != 8 {
			t.Errorf("%d items ran, want 8", n)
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

// The item that never started holds 1.4 MiB, so the first reply after the forEach passes the
// limit, and no later step runs.
func TestAnItemThatNeverStartedCountsTowardTheLimit(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		if text == "review" {
			return []fakea2a.Stage{{State: working}}
		}
		return []fakea2a.Stage{{State: completed, Text: strings.Repeat("x", 200<<10)}}
	}
	each := forEachStep(1, true, agentStep("review", "review"))
	each.Timeout = 30 * time.Second
	_, err := run(t, newEnv(t, fake), definition(each, agentStep("a", "a"), agentStep("b", "b")), map[string]any{"prs": []any{0, strings.Repeat("x", 1400<<10)}})
	if engine.ErrorType(err) != engine.ErrResultTooLarge {
		t.Fatalf("error = %v, want %s", err, engine.ErrResultTooLarge)
	}
	if n := len(fake.Opens()); n != 2 {
		t.Errorf("%d agent tasks opened, want 2: item 0's and a's", n)
	}
}

// Items 0 and 1 hold 400 KiB each, and the later replies 200 KiB each, so the run fits in the
// limit only when the finished item and the timed-out one each count once.
func TestATimedOutForEachCountsEachItemOnce(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		switch text {
		case "review 0":
			return []fakea2a.Stage{{State: completed, Text: "ok"}}
		case "review 1":
			return []fakea2a.Stage{{State: working}}
		}
		return []fakea2a.Stage{{State: completed, Text: strings.Repeat("x", 200<<10)}}
	}
	each := forEachStep(1, true, agentStep("review", "review ${{ index }}"))
	each.Timeout = 30 * time.Second
	value := strings.Repeat("x", 400<<10)
	res, err := run(t, newEnv(t, fake), definition(each, agentStep("a", "a"), agentStep("b", "b")), map[string]any{"prs": []any{value, value}})
	if err != nil {
		t.Fatal(err)
	}
	wantItems(t, res, []string{"review"}, "succeeded: succeeded", "timed_out: timed_out")
}

// A stage that runs again replaces its last visit's result, so the visits don't add up.
func TestARevisitedStageCountsOnce(t *testing.T) {
	a := agentStep("a", "go")
	def := graph("a", stage(a, 10, when("steps.a.visits < 10", "a"), to(ir.End)))
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: strings.Repeat("x", 250<<10)}))
	if _, err := run(t, newEnv(t, fake), def, nil); err != nil {
		t.Fatal(err)
	}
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

// A stage revisit counts only this visit's results against the limit. Visit 1 of P keeps a
// at 10 KiB and b1..b6 at 220 KiB each. In visit 2, a ends first at 250 KiB and the bs end
// later with "ok", so the result is about 250 KiB. Counting the bs' sizes from visit 1 as
// well would pass the 1.5 MiB limit when a ends.
func TestARevisitCountsOnlyThisVisitsResults(t *testing.T) {
	for name, bigFirstVisit := range map[string]bool{"small first visit": false, "large first visit": true} {
		t.Run(name, func(t *testing.T) {
			var polls atomic.Int32
			fake := fakea2a.New(nil)
			fake.PlanText = func(text string) []fakea2a.Stage {
				switch {
				case strings.HasPrefix(text, "v1 b") && bigFirstVisit:
					return []fakea2a.Stage{{State: completed, Text: strings.Repeat("x", 220<<10)}}
				case text == "v1 a" && bigFirstVisit:
					return []fakea2a.Stage{{State: completed, Text: strings.Repeat("x", 10<<10)}}
				case text == "v2 a":
					return []fakea2a.Stage{{State: completed, Text: strings.Repeat("x", 250<<10)}}
				case strings.HasPrefix(text, "v2 b"):
					return []fakea2a.Stage{{State: working, Until: func() bool { return polls.Add(1) > 30 }}, {State: completed, Text: "ok"}}
				}
				return []fakea2a.Stage{{State: completed, Text: "ok"}}
			}
			branches := [][]ir.Step{{agentStep("a", "v${{ steps.P.visits }} a")}}
			for i := 1; i <= 6; i++ {
				b := fmt.Sprintf("b%d", i)
				branches = append(branches, []ir.Step{agentStep(b, "v${{ steps.P.visits }} "+b)})
			}
			def := graph("P", stage(named("P", parallelStep(false, branches...)), 3, when("steps.P.visits < 2", "P"), to(ir.End)))
			res, err := run(t, newEnv(t, fake), def, nil)
			if err != nil {
				t.Fatalf("the revisit failed: %v", err)
			}
			if got := len(res.Steps["a"].Output["text"].(string)); res.Steps["P"].Visits != 2 || got != 250<<10 {
				t.Errorf("visits %d, a's text %d bytes, want 2 visits and %d bytes", res.Steps["P"].Visits, got, 250<<10)
			}
		})
	}
}

// The long messages take 2.9 MB and the short ones 2.8 MB, and a request holds 4 MiB.
func TestAForEachsMessagesFitInARequest(t *testing.T) {
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} })
	l.worker()
	in := prs(50)
	in["long"], in["short"] = strings.Repeat("l", 490_000), strings.Repeat("s", 30_000)
	l.result(l.start(definition(forEachStep(50, false, agentStep("review", "PR ${{ item.number }}: ${{ index < 3 ? input.long : input.short }}"))), in))
	if n := len(l.fake.Opens()); n != 50 {
		t.Errorf("%d agent tasks opened, want 50", n)
	}
}

// The worker is down when the items' waits for the next attempt end, so all 20 start again at once,
// with 6 MB of messages.
func TestRetriesOfLongMessagesFitInARequest(t *testing.T) {
	t.Parallel()
	const n = 20
	l := newCallLab(t, nil)
	var opened atomic.Int32
	l.fake.PlanText = func(string) []fakea2a.Stage {
		if opened.Add(1) <= n {
			return []fakea2a.Stage{{State: failed, Message: "down"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}
	stop := l.worker()
	in := prs(n)
	in["pad"] = strings.Repeat("p", 300_000)
	run := l.start(definition(forEachStep(n, false, tried(2, agentStep("review", "PR ${{ item.number }} ${{ input.pad }}")))), in)
	eventually(t, "every first attempt has failed", func() bool {
		d, err := l.DescribeWorkflow(t.Context(), run.GetID(), "")
		return err == nil && opened.Load() == n && len(d.RawResponse.PendingChildren) == 0
	})
	stop()
	time.Sleep(10 * time.Second)
	l.worker()
	l.result(run)
	l.replay(run.GetID())
}

// Each title goes into the render's marker, and into the task's input and memo, 7.5 MB in all.
func TestAForEachsApprovalsFitInARequest(t *testing.T) {
	const n = 50
	l := newCallLab(t, nil)
	l.worker()
	in := prs(n)
	in["v"] = strings.Repeat("p", 50_000)
	run := l.start(definition(forEachStep(n, false, approvalStep(false))), in)
	eventually(t, "every approval waits", func() bool {
		d, err := l.DescribeWorkflow(t.Context(), run.GetID(), "")
		return err == nil && len(d.RawResponse.PendingChildren) == n
	})
	if err := l.CancelWorkflow(t.Context(), run.GetID(), ""); err != nil {
		t.Fatal(err)
	}
	if err := run.Get(t.Context(), nil); !temporal.IsCanceledError(err) {
		t.Errorf("the run ended with %v, want canceled", err)
	}
}
