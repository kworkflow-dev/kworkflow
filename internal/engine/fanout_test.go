package engine_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

func forEachStep(concurrency int, keepGoing bool, body ...ir.Step) ir.Step {
	return ir.Step{Name: "each", Kind: ir.KindForEach, MaxAttempts: 1, Timeout: 24 * time.Hour, ForEach: &ir.ForEachStep{
		Items: "${{ input.prs }}", Concurrency: concurrency, Steps: body, ContinueOnFailure: keepGoing,
	}}
}

func parallelStep(keepGoing bool, branches ...[]ir.Step) ir.Step {
	return ir.Step{Name: "checks", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: 24 * time.Hour, Parallel: &ir.ParallelStep{
		Branches: branches, ContinueOnFailure: keepGoing,
	}}
}

// prs is a forEach's items: n pull requests numbered from 0.
func prs(n int) map[string]any {
	items := make([]any, n)
	for i := range items {
		items[i] = map[string]any{"number": i}
	}
	return map[string]any{"prs": items}
}

// byNumber plans each agent task from the pull request number in its "PR <n>" message.
func byNumber(fake *fakea2a.Server, plan func(n int) []fakea2a.Stage) {
	fake.PlanText = func(text string) []fakea2a.Stage {
		var n int
		if _, err := fmt.Sscanf(text, "PR %d", &n); err != nil {
			panic(err)
		}
		return plan(n)
	}
}

// items reads a forEach's output from a run's result.
func items(t *testing.T, res *engine.RunResult) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, it := range res.Steps["each"].Output["items"].([]any) {
		out = append(out, it.(map[string]any))
	}
	return out
}

// inner reads one inner step of a forEach item.
func inner(it map[string]any, step string) map[string]any {
	return it["steps"].(map[string]any)[step].(map[string]any)
}

func TestForEachRunsEveryItemWithinItsConcurrency(t *testing.T) {
	fake := fakea2a.New(nil)
	// Later pull requests in each group of five finish sooner, so items end out of order.
	byNumber(fake, func(n int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: working, Polls: 5 - n%5}, {State: completed, Text: fmt.Sprintf("PR %d reviewed", n)}}
	})
	env := newEnv(t, fake)
	fanOuts := growth(t, "kw_steps_total", map[string]string{"step": "each", "kind": "for_each", "status": "succeeded"})
	reviews := growth(t, "kw_steps_total", map[string]string{"step": "review", "kind": "agent", "status": "succeeded"})
	res, err := run(t, env, definition(forEachStep(5, false, agentStep("review", "PR ${{ item.number }}"))), prs(50))
	if err != nil {
		t.Fatal(err)
	}
	if n := fake.MaxOpen(); n != 5 {
		t.Errorf("at most %d sessions were open at once, want 5", n)
	}
	got := items(t, res)
	if len(got) != 50 || len(fake.Opens()) != 50 {
		t.Fatalf("%d items, %d sessions", len(got), len(fake.Opens()))
	}
	for i, it := range got {
		text := inner(it, "review")["output"].(map[string]any)["text"]
		if it["index"] != float64(i) || it["item"].(map[string]any)["number"] != float64(i) || it["status"] != "succeeded" || text != fmt.Sprintf("PR %d reviewed", i) {
			t.Errorf("items[%d] = %v", i, it)
		}
	}
	if fanOuts() != 1 || reviews() != 50 {
		t.Errorf("counted %v forEach steps and %v reviews", fanOuts(), reviews())
	}
}

// failAt7 fails pull request 7's agent task once 3 to 6 have opened theirs, so that none
// of them is cancelled before it starts. 0 to 2 finish at once, and the rest follow the
// given stages.
func failAt7(fake *fakea2a.Server, rest []fakea2a.Stage) {
	var opened atomic.Int32
	byNumber(fake, func(n int) []fakea2a.Stage {
		switch {
		case n < 3:
			return []fakea2a.Stage{{State: completed, Text: "ok"}}
		case n == 7:
			return []fakea2a.Stage{{State: working, Until: func() bool { return opened.Load() >= 4 }}, {State: failed}}
		case n < 7:
			opened.Add(1)
		}
		return rest
	})
}

// An item holds its agent's reply twice, as text and parsed, because many Workflows give all items to
// an agent.
func TestAnItemHasNoReplies(t *testing.T) {
	def := definition(forEachStep(1, false, agentStep("review", "Go.")))
	def.Output = map[string]string{"review": "${{ steps.each.output.items[0].steps.review.output }}"}
	res, err := run(t, newEnv(t, okAgent()), def, prs(1))
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(maps.Keys(res.Output["review"].(map[string]any))); !slices.Equal(got, []string{"contextId", "data", "taskId", "text"}) {
		t.Errorf("an item's agent output has %v", got)
	}
}

func TestForEachFailureCancelsTheOtherItems(t *testing.T) {
	fake := fakea2a.New(nil)
	failAt7(fake, []fakea2a.Stage{{State: working}})
	env := newEnv(t, fake)
	canceled := growth(t, "kw_steps_total", map[string]string{"step": "review", "status": "canceled"})
	_, err := run(t, env, definition(forEachStep(5, false, agentStep("review", "PR ${{ item.number }}"))), prs(10))
	if engine.ErrorType(err) != engine.ErrAgentFailed || !strings.Contains(err.Error(), "/s/each/7/s/review/a1") {
		t.Fatalf("error = %v, want item 7's agent failure", err)
	}
	if n := len(fake.Opens()); n != 8 {
		t.Errorf("%d sessions opened, want 8: the queued items must never start", n)
	}
	// Item 7's own task, and the four running beside it.
	if cancels := fake.Cancels(); len(cancels) != 5 {
		t.Errorf("cancels = %v", cancels)
	}
	// Only the four running beside item 7 had started a step to cancel.
	if n := canceled(); n != 4 {
		t.Errorf("%v review steps counted as cancelled, want 4: the queued items must start nothing", n)
	}
}

func TestForEachContinuesPastAFailedItem(t *testing.T) {
	fake := fakea2a.New(nil)
	failAt7(fake, []fakea2a.Stage{{State: working, Polls: 2}, {State: completed, Text: "ok"}})
	env := newEnv(t, fake)
	def := definition(forEachStep(5, true, agentStep("review", "PR ${{ item.number }}"), agentStep("after", "PR ${{ item.number }} again")))
	def.Output = map[string]string{"notReady": "${{ steps.each.output.items.filter(i, i.status != 'succeeded').map(i, i.item.number) }}"}
	res, err := run(t, env, def, prs(10))
	if err != nil {
		t.Fatal(err)
	}
	for i, it := range items(t, res) {
		want := "succeeded"
		if i == 7 {
			want = "failed"
		}
		if it["status"] != want || inner(it, "review")["status"] != want {
			t.Errorf("items[%d] = %v, want %s", i, it, want)
		}
	}
	if after := inner(items(t, res)[7], "after"); after["status"] != "skipped" {
		t.Errorf("the step after item 7's failure = %v, want skipped", after)
	}
	if notReady := res.Output["notReady"].([]any); len(notReady) != 1 || notReady[0] != float64(7) {
		t.Errorf("notReady = %v", notReady)
	}
}

// The run's result is stored as JSON, so a list nobody is waiting on must read [].
func TestForEachOutputListIsEmptyWhenEveryItemSucceeds(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	def := definition(forEachStep(5, true, agentStep("review", "PR ${{ item.number }}")))
	def.Output = map[string]string{"notReady": "${{ steps.each.output.items.filter(i, i.status != 'succeeded').map(i, i.item.number) }}"}
	res, err := run(t, env, def, prs(3))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := json.Marshal(res.Output); string(got) != `{"notReady":[]}` {
		t.Errorf("output = %s", got)
	}
}

func TestForEachRefusesMoreItemsThanItsCap(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed}))
	env := newEnv(t, fake)
	largest := 0
	env.SetOnLocalActivityCompletedListener(func(_ *activity.Info, result converter.EncodedValue, _ error) {
		var v any
		if result != nil && result.Get(&v) == nil {
			data, _ := json.Marshal(v)
			largest = max(largest, len(data))
		}
	})
	_, err := run(t, env, definition(forEachStep(5, true, agentStep("review", "PR ${{ item.number }}"))), prs(ir.MaxItems+1))
	if engine.ErrorType(err) != engine.ErrTooManyItems {
		t.Fatalf("error = %v", err)
	}
	if len(fake.Opens()) != 0 {
		t.Error("no item may start")
	}
	// The list is several KB, and the run's history must not keep a list it refused.
	if largest > 512 {
		t.Errorf("the run recorded a %d-byte local activity result", largest)
	}
}

func TestForEachOfNothingSucceeds(t *testing.T) {
	env := newEnv(t, nil)
	res, err := run(t, env, definition(forEachStep(5, false, approvalStep(false))), prs(0))
	if err != nil {
		t.Fatal(err)
	}
	if each := res.Steps["each"]; each.Status != engine.StatusSucceeded || len(items(t, res)) != 0 {
		t.Errorf("each = %+v", each)
	}
}

func TestForEachItemsMustBeAList(t *testing.T) {
	env := newEnv(t, nil)
	_, err := run(t, env, definition(forEachStep(5, false, approvalStep(false))), map[string]any{"prs": "not a list"})
	if engine.ErrorType(err) != engine.ErrExpression || !strings.Contains(err.Error(), "not a list") {
		t.Fatalf("error = %v", err)
	}
}

// Each item's agent question and approval is its own human task, and says which item it
// is for, so the inbox can show it.
func TestForEachHumanTasksNameTheirItem(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}, fakea2a.Stage{State: completed, Text: "done"}))
	env := newEnv(t, fake)
	var mu sync.Mutex
	tasks := map[string]engine.TaskInput{}
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		mu.Lock()
		defer mu.Unlock()
		tasks[workflow.GetInfo(ctx).WorkflowExecution.ID] = in
		return &engine.Decision{Responder: "alice", Approved: true, Answers: [][]string{{"A"}}}, nil
	})
	ok := approvalStep(false)
	ok.Approval.Title = "Merge PR ${{ item.number }}?"
	if _, err := run(t, env, definition(forEachStep(2, false, agentStep("review", "PR ${{ item.number }}"), ok)), prs(3)); err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 6 {
		t.Fatalf("tasks = %v", tasks)
	}
	for id, m := range tasks {
		// An ID goes on <run>/s/each/<index>/s/<step>/...
		var i int
		var step string
		if _, err := fmt.Sscanf(strings.ReplaceAll(strings.SplitN(id, "/s/each/", 2)[1], "/", " "), "%d s %s", &i, &step); err != nil {
			t.Fatalf("task ID %q: %v", id, err)
		}
		if m.Item == nil || *m.Item != i || m.Step != step {
			t.Errorf("task %s has input %+v", id, m)
		}
		if step == "ok" && m.Title != fmt.Sprintf("Merge PR %d?", i) {
			t.Errorf("task %s has title %q", id, m.Title)
		}
	}
}

func TestParallelFailureCancelsTheOtherBranches(t *testing.T) {
	fake := fakea2a.New(nil)
	byNumber(fake, func(n int) []fakea2a.Stage {
		if n == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: working}}
	})
	env := newEnv(t, fake)
	canceled := growth(t, "kw_steps_total", map[string]string{"step": "slow", "status": "canceled"})
	def := definition(parallelStep(false, []ir.Step{agentStep("slow", "PR 0")}, []ir.Step{agentStep("broken", "PR 1")}))
	_, err := run(t, env, def, nil)
	if engine.ErrorType(err) != engine.ErrAgentFailed || !strings.Contains(err.Error(), "step broken failed") {
		t.Fatalf("error = %v", err)
	}
	if len(fake.Cancels()) != 2 || canceled() != 1 {
		t.Errorf("cancels = %v, slow canceled %v times: want the running sibling cancelled", fake.Cancels(), canceled())
	}
}

// kagent can create a task and still be answering when the step is cancelled. The step must
// wait for that answer and cancel the task, or the agent runs on with nobody watching.
func TestCancelDuringOpeningCancelsTheTask(t *testing.T) {
	fake := fakea2a.New(nil)
	byNumber(fake, func(n int) []fakea2a.Stage {
		if n == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: working}}
	})
	slowCanceled := make(chan struct{})
	slowOpened := make(chan struct{})
	gateway := fake.Config.Handler
	fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		// broken's task fails at once, so hold its opening until slow's task exists.
		if bytes.Contains(body, []byte("PR 1")) {
			<-slowOpened
		}
		if !bytes.Contains(body, []byte("PR 0")) {
			gateway.ServeHTTP(w, r)
			return
		}
		rec := httptest.NewRecorder()
		gateway.ServeHTTP(rec, r)
		close(slowOpened)
		<-slowCanceled
		maps.Copy(w.Header(), rec.Header())
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	})
	env := newEnv(t, fake)
	env.SetOnChildWorkflowCanceledListener(func(info *workflow.Info) {
		if strings.Contains(info.WorkflowExecution.ID, "/s/slow/") {
			close(slowCanceled)
		}
	})
	def := definition(parallelStep(false, []ir.Step{agentStep("slow", "PR 0")}, []ir.Step{agentStep("broken", "PR 1")}))
	if _, err := run(t, env, def, nil); engine.ErrorType(err) != engine.ErrAgentFailed {
		t.Fatalf("error = %v", err)
	}
	if cancels := fake.Cancels(); len(cancels) != 2 {
		t.Errorf("cancels = %v: want the task opened during cancellation cancelled too", cancels)
	}
}

func TestParallelContinuesPastAFailedBranch(t *testing.T) {
	fake := fakea2a.New(nil)
	byNumber(fake, func(n int) []fakea2a.Stage {
		if n == 1 {
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: working, Polls: 2}, {State: completed, Text: "fine"}}
	})
	env := newEnv(t, fake)
	def := definition(
		parallelStep(true, []ir.Step{agentStep("security", "PR 0")}, []ir.Step{agentStep("docs", "PR 1"), agentStep("docsSignoff", "PR 2")}),
		agentStep("merge", "PR 3 ${{ steps.security.output.text }} ${{ steps.docs.status }} ${{ steps.docsSignoff.status }}"),
	)
	res, err := run(t, env, def, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]engine.StepStatus{"checks": "succeeded", "security": "succeeded", "docs": "failed", "docsSignoff": "skipped", "merge": "succeeded"}
	for name, status := range want {
		if res.Steps[name].Status != status {
			t.Errorf("%s = %+v, want %s", name, res.Steps[name], status)
		}
	}
	if text := fake.Opens()[2]["parts"].([]map[string]any)[0]["text"]; text != "PR 3 fine failed skipped" {
		t.Errorf("the step after the parallel read %q", text)
	}
}

func TestASkippedParallelSkipsItsSteps(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	checks := parallelStep(false, []ir.Step{agentStep("security", "PR 0")}, []ir.Step{agentStep("docs", "PR 1")})
	checks.If = "input.v == 'never'"
	def := definition(checks, agentStep("merge", "PR 2 ${{ steps.security.status }}"))
	res, err := run(t, env, def, map[string]any{"v": "1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"checks", "security", "docs"} {
		if res.Steps[name].Status != engine.StatusSkipped {
			t.Errorf("%s = %+v", name, res.Steps[name])
		}
	}
	if opens := fake.Opens(); len(opens) != 1 || opens[0]["parts"].([]map[string]any)[0]["text"] != "PR 2 skipped" {
		t.Errorf("opens = %v", opens)
	}
}

func TestAFanOutTimeoutCancelsEverythingInside(t *testing.T) {
	for _, keepGoing := range []bool{false, true} {
		for _, step := range []ir.Step{
			parallelStep(keepGoing, []ir.Step{agentStep("security", "PR 0")}, []ir.Step{agentStep("docs", "PR 1")}),
			forEachStep(2, keepGoing, agentStep("review", "PR ${{ item.number }}")),
		} {
			t.Run(fmt.Sprintf("%s, continue %v", step.Kind, keepGoing), func(t *testing.T) {
				fake := fakea2a.New(always(fakea2a.Stage{State: working}))
				env := newEnv(t, fake)
				timedOut := growth(t, "kw_steps_total", map[string]string{"step": step.Name, "kind": string(step.Kind), "status": "timed_out"})
				canceled := growth(t, "kw_steps_total", map[string]string{"kind": "agent", "status": "canceled"})
				step.Timeout = 30 * time.Second
				_, err := run(t, env, definition(step), prs(2))
				if keepGoing && err != nil || !keepGoing && engine.ErrorType(err) != engine.ErrTimedOut {
					t.Fatalf("error = %v", err)
				}
				if len(fake.Cancels()) != 2 {
					t.Errorf("cancels = %v", fake.Cancels())
				}
				if timedOut() != 1 {
					t.Error("the fan-out did not count as timed out")
				}
				if canceled() != 2 {
					t.Errorf("%v agent steps cancelled, want 2: the fan-out must wait for its steps to end", canceled())
				}
			})
		}
	}
}

// wantItems checks each item's status, then its steps' in body order, as "item: step step".
func wantItems(t *testing.T, res *engine.RunResult, steps []string, want ...string) {
	t.Helper()
	if got := res.Steps["each"].Status; got != engine.StatusTimedOut {
		t.Errorf("each = %s, want timed_out", got)
	}
	var got []string
	for _, it := range items(t, res) {
		line := it["status"].(string) + ":"
		for _, s := range steps {
			line += " " + inner(it, s)["status"].(string)
		}
		got = append(got, line)
	}
	if !slices.Equal(got, want) {
		t.Errorf("items = %q, want %q", got, want)
	}
}

func TestAForEachThatTimesOutKeepsItsItems(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		switch text {
		case "PR 1":
			return []fakea2a.Stage{{State: failed}}
		case "PR 2 again", "PR 3":
			return []fakea2a.Stage{{State: working}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}
	each := forEachStep(2, true, agentStep("review", "PR ${{ item.number }}"), agentStep("after", "PR ${{ item.number }} again"))
	each.Timeout = 30 * time.Second
	def := definition(each, agentStep("report", "${{ steps.each.status }} ${{ steps.each.output.items.map(i, i.status) }}"))
	def.Output = map[string]string{"open": "${{ steps.each.output.items.filter(i, i.status != 'succeeded').map(i, i.item.number) }}"}
	res, err := run(t, newEnv(t, fake), def, prs(6))
	if err != nil {
		t.Fatal(err)
	}
	wantItems(t, res, []string{"review", "after"},
		"succeeded: succeeded succeeded",
		"failed: failed skipped",
		"timed_out: succeeded timed_out",
		"timed_out: timed_out skipped",
		"skipped: skipped skipped",
		"skipped: skipped skipped",
	)
	if text := inner(items(t, res)[2], "review")["output"].(map[string]any)["text"]; text != "ok" {
		t.Errorf("item 2's finished review has text %v", text)
	}
	opens := fake.Opens()
	if text := opens[len(opens)-1]["parts"].([]map[string]any)[0]["text"]; text != `timed_out ["succeeded","failed","timed_out","timed_out","skipped","skipped"]` {
		t.Errorf("the step after the forEach read %q", text)
	}
	if open := res.Output["open"].([]any); len(open) != 5 {
		t.Errorf("open = %v, want every item but 0", open)
	}
	for i := range opens {
		if fake.TaskState(fmt.Sprintf("task-%d", i)) == working {
			t.Errorf("kagent task %d still runs", i)
		}
	}
}

// Every item ends while the forEach stops: 0 with a reply, and 1 with a failure.
func TestAnItemThatEndsAsItsForEachTimesOutKeepsItsResult(t *testing.T) {
	env := newEnv(t, nil)
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		if err := workflow.Sleep(dctx, 2*time.Minute); err != nil {
			return nil, err
		}
		if *in.Item == 1 {
			return nil, temporal.NewNonRetryableApplicationError("no", engine.ErrAgentFailed, nil)
		}
		return &engine.AgentStepResult{Text: "late"}, nil
	})
	each := forEachStep(2, true, agentStep("review", "PR ${{ item.number }}"))
	each.Timeout = 30 * time.Second
	res, err := run(t, env, definition(each), prs(2))
	if err != nil {
		t.Fatal(err)
	}
	wantItems(t, res, []string{"review"}, "succeeded: succeeded", "failed: failed")
}

// Item 0's approval and item 1's question are open when the forEach times out. An operator
// cancelled item 2's approval before that, so it failed.
func TestAForEachThatTimesOutClosesItsHumanTasks(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}))
	env := newEnv(t, fake)
	var closed []string
	env.SetOnChildWorkflowCanceledListener(func(info *workflow.Info) {
		if info.WorkflowType.Name == engine.HumanTaskWorkflowName {
			closed = append(closed, info.WorkflowExecution.ID)
		}
	})
	env.RegisterDelayedCallback(func() {
		env.CancelWorkflowByID("default-test-workflow-id/s/each/2/s/ok/h", "")
	}, 10*time.Second)
	ask := agentStep("ask", "PR ${{ item.number }}")
	ask.If = "index == 1"
	ok := approvalStep(false)
	ok.Approval.Title = "Merge PR ${{ item.number }}?"
	each := forEachStep(3, true, ask, ok)
	each.Timeout = 30 * time.Second
	res, err := run(t, env, definition(each), prs(3))
	if err != nil {
		t.Fatal(err)
	}
	wantItems(t, res, []string{"ask", "ok"}, "timed_out: skipped timed_out", "timed_out: timed_out skipped", "failed: skipped canceled")
	if len(closed) != 3 {
		t.Errorf("cancelled tasks = %v, want all three", closed)
	}
	if fake.TaskState("task-0") == working || len(fake.Cancels()) != 1 {
		t.Errorf("the asking agent's kagent task is %s, cancels %v", fake.TaskState("task-0"), fake.Cancels())
	}
}

// The forEach times out at 30s while item 1, which takes 2 minutes, is still running.
func TestAFailureAsAForEachTimesOut(t *testing.T) {
	big := strings.Repeat("x", 800<<10)
	for _, tt := range []struct {
		name      string
		keepGoing bool
		fails     bool
		want      string
		status    string
	}{
		{"an item passes the size limit while the step stops", true, false, engine.ErrResultTooLarge, "failed"},
		{"an item failed before the timeout under onFailure fail", false, true, engine.ErrTimedOut, "timed_out"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, nil)
			env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
				dctx, _ := workflow.NewDisconnectedContext(ctx)
				if *in.Item == 0 {
					if tt.fails {
						// Let the other item start. The failure cancels one that hasn't, and the step ends early.
						if err := workflow.Sleep(ctx, time.Second); err != nil {
							return nil, err
						}
						return nil, temporal.NewNonRetryableApplicationError("no", engine.ErrAgentFailed, nil)
					}
					return &engine.AgentStepResult{Text: big}, nil
				}
				return &engine.AgentStepResult{Text: big}, workflow.Sleep(dctx, 2*time.Minute)
			})
			ended := growth(t, "kw_steps_total", map[string]string{"step": "each", "status": tt.status})
			each := forEachStep(2, tt.keepGoing, agentStep("review", "PR ${{ item.number }}"))
			each.Timeout = 30 * time.Second
			_, err := run(t, env, definition(each), prs(2))
			if engine.ErrorType(err) != tt.want || ended() != 1 {
				t.Errorf("the run ended with %v and %v forEach steps counted as %s, want %s and 1", err, ended(), tt.status, tt.want)
			}
		})
	}
}

func TestAParallelThatTimesOutKeepsItsSteps(t *testing.T) {
	fake := fakea2a.New(nil)
	byNumber(fake, func(n int) []fakea2a.Stage {
		if n == 1 {
			return []fakea2a.Stage{{State: working}}
		}
		return []fakea2a.Stage{{State: completed, Text: "fine"}}
	})
	checks := parallelStep(true, []ir.Step{agentStep("security", "PR 0")}, []ir.Step{agentStep("docs", "PR 1"), agentStep("docsSignoff", "PR 2")})
	checks.Timeout = 30 * time.Second
	res, err := run(t, newEnv(t, fake), definition(checks, agentStep("merge", "PR 3 ${{ steps.security.output.text }}")), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]engine.StepStatus{"checks": "timed_out", "security": "succeeded", "docs": "timed_out", "docsSignoff": "skipped", "merge": "succeeded"}
	for name, status := range want {
		if res.Steps[name].Status != status {
			t.Errorf("%s = %+v, want %s", name, res.Steps[name], status)
		}
	}
}

func TestCancellingARunCancelsItsFanOut(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: working}))
	env := newEnv(t, fake)
	env.RegisterDelayedCallback(env.CancelWorkflow, 20*time.Second)
	canceled := growth(t, "kw_steps_total", map[string]string{"step": "review", "status": "canceled"})
	_, err := run(t, env, definition(forEachStep(2, false, agentStep("review", "PR ${{ item.number }}"))), prs(4))
	if !temporal.IsCanceledError(err) {
		t.Errorf("error = %v, want cancellation", err)
	}
	if len(fake.Opens()) != 2 || len(fake.Cancels()) != 2 || canceled() != 2 {
		t.Errorf("opens %d, cancels %v, %v review steps cancelled: the two queued items must start nothing", len(fake.Opens()), fake.Cancels(), canceled())
	}
}

// An operator can cancel one item's human task from the Temporal UI. The run did not
// cancel it, so it fails the item and, without onFailure: continue, the forEach.
func TestAnItemCancelledFromOutsideFails(t *testing.T) {
	for _, keepGoing := range []bool{false, true} {
		t.Run(fmt.Sprintf("continue %v", keepGoing), func(t *testing.T) {
			env := newEnv(t, nil)
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
				if *in.Item == 1 {
					return nil, temporal.NewCanceledError()
				}
				return &engine.Decision{Responder: "alice", Approved: true}, workflow.Sleep(ctx, time.Minute)
			})
			ok := approvalStep(false)
			ok.Approval.Title = "Merge PR ${{ item.number }}?"
			res, err := run(t, env, definition(forEachStep(5, keepGoing, ok)), prs(3))
			if !keepGoing {
				if err == nil || temporal.IsCanceledError(err) {
					t.Fatalf("error = %v, want the forEach to fail", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range []string{"succeeded", "failed", "succeeded"} {
				if got := items(t, res)[i]["status"]; got != want {
					t.Errorf("item %d = %v, want %s", i, got, want)
				}
			}
			if got := inner(items(t, res)[1], "ok")["status"]; got != "canceled" {
				t.Errorf("item 1's step = %v, want canceled", got)
			}
		})
	}
}
