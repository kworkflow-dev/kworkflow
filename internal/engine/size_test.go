package engine_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// The tests in this file move values of megabytes through one workflow task. They are not parallel, so
// they run alone and don't compete with the parallel tests for CPU, which makes a workflow task over 5 s
// and a local activity past its 2 s. TestLongMessagesAndRepliesFitInAWrite also needs its replies to
// arrive while the messages render.

// Each value too large for history fails its step or run with a named error in the
// workflow task that made it. Before, the task failed and Temporal retried it forever.
func TestOversizedValuesFailWithinOneWorkflowTask(t *testing.T) {
	reply := strings.Repeat("x", 250<<10)
	output := definition(agentStep("a", "go"))
	output.Output = map[string]string{"o": strings.Repeat("${{ steps.a.output.text }}", 9)}
	long := approvalStep(false)
	long.Approval.Title = strings.Repeat("${{ steps.a.output.text }}", 4)
	long.Approval.Body = strings.Repeat("${{ steps.a.output.text }}", 4)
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
		name:  "a title and a body that fit only alone",
		reply: fakea2a.Stage{State: completed, Text: reply},
		def:   definition(agentStep("a", "go"), long),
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
			w := testutil.Worker(c.Client, queue, worker.Options{})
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

func TestExternalStorageTurnsOffTheReplyLimit(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: strings.Repeat("x", engine.MaxReplyBytes+1)}))
	t.Cleanup(fake.Close)
	env := testutil.WorkflowEnv(newSuite())
	engine.Register(env, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, HTTP: http.DefaultClient}, ExternalStorage: true}, inboxkey.Keys)
	if _, err := run(t, env, definition(forEachStep(1, true, agentStep("review", "PR ${{ item.number }}"))), prs(3)); err != nil {
		t.Fatal(err)
	}
}

// The replies come to 3 MiB, more than one payload holds. Then each goes into a message, and the
// messages of the second forEach start together.
func TestAForEachPassesOnLargeOutputs(t *testing.T) {
	const n, size = 30, 100 << 10
	l := newCallLab(t, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: completed, Text: strings.Repeat("r", size)}}
	})
	l.worker()
	fix := forEachStep(n, false, agentStep("fix", "PR ${{ index }}: ${{ steps.each.output.items[index].steps.review.output.text }}"))
	fix.Name = "fixes"
	def := definition(forEachStep(n, false, agentStep("review", "PR ${{ item.number }}")), fix)
	def.Output = map[string]string{"bytes": "${{ steps.each.output.items.map(i, size(i.steps.review.output.text)).sum() }}"}
	res := l.result(l.start(def, prs(n)))
	if res.Output["bytes"] != float64(n*size) || res.Steps["fixes"].Status != engine.StatusSucceeded || len(l.fake.Opens()) != 2*n {
		t.Errorf("the run ended with %+v after %d agent tasks, want %d bytes and %d tasks", res, len(l.fake.Opens()), n*size, 2*n)
	}
}

// slowRenders makes each local activity take a while, so that what ends meanwhile arrives during the
// workflow task and not between two.
type slowRenders struct {
	interceptor.WorkerInterceptorBase
	interceptor.ActivityInboundInterceptorBase
	wait func(ctx context.Context) error
}

func (s *slowRenders) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	return &slowRenders{Next: next, wait: s.wait}
}

func (s *slowRenders) ExecuteActivity(ctx context.Context, in *interceptor.ExecuteActivityInput) (any, error) {
	if activity.GetInfo(ctx).IsLocalActivity {
		if err := s.wait(ctx); err != nil {
			return nil, err
		}
	}
	return s.Next.ExecuteActivity(ctx, in)
}

func slowly(o *worker.Options) {
	o.Interceptors = append(o.Interceptors, &slowRenders{wait: func(context.Context) error {
		time.Sleep(100 * time.Millisecond)
		return nil
	}})
}

// Temporal writes what a workflow task sends together with what arrived during it, and a write holds
// 4 MiB. The replies of the first messages arrive while the next ones render.
func TestLongMessagesAndRepliesFitInAWrite(t *testing.T) {
	const n = 30
	l := newCallLab(t, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: completed, Text: strings.Repeat("r", 100<<10)}}
	})
	l.worker(slowly)
	in := prs(n)
	in["pad"] = strings.Repeat("p", 100<<10)
	l.result(l.start(definition(forEachStep(n, false, agentStep("review", "PR ${{ item.number }} ${{ input.pad }}"))), in))
}

// Each item goes whole into its agent's message, so the list and the messages take 4.2 MiB, and 1.5 MiB of
// events come while the first ones render.
func TestAForEachsItemsAndMessagesFitInAWrite(t *testing.T) {
	const n = 30
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} })
	l.worker(slowly)
	in := prs(n)
	for _, it := range in["prs"].([]any) {
		it.(map[string]any)["body"] = strings.Repeat("b", engine.MaxValueBytes/n-100)
	}
	run := l.start(definition(forEachStep(n, false, agentStep("review", "PR ${{ item.number }} ${{ item.body }}"))), in)
	l.sendEvents(run.GetID())
	l.result(run)
}

// sendEvents sends 1.6 MiB of events to the run id.
func (l *callLab) sendEvents(id string) {
	l.t.Helper()
	for range 8 {
		if err := l.SignalWorkflow(l.t.Context(), id, "", engine.WaitEventSignal, engine.WaitEvent{Events: []engine.ForwardedEvent{{Event: map[string]any{"body": strings.Repeat("e", 200<<10)}}}}); err != nil {
			l.t.Fatal(err)
		}
	}
}

// The render of a 1.45 MiB message fails twice, so it ends in a later workflow task than the one it began
// in, and 1.6 MiB of events come before that.
func TestARenderThatEndsInALaterTaskFitsInAWrite(t *testing.T) {
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} })
	rendering, sent := make(chan struct{}), make(chan struct{})
	var renders atomic.Int32
	l.worker(func(o *worker.Options) {
		o.Interceptors = append(o.Interceptors, &slowRenders{wait: func(context.Context) error {
			switch renders.Add(1) {
			case 2, 3: // The first render is the short one.
				return errors.New("no")
			case 4:
				close(rendering)
				<-sent
			}
			return nil
		}})
	})
	run := l.start(definition(agentStep("review", "PR 1 ${{ input.long }}")), map[string]any{"long": strings.Repeat("l", 1450<<10)})
	<-rendering
	l.sendEvents(run.GetID())
	close(sent)
	l.result(run)
	l.replay(run.GetID())
}

// The values, 1.4 MB in all, are in the list, in their render's marker and in the subscriptions, and 1.6 MiB
// of events come during the render.
func TestTheValuesOfEarlyWaitsFitInAWrite(t *testing.T) {
	const n = 200
	l := newCallLab(t, nil)
	rendering, sent := make(chan struct{}), make(chan struct{})
	var renders atomic.Int32
	l.worker(func(o *worker.Options) {
		o.Interceptors = append(o.Interceptors, &slowRenders{wait: func(context.Context) error {
			if renders.Add(1) == 3 { // The list renders twice before.
				close(rendering)
				<-sent
			}
			return nil
		}})
	})
	in := prs(n)
	for i, it := range in["prs"].([]any) {
		it.(map[string]any)["value"] = fmt.Sprint(i, strings.Repeat("v", 7000))
	}
	run := l.start(definition(forEachStep(n, false, waitStep("${{ item.value }}", ""))), in)
	<-rendering
	l.sendEvents(run.GetID())
	close(sent)
	eventually(t, "every wait has subscribed", func() bool {
		if why := l.terminated(run.GetID()); why != "" {
			t.Fatal(why)
		}
		subscribed := 0
		for _, e := range l.history(run.GetID()).Events {
			if e.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == "Subscribe" {
				subscribed++
			}
		}
		return subscribed == n
	})
	l.replay(run.GetID())
	// A cancel would end the 200 subscriptions one by one, for 20 s.
	if err := l.TerminateWorkflow(t.Context(), run.GetID(), "", "the test is over"); err != nil {
		t.Fatal(err)
	}
}

// The message or the call's input is in the render's marker and in the start of the agent or the run, 2.8 MiB,
// and 1.6 MiB of events come during the render.
func TestAMessageAndEventsFitInAWrite(t *testing.T) {
	for name, tt := range map[string]struct {
		step ir.Step
		// render is the number of the step's first render in the run.
		render int32
	}{
		"agent":             {agentStep("review", "PR 1 ${{ input.long }}"), 1},
		"call in a forEach": {forEachStep(1, false, callStep("change", "child", false, map[string]string{"n": "1", "long": "${{ input.long }}"})), 2},
	} {
		t.Run(name, func(t *testing.T) {
			l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} }, callable("child", leaf(), "wave"))
			rendering, sent := make(chan struct{}), make(chan struct{})
			var renders atomic.Int32
			l.worker(func(o *worker.Options) {
				o.Interceptors = append(o.Interceptors, &slowRenders{wait: func(context.Context) error {
					if renders.Add(1) == tt.render {
						close(rendering)
						<-sent
					}
					return nil
				}})
			})
			in := prs(1)
			in["long"] = strings.Repeat("l", 1450<<10)
			run := l.start(renamed("wave", definition(tt.step)), in)
			<-rendering
			l.sendEvents(run.GetID())
			close(sent)
			l.result(run)
			l.replay(run.GetID())
		})
	}
}

// The render's marker has the title, and the task's input and memo have it too, 4.2 MiB in all.
func TestATitleOverAThirdOfTheLimitFailsTheStep(t *testing.T) {
	l := newCallLab(t, nil)
	l.worker()
	runs := map[string]client.WorkflowRun{}
	for name, def := range map[string]ir.Definition{
		"alone":        definition(approvalStep(false)),
		"in a forEach": definition(forEachStep(1, false, approvalStep(false))),
		"in the body":  definition(withBody()),
	} {
		in := prs(1)
		in["v"] = strings.Repeat("t", 1400<<10)
		runs[name] = l.start(def, in)
	}
	for name, run := range runs {
		t.Run(name, func(t *testing.T) {
			// An approval that opens waits for an hour. Each run has its own time, so a slow one
			// leaves the others theirs.
			ctx, cancel := context.WithTimeout(t.Context(), testutil.Scale(time.Minute))
			defer cancel()
			if err := run.Get(ctx, nil); engine.ErrorType(err) != engine.ErrInputTooLarge {
				t.Errorf("the run ended with %v, want InputTooLarge", err)
			}
		})
	}
}

// The agent's message is in a request twice, 2.9 MiB, and the nine calls' inputs take 1.3 MiB.
func TestALongMessageAndCallsFitInAWrite(t *testing.T) {
	const calls = 9
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} }, callable("child", leaf(), "wave"))
	l.worker()
	branches := [][]ir.Step{{agentStep("review", "PR 1 ${{ input.long }}")}}
	for i := range calls {
		branches = append(branches, []ir.Step{callStep(fmt.Sprint("change", i), "child", false, map[string]string{"n": "1", "pad": "${{ input.pad }}"})})
	}
	in := map[string]any{"long": strings.Repeat("l", 1450<<10), "pad": strings.Repeat("p", 150<<10)}
	l.result(l.start(renamed("wave", definition(parallelStep(false, branches...))), in))
}

// The long messages take 4 MB and the short ones 0.6 MB, and a request holds 4 MiB.
func TestAForEachsMessagesFitInARequest(t *testing.T) {
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} })
	l.worker()
	in := prs(50)
	in["long"], in["short"] = strings.Repeat("l", 200_000), strings.Repeat("s", 7_000)
	l.result(l.start(definition(forEachStep(50, false, agentStep("review", "PR ${{ item.number }}: ${{ index % 5 == 0 ? input.long : input.short }}"))), in))
	if n := len(l.fake.Opens()); n != 50 {
		t.Errorf("%d agent tasks opened, want 50", n)
	}
}

// Two messages of 1100 KiB are in a request twice each, 4.3 MiB, and a request holds 4 MiB.
func TestTwoLargeMessagesFitInARequest(t *testing.T) {
	for name, step := range map[string]ir.Step{
		"forEach":  forEachStep(2, false, agentStep("review", "PR ${{ item.number }} ${{ input.big }}")),
		"parallel": parallelStep(false, []ir.Step{agentStep("first", "PR 0 ${{ input.big }}")}, []ir.Step{agentStep("second", "PR 1 ${{ input.big }}")}),
	} {
		t.Run(name, func(t *testing.T) {
			l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} })
			l.worker()
			in := prs(2)
			in["big"] = strings.Repeat("b", 1100<<10)
			l.result(l.start(definition(step), in))
			if n := len(l.fake.Opens()); n != 2 {
				t.Errorf("%d agent tasks opened, want 2", n)
			}
		})
	}
}

// firstFails plans the first attempt at each "PR <number> ..." message to fail and the later ones to
// succeed. Attempts of different items overlap, so a count of all attempts can't tell the first one
// of an item from the second one of another.
type firstFails struct {
	mu    sync.Mutex
	tries map[string]int
}

func (f *firstFails) plan(text string) []fakea2a.Stage {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tries == nil {
		f.tries = map[string]int{}
	}
	item := strings.Fields(text)[1]
	f.tries[item]++
	if f.tries[item] == 1 {
		return []fakea2a.Stage{{State: failed, Message: "down"}}
	}
	return []fakea2a.Stage{{State: completed, Text: "ok"}}
}

// started is how many items had a first attempt, and attempts how many attempts started.
func (f *firstFails) started() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tries)
}

func (f *firstFails) attempts() (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, tries := range f.tries {
		n += tries
	}
	return n
}

// The worker is down when the items' waits for the next attempt end, so the items start again at
// once, with 5.4 MB of messages. A request holds 1.9 MiB and three messages take 2.7 MB, so three
// items are enough. The wait is about 9.5 s, so up to three can start again before the worker stops.
func TestRetriesOfLongMessagesFitInARequest(t *testing.T) {
	const n, together = 6, 3
	l := newCallLab(t, nil)
	var tries firstFails
	l.fake.PlanText = tries.plan
	stop := l.worker()
	in := prs(n)
	in["pad"] = strings.Repeat("p", 900_000)
	run := l.start(definition(forEachStep(n, false, tried(2, agentStep("review", "PR ${{ item.number }} ${{ input.pad }}")))), in)
	eventually(t, "every first attempt has failed", func() bool {
		d, err := l.DescribeWorkflow(t.Context(), run.GetID(), "")
		return err == nil && tries.started() == n && len(d.RawResponse.PendingChildren) == 0
	})
	stop()
	if left := 2*n - tries.attempts(); left < together {
		t.Fatalf("%d items had yet to start again when the worker stopped, want at least %d", left, together)
	}
	time.Sleep(10 * time.Second)
	l.worker()
	l.result(run)
	l.replay(run.GetID())
}

// withBody is an approval with the input's v in its body.
func withBody() ir.Step {
	step := approvalStep(false)
	step.Approval.Title, step.Approval.Body = "Ship?", "${{ input.v }}"
	return step
}

// Each title or body goes into the render's marker, and into the task's input and memo, 7.5 MB in all.
func TestAForEachsApprovalsFitInARequest(t *testing.T) {
	for name, step := range map[string]ir.Step{"titles": approvalStep(false), "bodies": withBody()} {
		t.Run(name, func(t *testing.T) { approvalsFit(t, step) })
	}
}

func approvalsFit(t *testing.T, step ir.Step) {
	t.Helper()
	const n = 50
	l := newCallLab(t, nil)
	l.worker()
	in := prs(n)
	in["v"] = strings.Repeat("p", 50_000)
	run := l.start(definition(forEachStep(n, false, step)), in)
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

// The 100 messages take 60 MB, and a history holds 50 MiB.
func TestLongMessagesDoNotOverfillTheHistory(t *testing.T) {
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} })
	l.worker()
	in := prs(100)
	in["pad"] = strings.Repeat("p", 300_000)
	run := l.start(definition(forEachStep(50, true, agentStep("review", "PR ${{ item.number }} ${{ input.pad }}"))), in)
	if err := run.Get(t.Context(), nil); engine.ErrorType(err) != engine.ErrRunTooLarge {
		t.Errorf("the run ended with %v, want RunTooLarge", err)
	}
	l.replay(run.GetID())
}

// Each attempt starts a child with the whole message, and the second ones take the history from 35 MB
// past its limit.
func TestRetriesOfLongMessagesDoNotOverfillTheHistory(t *testing.T) {
	const n = 50
	l := newCallLab(t, nil)
	var tries firstFails
	l.fake.PlanText = tries.plan
	l.worker()
	in := prs(n)
	in["pad"] = strings.Repeat("p", 350_000)
	run := l.start(definition(forEachStep(n, true, tried(2, agentStep("review", "PR ${{ item.number }} ${{ input.pad }}")))), in)
	if err := run.Get(t.Context(), nil); engine.ErrorType(err) != engine.ErrRunTooLarge || tries.attempts() <= n {
		t.Errorf("the run ended with %v after %d agent tasks, want RunTooLarge during the second attempts", err, tries.attempts())
	}
	l.replay(run.GetID())
}
