package engine_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// How long a run tries to load a missing target, waits for a cancelled call, and lets one overrun.
var (
	labLoad   = testutil.Scale(12 * time.Second)
	labCancel = testutil.Scale(15 * time.Second)
	labStuck  = testutil.Scale(5 * time.Second)
)

// callLab runs calls on the dev server, with defs in place of the API server.
type callLab struct {
	liveTemporal
	queue string
	fake  *fakea2a.Server
	// load replaces the lookup in defs, and count the client's answer to a count query.
	defs  map[string]ir.Definition
	load  func(name string) (*ir.Definition, error)
	count func(query string) (int64, error)
	// tries is how long a run tries to load, or 0 for as long as in the product.
	tries time.Duration
	// stuck is a Workflow whose runs fail every workflow task, as after a release that can't
	// replay them.
	stuck string
	// chat has the worker run chat threads, with opener as the opener's workflow, or without one.
	chat   bool
	opener func(workflow.Context, any) error
	spans  *tracetest.SpanRecorder
}

func (l *callLab) bounds() engine.Bounds {
	b := engine.ProductBounds()
	b.Cancel, b.Backstop = labCancel, labStuck
	if l.tries > 0 {
		b.Load = l.tries
	}
	if l.stuck == "" {
		// When a workflow task gets lost, Temporal sends it again after 5 or 10 seconds. The run must still end
		// itself.
		b.Backstop = testutil.Scale(30 * time.Second)
	}
	return b
}

func newCallLab(t *testing.T, plan func(n int) []fakea2a.Stage, defs ...ir.Definition) *callLab {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	tracer, err := engine.NewTracingInterceptor(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	c := liveTemporal{t, testutil.Temporal(t, client.Options{
		DataConverter: engine.DataConverter(),
		Interceptors:  []interceptor.ClientInterceptor{tracer},
		MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
			Meter: metrics.Provider().Meter("go.temporal.io/sdk"), UseMonotonicCounters: true,
		}),
	})}
	if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
		t.Fatal(err)
	}
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	byNumber(fake, plan)
	l := &callLab{liveTemporal: c, queue: testutil.Queue(t), fake: fake, defs: map[string]ir.Definition{}, spans: spans}
	for _, d := range defs {
		l.defs[d.Name] = d
	}
	return l
}

type countingClient struct {
	client.Client
	count func(query string) (int64, error)
}

func (c countingClient) CountWorkflow(ctx context.Context, r *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	if c.count == nil {
		return c.Client.CountWorkflow(ctx, r)
	}
	n, err := c.count(r.Query)
	return &workflowservice.CountWorkflowExecutionsResponse{Count: n}, err
}

func (l *callLab) worker(edit ...func(*worker.Options)) (stop func()) {
	l.t.Helper()
	var opts worker.Options
	for _, e := range edit {
		e(&opts)
	}
	w := testutil.Worker(l.Client, l.queue, opts)
	engine.Register(withoutRuns{w}, &engine.Activities{
		Temporal: countingClient{l.Client, l.count},
		Kagent:   &kagent.Client{BaseURL: l.fake.URL, HTTP: http.DefaultClient},
		LoadWorkflow: func(_ context.Context, _, name string, budget time.Duration) (*ir.Definition, error) {
			if l.load != nil {
				return l.load(name)
			}
			d, ok := l.defs[name]
			if !ok {
				return nil, errors.New("not found")
			}
			d.SessionIdleBudget = budget
			return &d, nil
		},
	}, inboxkey.Keys)
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, in engine.RunInput) (*engine.RunResult, error) {
		if l.stuck != "" && in.Definition.Name == l.stuck {
			panic("can't replay this run")
		}
		return engine.WorkflowRun(ctx, in, false, l.chat, l.bounds())
	}, workflow.RegisterOptions{Name: engine.RunWorkflowName})
	if l.opener != nil {
		w.RegisterWorkflowWithOptions(l.opener, workflow.RegisterOptions{Name: engine.OpenerWorkflowName})
	}
	if err := w.Start(); err != nil {
		l.t.Fatal(err)
	}
	stop = sync.OnceFunc(w.Stop)
	l.t.Cleanup(stop)
	return stop
}

var labRuns atomic.Int64

func (l *callLab) start(def ir.Definition, input map[string]any, edit ...func(*engine.RunInput)) client.WorkflowRun {
	l.t.Helper()
	in := engine.RunInput{Definition: def, Input: input, Initiator: "alice", InitiatorSystem: engine.SystemInbox}
	for _, e := range edit {
		e(&in)
	}
	run, err := l.ExecuteWorkflow(l.t.Context(), client.StartWorkflowOptions{ID: fmt.Sprintf("run/ns/%s/%s-%d", def.Name, l.queue, labRuns.Add(1)), TaskQueue: l.queue}, engine.RunWorkflowName, in)
	if err != nil {
		l.t.Fatal(err)
	}
	return run
}

// result waits for a run that completes, and replays it.
func (l *callLab) result(run client.WorkflowRun) *runResult {
	l.t.Helper()
	var res runResult
	if err := run.Get(l.t.Context(), &res); err != nil {
		l.t.Fatalf("%v%s", err, l.terminated(run.GetID()))
	}
	l.replay(run.GetID())
	return &res
}

// terminated is why Temporal ended the run id and how large its history is, or "" when it didn't.
func (l *callLab) terminated(id string) string {
	l.t.Helper()
	events := l.history(id).Events
	a := events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes()
	if a == nil {
		return ""
	}
	d, err := l.DescribeWorkflow(l.t.Context(), id, "")
	if err != nil {
		l.t.Fatal(err)
	}
	var details string
	_ = converter.GetDefaultDataConverter().FromPayloads(a.Details, &details)
	return fmt.Sprintf(" by %s: %s %s, after %d events and %d bytes", a.Identity, a.Reason, details, len(events), d.RawResponse.WorkflowExecutionInfo.HistorySizeBytes)
}

func newReplayer(t *testing.T, acts *engine.Activities) worker.WorkflowReplayer {
	t.Helper()
	r := testutil.Replayer(t)
	engine.Register(r, acts, nil)
	return r
}

func (l *callLab) replay(id string) {
	l.t.Helper()
	r := newReplayer(l.t, &engine.Activities{})
	if err := r.ReplayWorkflowHistoryWithOptions(nil, l.history(id), worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id, RunID: "replay"}}); err != nil {
		l.t.Errorf("%s doesn't replay: %v", id, err)
	}
}

// calls are the IDs of the runs that run id called, in the order it started them.
func (l *callLab) calls(id string) []string {
	var out []string
	for _, e := range l.history(id).Events {
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a.GetWorkflowType().GetName() == engine.RunWorkflowName {
			out = append(out, a.WorkflowExecution.WorkflowId)
		}
	}
	return out
}

func (l *callLab) status(id string) enumspb.WorkflowExecutionStatus {
	l.t.Helper()
	d, err := l.DescribeWorkflow(l.t.Context(), id, "")
	if err != nil {
		l.t.Fatal(err)
	}
	return d.Status
}

func (l *callLab) cancel(id string) {
	l.t.Helper()
	if err := l.CancelWorkflow(l.t.Context(), id, ""); err != nil {
		l.t.Fatal(err)
	}
}

func succeeds(int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: "ok"}} }
func hangs(int) []fakea2a.Stage    { return []fakea2a.Stage{{State: working}} }

func until(ready *atomic.Bool) func(int) []fakea2a.Stage {
	return func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: working, Until: ready.Load}, {State: completed, Text: "ok"}}
	}
}

func leaf() ir.Definition {
	d := definition(agentStep("work", "PR ${{ input.n }}"))
	d.Output = map[string]string{"pr": "https://github.com/acme/repo/pull/${{ input.n }}"}
	return d
}

// wave calls target once per element of input.prs. Its output lists the numbers left.
func wave(target string, concurrency int) ir.Definition {
	d := renamed("wave", definition(forEachStep(concurrency, true, callStep("change", target, true, map[string]string{"n": "${{ item.number }}"}))))
	d.Output = map[string]string{"left": "${{ steps.each.output.items.filter(i, i.steps.change.status != 'succeeded').map(i, i.item.number) }}"}
	return d
}

func one(target string, keepGoing bool) ir.Definition {
	return renamed("wave", definition(callStep("change", target, keepGoing, map[string]string{"n": "1"})))
}

func failureType(output any) string {
	f, _ := output.(map[string]any)["failure"].(map[string]any)
	kind, _ := f["type"].(string)
	return kind
}

// ends lists how each item's call ended, as "<item>/<step> <failure type>".
func ends(t *testing.T, res *runResult) []string {
	t.Helper()
	var out []string
	for _, it := range items(t, res) {
		s := inner(it, "change")
		run, ok := s["output"].(map[string]any)["run"].(string)
		if !ok || (run == "") != (s["status"] == "skipped") {
			t.Errorf("a %s call has run %q", s["status"], run)
		}
		out = append(out, strings.TrimSpace(fmt.Sprintf("%s/%s %s", it["status"], s["status"], failureType(s["output"]))))
	}
	return out
}

func wantEqual[T comparable](t *testing.T, what string, got, want []T) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

func TestAWaveOfCalls(t *testing.T) {
	t.Parallel()
	const n = 200
	plan := func(n int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: working, For: time.Duration(200+(n*977)%4000) * time.Millisecond}, {State: completed, Text: "ok"}}
	}
	l := newCallLab(t, plan, callable("child", leaf(), "wave"))
	l.worker()
	begin := time.Now()
	run := l.start(showSteps(wave("child", 50)), prs(n))
	res := l.result(run)
	took := time.Since(begin)
	seen := map[string]bool{}
	for i, it := range items(t, res) {
		s := inner(it, "change")
		out := s["output"].(map[string]any)
		result, _ := out["result"].(map[string]any)
		if s["status"] != "succeeded" || out["resultDropped"] != false || result["pr"] != fmt.Sprintf("https://github.com/acme/repo/pull/%d", i) {
			t.Fatalf("item %d = %v", i, s)
		}
		seen[out["run"].(string)] = true
	}
	if len(seen) != n || len(l.fake.Opens()) != n {
		t.Errorf("%d runs with their own ID and %d agent tasks, want %d", len(seen), len(l.fake.Opens()), n)
	}
	d, err := l.DescribeWorkflow(t.Context(), run.GetID(), "")
	if err != nil {
		t.Fatal(err)
	}
	events, size := d.HistoryLength, d.RawResponse.WorkflowExecutionInfo.HistorySizeBytes
	t.Logf("%d calls, 50 at once: %d events, %d bytes, %s", n, events, size, took.Round(100*time.Millisecond))
	// 10 events a call, and the parent's own. Temporal warns at 10,240.
	if events > 10*n+50 {
		t.Errorf("the parent has %d events", events)
	}
}

// input is what the run id started with.
func (l *callLab) input(id string) engine.RunInput {
	l.t.Helper()
	first, err := l.GetWorkflowHistory(l.t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
	if err != nil {
		l.t.Fatal(err)
	}
	var in engine.RunInput
	if err := engine.DataConverter().FromPayloads(first.GetWorkflowExecutionStartedEventAttributes().Input, &in); err != nil {
		l.t.Fatal(err)
	}
	return in
}

// Its own Workflow name, because the test counts by it.
const partlyFailed = "partly-failed"

func TestAPartlyFailedWave(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, func(n int) []fakea2a.Stage {
		switch n {
		case 1:
			return []fakea2a.Stage{{State: failed}}
		case 2, 3, 4:
			return hangs(n)
		}
		return succeeds(n)
	}, callable("child", leaf(), partlyFailed))
	l.worker()
	def := renamed(partlyFailed, wave("child", 6))
	def.Output = nil
	def.Steps[0].ForEach.Steps[0].Timeout = testutil.Scale(12 * time.Second)
	in := prs(6)
	in["prs"].([]any)[5] = map[string]any{"nubmer": 5}
	counted := map[string]func() float64{}
	for _, status := range []string{"succeeded", "failed", "timed_out"} {
		counted[status] = growth(t, "kw_steps_total", map[string]string{"namespace": "ns", "workflow": partlyFailed, "step": "change", "kind": "workflow", "status": status})
	}
	for _, failure := range []string{engine.ErrTerminated, engine.ErrTimedOut} {
		counted[failure] = growth(t, "kw_steps_total", map[string]string{"workflow": partlyFailed, "step": "change", "failure_type": failure})
	}
	run := l.start(showSteps(def), in)
	eventually(t, "five calls to open their tasks", func() bool { return len(l.fake.Opens()) == 5 })
	for _, id := range l.calls(run.GetID()) {
		switch l.input(id).Input["n"] {
		case 2.0:
			l.cancel(id)
		case 3.0:
			if err := l.TerminateWorkflow(t.Context(), id, "", "test"); err != nil {
				t.Fatal(err)
			}
		}
	}
	res := l.result(run)
	var got []string
	for i, it := range items(t, res) {
		s := inner(it, "change")
		got = append(got, strings.TrimSpace(fmt.Sprintf("%s: %s %s", it["status"], s["status"], failureType(s["output"]))))
		if id := s["output"].(map[string]any)["run"]; (id == "") != (i == 5) {
			t.Errorf("item %d has run %q", i, id)
		}
	}
	wantEqual(t, "calls", got, []string{
		"succeeded: succeeded", "succeeded: failed AgentFailed", "succeeded: failed Canceled",
		"succeeded: failed Terminated", "succeeded: timed_out StepTimedOut", "succeeded: failed ExpressionError",
	})
	for status, want := range map[string]float64{"succeeded": 1, "failed": 4, "timed_out": 1, engine.ErrTerminated: 1, engine.ErrTimedOut: 1} {
		wantCount(t, status+" calls", counted[status], want)
	}
	if working := slices.DeleteFunc([]string{"task-0", "task-1", "task-2", "task-3", "task-4"}, func(id string) bool { return l.fake.TaskState(id) != working }); len(working) != 0 {
		t.Errorf("agent tasks %v still work", working)
	}
	for _, id := range l.calls(run.GetID()) {
		// Temporal ends a run that didn't end itself, and its status is then TimedOut.
		if l.input(id).Input["n"] == 4.0 && l.status(id) != enumspb.WORKFLOW_EXECUTION_STATUS_FAILED {
			t.Errorf("the run that timed out is %s, want Failed", l.status(id))
		}
	}
	l.record(run.GetID(), "workflow_run_calls_v1")
	l.record(l.calls(run.GetID())[0], "called_run_v1")
}

// Without onFailure: continue, a failed call fails its step.
func TestAFailedCallFailsItsStep(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: failed}} },
		callable("child", leaf(), "wave"), renamed("closed", leaf()))
	l.worker()
	renders := one("child", false)
	renders.Steps[0].Workflow.Input["n"] = "${{ input.nope }}"
	for _, tt := range []struct {
		name          string
		def           ir.Definition
		kind, message string
	}{
		{"the run failed", one("child", false), engine.ErrCalledRunFailed, "ended: AgentFailed"},
		{"the call was refused", one("closed", false), engine.ErrCalledRunFailed, "ended: CallRefused"},
		{"the input failed", renders, engine.ErrExpression, "input.n"},
	} {
		run := l.start(tt.def, map[string]any{})
		err := run.Get(t.Context(), nil)
		if engine.ErrorType(err) != tt.kind || !strings.Contains(err.Error(), tt.message) {
			t.Errorf("%s: the run ended with %v, want %s with %q", tt.name, err, tt.kind, tt.message)
		}
		for _, id := range l.calls(run.GetID()) {
			if !strings.Contains(err.Error(), id) {
				t.Errorf("%s: %v doesn't name the run %s", tt.name, err, id)
			}
		}
		l.replay(run.GetID())
	}
}

func branch(steps ...ir.Step) []ir.Step { return steps }

// A call reads the same from a stage, a parallel, a skipped step and a stage that never ran.
func TestACallsRunIsAlwaysSet(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.worker()
	in := map[string]string{"n": "1"}
	skip := callStep("skip", "child", true, in)
	skip.If = "false"
	whole := parallelStep(true, branch(callStep("inner", "child", true, in)))
	whole.If = "false"
	stepsOf := func(names ...string) map[string]string {
		out := map[string]string{}
		for _, n := range names {
			out[n] = "${{ steps." + n + ".status + ' ' + (steps." + n + ".output.run == '' ? 'none' : 'run') }}"
		}
		return out
	}
	broken := callStep("broken", "child", true, map[string]string{"n": "${{ input.nope }}"})
	linear := renamed("wave", definition(skip, whole, parallelStep(true, branch(broken), branch(callStep("ok", "child", true, in)))))
	linear.Steps[2].Name = "both"
	linear.Output = stepsOf("skip", "inner", "broken", "ok")
	stages := renamed("wave", graph("pilot",
		stage(callStep("pilot", "closed", true, in), 1, when("steps.never.output.run == '' && steps.pilot.output.failure.type == 'CallRefused'", ir.End), to("never")),
		stage(callStep("never", "child", true, in), 1, to(ir.End))))
	stages.Output = stepsOf("pilot", "never")
	// The first stage reads a call in the parallel of a stage that never ran.
	late := parallelStep(true, branch(callStep("inner", "child", true, in)))
	forked := renamed("wave", graph("first",
		stage(callStep("first", "child", true, in), 1, when("steps.inner.output.run == ''", ir.End), to(late.Name)),
		stage(late, 1, to(ir.End))))
	forked.Output = stepsOf("first", "inner")
	l.defs["closed"] = renamed("closed", leaf())
	for _, tt := range []struct {
		def  ir.Definition
		want map[string]any
		// record names the history that TestReplayRecordedHistories replays.
		record string
	}{
		{linear, map[string]any{"skip": "skipped none", "inner": "skipped none", "broken": "failed none", "ok": "succeeded run"}, "workflow_run_calls_in_parallel_v1"},
		{stages, map[string]any{"pilot": "failed run", "never": "pending none"}, "workflow_run_call_stage_v1"},
		{forked, map[string]any{"first": "succeeded run", "inner": "pending none"}, ""},
	} {
		run := l.start(tt.def, map[string]any{})
		if got := l.result(run).Output; !maps.Equal(got, tt.want) {
			t.Errorf("calls = %v, want %v", got, tt.want)
		}
		if tt.record != "" {
			l.record(run.GetID(), tt.record)
		}
	}
}

// refactor calls wave, which calls child for each of 30 units, 10 at once.
func TestCancellingARunCancelsItsCalls(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, hangs, callable("child", leaf(), "wave"), callable("wave", wave("child", 10), "refactor"))
	l.worker()
	run := l.start(renamed("refactor", definition(callStep("swarm", "wave", true, map[string]string{"prs": "${{ input.prs }}"}))), prs(30))
	eventually(t, "ten units to open", func() bool { return len(l.fake.Opens()) == 10 })
	mid := l.calls(run.GetID())[0]
	eventually(t, "the wave to start its calls", func() bool { return len(l.calls(mid)) == 10 })
	l.replay(run.GetID())
	l.replay(mid)
	l.record(mid, "workflow_run_open_calls_v1")
	begin := time.Now()
	l.cancel(run.GetID())
	if err := run.Get(t.Context(), nil); !temporal.IsCanceledError(err) {
		t.Fatalf("the run ended with %v, want canceled", err)
	}
	t.Logf("three levels closed %s after the cancel", time.Since(begin).Round(100*time.Millisecond))
	calls := l.calls(mid)
	if len(calls) != 10 {
		t.Errorf("the wave started %d calls, want none after the cancel", len(calls))
	}
	for _, id := range append(calls, mid) {
		if got := l.status(id); got != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("%s is %s after the root closed", id, got)
		}
	}
	if n := len(l.fake.Cancels()); n != 10 {
		t.Errorf("%d agent tasks cancelled, want 10", n)
	}
	l.replay(run.GetID())
	l.replay(mid)
	l.record(mid, "workflow_run_calls_cancelled_v1")
}

// A terminated run can't cancel its calls, so Temporal does.
func TestATerminatedRunsCallsAreCancelled(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, hangs, callable("child", leaf(), "wave"))
	l.worker()
	run := l.start(wave("child", 5), prs(5))
	eventually(t, "five units to open", func() bool { return len(l.fake.Opens()) == 5 && len(l.calls(run.GetID())) == 5 })
	calls := l.calls(run.GetID())
	if err := l.TerminateWorkflow(t.Context(), run.GetID(), "", "test"); err != nil {
		t.Fatal(err)
	}
	for _, id := range calls {
		eventually(t, id+" to be cancelled", func() bool { return l.status(id) == enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED })
	}
}

// A cancelled run leaves a called run that can't run after bounds.Cancel. Temporal ends such a call at its
// execution timeout (TestAStuckCallTimesOut). That is over an hour here, so the call is still open on a slow machine.
func TestACancelDoesNotWaitForAStuckCall(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, hangs, callable("child", leaf(), "wave"))
	l.stuck = "child"
	l.worker()
	def := one("child", true)
	def.Steps[0].Timeout = time.Hour
	run := l.start(def, map[string]any{})
	eventually(t, "the call to start", func() bool { return len(l.calls(run.GetID())) == 1 })
	begin := time.Now()
	l.cancel(run.GetID())
	ctx, cancel := context.WithTimeout(t.Context(), labCancel+testutil.Scale(time.Minute))
	defer cancel()
	if err := run.Get(ctx, nil); !temporal.IsCanceledError(err) {
		t.Fatalf("the run ended with %v, want canceled", err)
	}
	if took := time.Since(begin); took < labCancel-time.Second {
		t.Errorf("the run closed after %s, before the %s it gives a call to clean up", took, labCancel)
	}
	child, err := l.DescribeWorkflow(t.Context(), l.calls(run.GetID())[0], "")
	if err != nil {
		t.Fatal(err)
	}
	if got := child.Status; got != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Errorf("the stuck run is %s when its caller closes, want Running", got)
	}
	if got, want := child.RawResponse.ExecutionConfig.WorkflowExecutionTimeout.AsDuration(), time.Hour+labStuck; got != want {
		t.Errorf("Temporal ends the stuck run after %s, want %s", got, want)
	}
	l.replay(run.GetID())
	if err := l.TerminateWorkflow(t.Context(), child.WorkflowExecution.ID, "", "test"); err != nil {
		t.Fatal(err)
	}
}

// A called run that can't run its own timer ends at its execution timeout, so the wave ends.
func TestAStuckCallTimesOut(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, hangs, callable("child", leaf(), "wave"))
	l.stuck = "child"
	l.worker()
	def := wave("child", 3)
	def.Steps[0].ForEach.Steps[0].Timeout = testutil.Scale(2 * time.Second)
	res := l.result(l.start(showSteps(def), prs(3)))
	wantEqual(t, "calls", ends(t, res), slices.Repeat([]string{"succeeded/timed_out StepTimedOut"}, 3))
}

func TestARestartedWorkerFinishesTheWave(t *testing.T) {
	t.Parallel()
	var ready atomic.Bool
	l := newCallLab(t, until(&ready), callable("child", leaf(), "wave"))
	stop := l.worker()
	run := l.start(showSteps(wave("child", 20)), prs(30))
	eventually(t, "20 units to open", func() bool { return len(l.fake.Opens()) == 20 })
	stop()
	ready.Store(true)
	l.worker()
	res := l.result(run)
	wantEqual(t, "calls", ends(t, res), slices.Repeat([]string{"succeeded/succeeded"}, 30))
	if n := len(l.fake.Opens()); n != 30 {
		t.Errorf("%d agent tasks opened, want 30", n)
	}
}

// For five seconds, reads fail or the Workflow doesn't compile. No unit is lost.
func TestABrokenTargetCostsNoUnit(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	child := callable("child", leaf(), "wave")
	var from, failures atomic.Int64
	l.load = func(string) (*ir.Definition, error) {
		from.CompareAndSwap(0, time.Now().UnixNano())
		if time.Since(time.Unix(0, from.Load())) < 5*time.Second {
			failures.Add(1)
			return nil, errors.New("connection refused")
		}
		return &child, nil
	}
	l.worker()
	res := l.result(l.start(showSteps(wave("child", 10)), prs(20)))
	wantEqual(t, "calls", ends(t, res), slices.Repeat([]string{"succeeded/succeeded"}, 20))
	if failures.Load() < 10 {
		t.Errorf("only %d loads failed, so the outage missed the calls", failures.Load())
	}
}

// A target that is missing for good fails after the load's bound, or the step's timeout when
// that is shorter.
func TestAMissingTargetFails(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	l.tries = labLoad
	l.worker()
	for name, timeout := range map[string]time.Duration{"the load's bound": time.Hour, "the step's timeout": testutil.Scale(5 * time.Second)} {
		t.Run(name, func(t *testing.T) {
			l := *l
			l.t = t
			def := one("nosuch", true)
			def.Steps[0].Timeout = timeout
			run := l.start(showSteps(def), map[string]any{})
			res := l.result(run)
			if got := res.Steps["change"]; got.Status != engine.StatusFailed || failureType(any(got.Output)) != engine.ErrWorkflowUnavailable {
				t.Errorf("change = %+v, want WorkflowUnavailable", got)
			}
			for _, e := range l.history(l.calls(run.GetID())[0]).Events {
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					if got, most := a.ScheduleToCloseTimeout.AsDuration(), min(timeout, labLoad); got > most || got < most/2 {
						t.Errorf("the load may take %s, want at most %s", got, most)
					}
				}
			}
		})
	}
}

// The wave runs out of time with one unit done, two running and two waiting. Its caller gets
// all five.
func TestAWaveThatTimesOutKeepsItsResults(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, func(n int) []fakea2a.Stage {
		if n == 1 || n == 2 {
			return hangs(n)
		}
		return succeeds(n)
	}, callable("child", leaf(), "wave"))
	d := wave("child", 2)
	d.Steps[0].Timeout = testutil.Scale(8 * time.Second)
	d.Output = map[string]string{
		"status": "${{ steps.each.status }}",
		"units":  "${{ steps.each.output.items.map(i, i.status + ': ' + (i.steps.change.status == 'timed_out' ? i.steps.change.output.failure.type : i.steps.change.status) + (i.steps.change.output.run == '' ? '' : ' run')) }}",
	}
	l.defs["wave"] = callable("wave", d, "refactor")
	l.worker()
	run := l.start(showSteps(renamed("refactor", definition(callStep("swarm", "wave", false, map[string]string{"prs": "${{ input.prs }}"})))), prs(5))
	result := l.result(run).Steps["swarm"].Output["result"].(map[string]any)
	if got, want := fmt.Sprint(result["status"], result["units"]), "timed_out[succeeded: succeeded run timed_out: StepTimedOut run timed_out: StepTimedOut run skipped: skipped skipped: skipped]"; got != want {
		t.Errorf("the caller got %s, want %s", got, want)
	}
	mid := l.calls(run.GetID())[0]
	var res runResult
	if err := l.GetWorkflow(t.Context(), mid, "").Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if each := res.Steps["each"]; each.Status != engine.StatusTimedOut {
		t.Errorf("the called run returned %+v, want timed_out", each)
	}
	l.replay(mid)
}

// A reset parent must not run its calls again, whether they closed or still run.
func TestAResetParentConflicts(t *testing.T) {
	t.Parallel()
	for name, closed := range map[string]bool{"after its calls closed": true, "with its calls open": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var ready atomic.Bool
			ready.Store(closed)
			l := newCallLab(t, until(&ready), callable("child", leaf(), "wave"))
			l.worker()
			run := l.start(wave("child", 5), prs(5))
			if closed {
				l.result(run)
			}
			eventually(t, "the units to open", func() bool { return len(l.fake.Opens()) == 5 })
			h := l.history(run.GetID())
			first := slices.IndexFunc(h.Events, func(e *historypb.HistoryEvent) bool {
				return e.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED
			})
			resp, err := l.ResetWorkflowExecution(t.Context(), &workflowservice.ResetWorkflowExecutionRequest{
				Namespace: liveNamespace(), WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
				Reason: "test", WorkflowTaskFinishEventId: h.Events[first].EventId, RequestId: l.queue,
			})
			if err != nil {
				t.Fatal(err)
			}
			err = l.GetWorkflow(t.Context(), run.GetID(), resp.RunId).Get(t.Context(), nil)
			if engine.ErrorType(err) != engine.ErrCallConflict {
				t.Errorf("the reset run ended with %v, want CallConflict", err)
			}
			if n := len(l.fake.Opens()); n != 5 {
				t.Errorf("%d agent tasks opened, want 5", n)
			}
		})
	}
}

// alice starts refactor, which calls wave, which calls deploy. Its gate excludes the
// initiator, so alice can't approve it and bob can.
func TestACalledRunsGateExcludesTheRootsInitiator(t *testing.T) {
	t.Parallel()
	gate := approvalStep(false)
	gate.Approval.Title = "Ship?"
	gate.Approval.Policy = ir.Policy{Users: []string{"alice", "bob"}, ExcludeInitiator: true}
	l := newCallLab(t, succeeds, callable("deploy", definition(gate), "wave"), callable("wave", one("deploy", true), "refactor"))
	l.worker()
	refactor := renamed("refactor", definition(callStep("swarm", "wave", true, nil)))
	leafRun := func(run client.WorkflowRun) string {
		var id string
		eventually(t, "deploy to start", func() bool {
			if mid := l.calls(run.GetID()); len(mid) == 1 {
				if below := l.calls(mid[0]); len(below) == 1 {
					id = below[0]
				}
			}
			return id != ""
		})
		return id
	}
	run := l.start(refactor, map[string]any{})
	deploy := leafRun(run)
	in := l.input(deploy)
	if in.Initiator != "alice" || in.InitiatorSystem != engine.SystemInbox || !slices.Equal(in.Call.Ancestors, []string{"refactor", "wave"}) {
		t.Errorf("deploy started with %+v, %+v", in, in.Call)
	}
	answer := func(deploy, who string, accounts map[string]string, chats ...string) error {
		task := deploy + "/s/ok/h"
		eventually(t, "the gate to open", func() bool { _, err := l.DescribeWorkflow(t.Context(), task, ""); return err == nil })
		d, err := l.DescribeWorkflow(t.Context(), task, "")
		if err != nil {
			t.Fatal(err)
		}
		h, err := l.UpdateWorkflow(t.Context(), client.UpdateWorkflowOptions{
			WorkflowID: task, RunID: d.WorkflowExecution.RunID, UpdateName: engine.RespondUpdate, WaitForStage: client.WorkflowUpdateStageCompleted,
			Args: []any{inboxkey.Sign(d.WorkflowExecution, engine.Response{Responder: who, Accounts: accounts, CheckedAccounts: chats, Approved: true, At: time.Now()})},
		})
		if err != nil {
			return err
		}
		return h.Get(t.Context(), nil)
	}
	if err := answer(deploy, "alice", nil); engine.ErrorType(err) != engine.ErrIneligible {
		t.Errorf("alice, who started the root, approved: %v", err)
	}
	if err := answer(deploy, "bob", nil); err != nil {
		t.Errorf("bob: %v", err)
	}
	if got := l.result(run).Steps["swarm"].Status; got != engine.StatusSucceeded {
		t.Errorf("swarm %s", got)
	}

	run = l.start(refactor, map[string]any{}, func(in *engine.RunInput) {
		in.Initiator, in.InitiatorSystem = "octocat-2", engine.SystemGitHub
		in.InitiatorAccounts = []string{"githubID:583231", "slack:T1/U1"}
	})
	deploy = leafRun(run)
	if err := answer(deploy, "carol", map[string]string{"githubID": "42"}, "slack:T1/U1"); engine.ErrorType(err) != engine.ErrIneligible || !strings.Contains(err.Error(), engine.StartedThis) {
		t.Errorf("carol, whose Slack account started the root, approved: %v", err)
	}
	if err := answer(deploy, "alice", map[string]string{"githubID": "583231"}); engine.ErrorType(err) != engine.ErrIneligible || !strings.Contains(err.Error(), engine.StartedThis) {
		t.Errorf("alice, whose GitHub ID started the root, approved: %v", err)
	}
	if err := answer(deploy, "bob", map[string]string{"githubID": "42"}); err != nil {
		t.Fatalf("bob, with another GitHub ID: %v", err)
	}
	d, err := l.DescribeWorkflow(t.Context(), deploy+"/s/ok/h", "")
	if err != nil {
		t.Fatal(err)
	}
	var memo engine.TaskMemo
	if err := d.GetMemoValue(engine.TaskMemoField, &memo); err != nil || !slices.Equal(memo.InitiatorAccounts, []string{"githubID:583231", "slack:T1/U1"}) {
		t.Errorf("the gate's memo has the initiator's accounts %q (%v), want the GitHub ID and the Slack account", memo.InitiatorAccounts, err)
	}
	l.result(run)

	for who, edit := range map[string]func(*engine.RunInput){
		"a schedule": func(in *engine.RunInput) { in.Initiator, in.InitiatorSystem = "", "" },
		"unmapped":   func(in *engine.RunInput) { in.InitiatorUnmapped = true },
		"an agent":   func(in *engine.RunInput) { in.InitiatorSystem = engine.SystemAgent },
	} {
		run := l.start(refactor, map[string]any{}, edit)
		deploy := leafRun(run)
		ctx, cancel := context.WithTimeout(t.Context(), testutil.Scale(30*time.Second))
		err := l.GetWorkflow(ctx, deploy, "").Get(ctx, nil)
		cancel()
		if engine.ErrorType(err) != engine.ErrCallRefused {
			t.Fatalf("%s: deploy ended with %v, want CallRefused", who, err)
		}
		l.result(run)
	}
}

// A message goes only to the run it names. The caller keeps its own for its next agent step,
// and the approval in the run it called stays open.
func TestAMessageDoesNotReachACalledRun(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("plans", planned(10), "caller"))
	l.fake.PlanText = func(string) []fakea2a.Stage { return succeeds(0) }
	l.worker()
	run := l.start(renamed("caller", definition(callStep("swarm", "plans", false, nil), agentStep("after", "go"))), map[string]any{})
	var called string
	eventually(t, "the called run", func() bool {
		if ids := l.calls(run.GetID()); len(ids) == 1 {
			called = ids[0]
		}
		return called != ""
	})
	gate := func(visit int) string { return fmt.Sprintf("%s/s/ok/v%d/h", called, visit) }
	eventually(t, "the called run's approval", func() bool { return l.running(gate(1)) })
	if err := l.message(run.GetID(), "m1", "to the caller"); err != nil {
		t.Fatal(err)
	}
	if err := l.message(called, "m2", "to the called run"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the called run's second approval", func() bool { return l.running(gate(2)) })
	if err := <-l.respond(gate(2), time.Now()); err != nil {
		t.Fatal(err)
	}
	l.result(run)
	var got []string
	for _, o := range l.fake.Opens() {
		got = append(got, texts(t, o)...)
	}
	wantEqual(t, "messages the agents received", got, []string{"to the called run", "to the caller"})
}

// a calls b, and so on to e. The chain stops at the fourth run below a, and a cycle at once.
func TestCallsStopAtTheirDepthAndAtACycle(t *testing.T) {
	t.Parallel()
	calls := func(name, next string, callers ...string) ir.Definition {
		d := callable(name, definition(callStep("down", next, true, nil)), callers...)
		d.Output = map[string]string{"trail": "${{ '" + name + " ' + (steps.down.status == 'succeeded' ? steps.down.output.result.trail : steps.down.output.failure.type) }}"}
		return d
	}
	l := newCallLab(t, succeeds, calls("b", "c", "a"), calls("c", "d", "b"), calls("d", "e", "c"), calls("e", "f", "d"),
		calls("pong", "ping", "ping"), calls("ping", "pong", "pong"), calls("self", "self", "self"))
	l.worker()
	for name, tt := range map[string]struct {
		def  ir.Definition
		want string
	}{
		"depth":          {calls("a", "b"), "a b c d CallRefused"},
		"a cycle of two": {calls("ping", "pong"), "ping pong CallRefused"},
		"a cycle of one": {calls("self", "self"), "self CallRefused"},
	} {
		if got := l.result(l.start(tt.def, map[string]any{})).Output["trail"]; got != tt.want {
			t.Errorf("%s: %v, want %s", name, got, tt.want)
		}
	}
}

// AgentWritten and the session idle budget come from the caller's definition.
func TestACallCarriesItsCallersDefinition(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.worker()
	def := one("child", true)
	def.SessionIdleBudget = 90 * time.Minute
	run := l.start(showSteps(def), map[string]any{})
	l.result(run)
	var agent engine.AgentStepInput
	child := l.calls(run.GetID())[0]
	for _, e := range l.history(child).Events {
		if a := e.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil {
			if err := engine.DataConverter().FromPayloads(a.Input, &agent); err != nil {
				t.Fatal(err)
			}
		}
	}
	if agent.SessionIdleBudget != 90*time.Minute || agent.Workflow != "child" || agent.Namespace != "ns" {
		t.Errorf("the called run's agent step started with %+v", agent)
	}
	def.AgentWritten = true
	if got := l.result(l.start(showSteps(def), map[string]any{})).Steps["change"]; failureType(any(got.Output)) != engine.ErrCallRefused {
		t.Errorf("a call from an agent's Workflow = %+v, want CallRefused", got)
	}
}

func TestACallsInputIsBounded(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.worker()
	// The history that the run has when it divides the rest, and the JSON around an input, take less.
	const slack = 10 << 10
	pad := func(size int) map[string]any {
		in := prs(50)
		in["pad"] = strings.Repeat("x", size)
		return in
	}
	for name, tt := range map[string]struct {
		def   func() ir.Definition
		calls int
		limit int
	}{
		"forEach, 50 at once": {func() ir.Definition { return wave("child", 50) }, 50, 210 << 10},
		"parallel of 3": {func() ir.Definition {
			var branches [][]ir.Step
			for i := range 3 {
				branches = append(branches, branch(callStep(fmt.Sprint("c", i), "child", true, map[string]string{"n": "1"})))
			}
			return renamed("wave", definition(parallelStep(true, branches...)))
		}, 3, engine.MaxValueBytes},
		"alone": {func() ir.Definition { return one("child", true) }, 1, engine.MaxValueBytes},
	} {
		t.Run(name, func(t *testing.T) {
			l := *l
			l.t = t
			for size, want := range map[int]string{tt.limit - slack: "", tt.limit: engine.ErrInputTooLarge} {
				def := tt.def()
				def.Output = nil
				for leaf := range ir.Leaves(def.Steps) {
					leaf.Workflow.Input["pad"] = "${{ input.pad }}"
				}
				run := l.start(showSteps(def), pad(size))
				res := l.result(run)
				calls := 0
				check := func(output any) {
					calls++
					if got := failureType(output); got != want {
						t.Errorf("a call with %d bytes ended %q, want %q", size, got, want)
					}
				}
				if each, ok := res.Steps["each"]; ok {
					for _, it := range each.Output["items"].([]any) {
						check(inner(it.(map[string]any), "change")["output"])
					}
				}
				for name, sr := range res.Steps {
					if name != "each" && name != "checks" {
						check(any(sr.Output))
					}
				}
				if started := len(l.calls(run.GetID())); calls != tt.calls || started != calls && want == "" || started != 0 && want != "" {
					t.Errorf("%d calls and %d runs started with %d bytes each", calls, started, size)
				}
			}
		})
	}
}

// A called run whose output is too large for its caller succeeds without it.
func TestACallsLargeOutputIsDropped(t *testing.T) {
	t.Parallel()
	child := leaf()
	child.Output = map[string]string{"x": "${{ input.pad }}"}
	l := newCallLab(t, succeeds, callable("child", child, "wave"))
	l.worker()
	alone := one("child", true)
	each := wave("child", 50)
	each.Output = nil
	const quotes = len(`{"Values":{"x":""},"Err":""}`)
	pair := twoCalls(50)
	for name, tt := range map[string]struct {
		def   ir.Definition
		items int
		limit int
	}{
		"alone":                   {alone, 1, engine.MaxCallOutput},
		"one of 100":              {each, 100, 1 << 20 / 100},
		"one of 80, two per item": {pair, 40, 1 << 20 / 80},
	} {
		t.Run(name, func(t *testing.T) {
			l := *l
			l.t = t
			for size, dropped := range map[int]bool{tt.limit - quotes: false, tt.limit - quotes + 1: true} {
				for leaf := range ir.Leaves(tt.def.Steps) {
					leaf.Workflow.Input["pad"] = "${{ input.pad }}"
				}
				in := prs(tt.items)
				in["pad"] = strings.Repeat("x", size)
				res := l.result(l.start(showSteps(tt.def), in))
				output := res.Steps["change"].Output
				if e, ok := res.Steps["each"]; ok {
					output = inner(e.Output["items"].([]any)[tt.items-1].(map[string]any), "change")["output"].(map[string]any)
				}
				_, has := output["result"]
				if output["resultDropped"] != dropped || has == dropped || output["run"] == "" {
					t.Errorf("with %d bytes of output: resultDropped %v, a result %v", size, output["resultDropped"], has)
				}
			}
		})
	}
}

func TestATreeOfRunsIsBounded(t *testing.T) {
	t.Parallel()
	const n = 4
	pair := twoCalls(2)
	for name, tt := range map[string]struct {
		def     ir.Definition
		calls   int
		runs    int64
		refused bool
	}{
		"a forEach at the limit":            {wave("child", 2), n, engine.MaxTreeRuns - n, false},
		"a forEach over the limit":          {wave("child", 2), n, engine.MaxTreeRuns - n + 1, true},
		"two calls per item at the limit":   {pair, 2 * n, engine.MaxTreeRuns - 2*n, false},
		"two calls per item over the limit": {pair, 2 * n, engine.MaxTreeRuns - 2*n + 1, true},
		"a call at the limit":               {one("child", true), 1, engine.MaxTreeRuns - 1, false},
		"a call over the limit":             {one("child", true), 1, engine.MaxTreeRuns, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
			var counts atomic.Int64
			l.count = func(string) (int64, error) { counts.Add(1); return tt.runs, nil }
			l.worker()
			run := l.start(showSteps(tt.def), prs(n))
			res := l.result(run)
			want := ""
			if tt.refused {
				want = engine.ErrRunTooLarge
			}
			if e, ok := res.Steps["each"]; ok {
				for _, it := range e.Output["items"].([]any) {
					if got := failureType(inner(it.(map[string]any), "change")["output"]); got != want {
						t.Errorf("a call ended %q, want %q", got, want)
					}
				}
			} else if got := failureType(any(res.Steps["change"].Output)); got != want {
				t.Errorf("the call ended %q, want %q", got, want)
			}
			if started := len(l.calls(run.GetID())); started != 0 && tt.refused || started != tt.calls && !tt.refused {
				t.Errorf("%d runs started", started)
			}
			if counts.Load() != 1 {
				t.Errorf("the run counted its tree %d times, want once", counts.Load())
			}
		})
	}
}

// The count takes the root's whole tree and leaves out agent steps.
func TestCountTreeCountsRunsOnly(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"), callable("wave", wave("child", 5), "refactor"))
	l.worker()
	run := l.start(renamed("refactor", definition(callStep("swarm", "wave", true, map[string]string{"prs": "${{ input.prs }}"}))), prs(5))
	l.result(run)
	a := &engine.Activities{Temporal: l.Client}
	eventually(t, "refactor, wave and five units", func() bool {
		n, err := a.CountTree(t.Context(), run.GetID())
		if err != nil || n > 7 {
			t.Fatalf("counted %d runs, %v, want 7", n, err)
		}
		return n == 7
	})
	// The called wave counts from the root and not from itself.
	mid := l.calls(run.GetID())[0]
	if n, err := a.CountTree(t.Context(), mid); err != nil || n != 0 {
		t.Errorf("counted %d runs under the wave, %v, want 0", n, err)
	}
	var roots []string
	for _, e := range l.history(mid).Events {
		if s := e.GetWorkflowExecutionStartedEventAttributes(); s != nil {
			roots = append(roots, s.GetRootWorkflowExecution().GetWorkflowId())
		}
	}
	wantEqual(t, "the wave's root", roots, []string{run.GetID()})
}

// twoCalls is a wave whose items each make two calls.
func twoCalls(concurrency int) ir.Definition {
	d := wave("child", concurrency)
	body := &d.Steps[0].ForEach.Steps
	*body = append(*body, callStep("again", "child", true, map[string]string{"n": "${{ item.number }}"}))
	d.Output = nil
	return d
}

// The wave runs under refactor, so the runs it counts are refactor's. Each count waits for
// the two runs that Temporal must know of by then, and adds them to a tree almost at its limit.
func TestAWaveCountsItsRootsTree(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"), callable("wave", wave("child", 2), "refactor"))
	l.count = func(query string) (int64, error) {
		var runs int64
		eventually(t, "refactor and wave in "+query, func() bool {
			resp, err := l.CountWorkflow(context.Background(), &workflowservice.CountWorkflowExecutionsRequest{Query: query})
			runs = resp.GetCount()
			return err == nil && (runs >= 2 || !strings.Contains(query, "/wave/") && runs == 1)
		})
		return runs + engine.MaxTreeRuns - 6, nil
	}
	l.worker()
	run := l.start(renamed("refactor", definition(callStep("swarm", "wave", true, map[string]string{"prs": "${{ input.prs }}"}))), prs(5))
	l.result(run)
	if n := len(l.calls(l.calls(run.GetID())[0])); n != 0 {
		t.Errorf("the wave started %d calls over the limit", n)
	}
}

// 200 inputs of 30 KB together pass the size of a request, so a refused wave renders none.
func TestARefusedWaveRendersNoInput(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	l.count = func(string) (int64, error) { return engine.MaxTreeRuns, nil }
	l.worker()
	def := wave("child", 50)
	def.Steps[0].ForEach.Steps[0].Workflow.Input["pad"] = "${{ input.pad }}"
	in := prs(200)
	in["pad"] = strings.Repeat("x", 30000)
	for _, it := range items(t, l.result(l.start(showSteps(def), in))) {
		if got := failureType(inner(it, "change")["output"]); got != engine.ErrRunTooLarge {
			t.Fatalf("a call ended %q, want RunTooLarge", got)
		}
	}
}

func TestShareCalls(t *testing.T) {
	const mib = 1 << 20
	for name, tt := range map[string]struct {
		size, events, n int
		input, output   int
		refused         bool
	}{
		"alone in a new run":         {0, 0, 1, engine.MaxValueBytes, engine.MaxCallOutput, false},
		"in a parallel of 3":         {0, 0, 3, engine.MaxValueBytes, engine.MaxCallOutput, false},
		"200 calls":                  {0, 0, 200, 10 * mib / 200, mib / 200, false},
		"half the history used":      {20 * mib, 0, 200, 5 * mib / 200, mib / 200, false},
		"little history left":        {39 * mib, 0, 200, mib / 4 / 200, mib / 4 / 200, false},
		"too little for 200 calls":   {40*mib - 200*4096 + 4, 0, 200, 0, 0, true},
		"enough of it for one":       {40*mib - 4096, 0, 1, 1024, 1024, false},
		"over the history limit":     {41 * mib, 0, 1, 0, 0, true},
		"the last events for 200":    {0, 38000, 200, 10 * mib / 200, mib / 200, false},
		"one event too many for 200": {0, 38001, 200, 0, 0, true},
	} {
		input, output, refused := engine.ShareCalls(tt.size, tt.events, tt.n)
		if input != tt.input || output != tt.output || (engine.ErrorType(refused) == engine.ErrRunTooLarge) != tt.refused {
			t.Errorf("%s: input %d, output %d, %v; want %d, %d, refused %v", name, input, output, refused, tt.input, tt.output, tt.refused)
		}
	}
}

// Five waves in one run, each with the longest list, the most calls at once, and inputs just
// under what the wave before left. The run ends with every result that it had room for.
func TestWavesAtEveryLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("runs 800 agent tasks")
	}
	t.Parallel()
	const n = 200
	child := leaf()
	child.Output = map[string]string{"x": strings.Repeat("o", 1<<20/n-60)}
	l := newCallLab(t, succeeds, callable("child", child, "wave"))
	l.worker()
	sizes := []int{31000, 27000, 10000, 1500, 1}
	def, in := waves(n, engine.MaxValueBytes/n-40, sizes)
	def.Output = map[string]string{
		"why":   "${{ steps.w5.output.items[0].steps.change.output.failure.type }}",
		"links": "${{ steps.w1.output.items.map(i, i.steps.change.output.result) }}",
	}
	begin := time.Now()
	run := l.start(def, in)
	res := l.result(run)
	d, err := l.DescribeWorkflow(t.Context(), run.GetID(), "")
	if err != nil {
		t.Fatal(err)
	}
	size := d.RawResponse.WorkflowExecutionInfo.HistorySizeBytes
	t.Logf("5 waves of %d: %d events, %.1f MiB, %s", n, d.HistoryLength, float64(size)/(1<<20), time.Since(begin).Round(time.Second))
	// How many of each wave's calls ended with their output, and without it.
	kept, dropped := make([]int, len(sizes)), make([]int, len(sizes))
	started := l.calls(run.GetID())
	for _, e := range l.history(run.GetID()).Events {
		if a := e.GetChildWorkflowExecutionCompletedEventAttributes(); a != nil {
			var called engine.RunResult
			if err := engine.DataConverter().FromPayloads(a.Result, &called); err != nil {
				t.Fatal(err)
			}
			wave := slices.Index(started, a.WorkflowExecution.WorkflowId) / n
			if called.OutputDropped {
				dropped[wave]++
			} else {
				kept[wave]++
			}
		}
	}
	wantEqual(t, "calls that kept their output", kept, []int{n, n, n, 0, 0})
	wantEqual(t, "calls that dropped it", dropped, []int{0, 0, 0, n, 0})
	if why, links := res.Output["why"], len(res.Output["links"].([]any)); why != engine.ErrRunTooLarge || links != n {
		t.Errorf("the run returned %d links and why = %v", links, why)
	}
	if got := res.Steps["w1"].Status; got != engine.StatusSucceeded {
		t.Errorf("w1 = %s, want succeeded", got)
	}
	if len(res.Calls) != 4*n || res.Calls[0].Run == "" || res.Calls[0].Status != engine.StatusSucceeded {
		t.Errorf("the result lists %d calls, want %d that succeeded", len(res.Calls), 4*n)
	}
	if size > 45<<20 {
		t.Errorf("the history has %d bytes, too near the 50 MiB that end a run", size)
	}
}

// waves calls child n times in a wave per input size, from a list whose items have a body of
// body bytes.
func waves(n, body int, sizes []int) (ir.Definition, map[string]any) {
	in := prs(n)
	for _, it := range in["prs"].([]any) {
		it.(map[string]any)["body"] = strings.Repeat("b", body)
	}
	def := renamed("wave", definition())
	def.Steps = nil
	for i, size := range sizes {
		name := fmt.Sprintf("w%d", i+1)
		in[name] = strings.Repeat("i", size)
		step := forEachStep(50, true, callStep("change", "child", true, map[string]string{"n": "${{ item.number }}", "pad": "${{ input." + name + " }}"}))
		step.Name = name
		def.Steps = append(def.Steps, step)
	}
	return def, in
}

// A wave's calls end, and then each refused wave still writes its 1.5 MiB list.
func TestARunStopsBeforeItsHistoryIsFull(t *testing.T) {
	t.Parallel()
	const n = 4
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	var counts atomic.Int64
	l.count = func(string) (int64, error) {
		if counts.Add(1) == 1 {
			return 1, nil
		}
		return engine.MaxTreeRuns, nil
	}
	l.worker()
	def, in := waves(n, engine.MaxValueBytes/n-100, slices.Repeat([]int{1}, 40))
	run := l.start(def, in)
	err := run.Get(t.Context(), nil)
	if engine.ErrorType(err) != engine.ErrRunTooLarge || !strings.Contains(err.Error(), "start a new run for the work that is left") {
		t.Fatalf("the run ended with %.300v, want RunTooLarge", err)
	}
	app, _ := errors.AsType[*temporal.ApplicationError](err)
	var ended []engine.CallEnd
	if err := app.Details(&ended); err != nil {
		t.Fatal(err)
	}
	listed := map[int]bool{}
	for _, c := range ended {
		// The child's input says which item it ran for.
		if c.Status != engine.StatusSucceeded || c.Step != "change" || l.input(c.Run).Input["n"] != float64(*c.Item) {
			t.Errorf("call %+v, want its item's run, succeeded", c)
		}
		listed[*c.Item] = true
	}
	if len(listed) != n || len(ended) != n {
		t.Errorf("the failure lists %d calls for %d items, want %d", len(ended), len(listed), n)
	}
	l.replay(run.GetID())
}

// Each review reads one call's result, so the forEach's items hold the wave's results again.
// Together they pass the size of a run's result, and the calls are done.
func TestARunReviewsWhatItsCallsReturned(t *testing.T) {
	t.Parallel()
	const n = 4
	child := leaf()
	child.Output = map[string]string{"x": strings.Repeat("o", engine.MaxCallOutput-100)}
	l := newCallLab(t, succeeds, callable("child", child, "wave"))
	l.worker()
	def, in := waves(n, 0, []int{1})
	review := forEachStep(n, true, agentStep("review", "PR ${{ index }}"))
	review.Name, review.ForEach.Items = "reviews", "${{ steps.w1.output.items.map(i, i.steps.change.output.result) }}"
	def.Steps = append(def.Steps, review)
	res := l.result(l.start(def, in))
	if len(l.fake.Opens()) != 2*n || res.Steps["reviews"].Status != engine.StatusSucceeded {
		t.Errorf("%d agent tasks ran and reviews = %s, want %d and succeeded", len(l.fake.Opens()), res.Steps["reviews"].Status, 2*n)
	}
}

// The replies in a forEach that also makes calls pass the size of a run's result.
func TestAgentRepliesBesideCallsDoNotFailTheRun(t *testing.T) {
	t.Parallel()
	const n = 8
	l := newCallLab(t, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: completed, Text: strings.Repeat("r", 250<<10)}}
	}, callable("child", leaf(), "wave"))
	l.worker()
	def := wave("child", 2)
	body := &def.Steps[0].ForEach.Steps
	*body = append([]ir.Step{agentStep("plan", "PR ${{ item.number }}")}, *body...)
	res := l.result(l.start(def, prs(n)))
	if left := res.Output["left"].([]any); len(left) != 0 || len(l.fake.Opens()) != 2*n {
		t.Errorf("%d agent tasks ran, and items %v are left", len(l.fake.Opens()), left)
	}
}

// A run whose output is too large ends without it, because its calls are done.
func TestARunWithCallsDropsAnOutputThatIsTooLarge(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.worker()
	def := one("child", true)
	def.Output = map[string]string{"a": "${{ input.pad }}", "b": "${{ input.pad }}"}
	res := l.result(l.start(def, map[string]any{"pad": strings.Repeat("x", 1<<20)}))
	if !res.OutputDropped || res.Output != nil || len(res.Calls) != 1 {
		t.Errorf("dropped %v, %d outputs, calls = %v", res.OutputDropped, len(res.Output), res.Calls)
	}
}

// The timeout counts from the run's start, and not from when its load is done.
func TestASlowLoadCountsTowardTheTimeout(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, hangs)
	child := callable("child", leaf(), "wave")
	l.load = func(string) (*ir.Definition, error) { time.Sleep(2 * time.Second); return &child, nil }
	l.worker()
	def := one("child", true)
	timeout := testutil.Scale(5 * time.Second)
	def.Steps[0].Timeout = timeout
	run := l.start(def, map[string]any{})
	if got := l.result(run).Steps["change"]; got.Status != engine.StatusTimedOut {
		t.Errorf("change = %+v, want timed_out", got)
	}
	if got := l.deadline(l.calls(run.GetID())[0]); got != timeout {
		t.Errorf("the called run's deadline is %s after its start, want %s", got, timeout)
	}
}

// deadline is how long after its start the called run id sets its timer to fire. It counts from the workflow task
// that starts the timer, because the run reads its time there.
func (l *callLab) deadline(id string) time.Duration {
	l.t.Helper()
	events := l.history(id).Events
	timer := slices.IndexFunc(events, func(e *historypb.HistoryEvent) bool { return e.EventType == enumspb.EVENT_TYPE_TIMER_STARTED })
	if timer < 0 {
		l.t.Fatalf("%s has no timer", id)
	}
	a := events[timer].GetTimerStartedEventAttributes()
	task := events[a.WorkflowTaskCompletedEventId-1].GetWorkflowTaskCompletedEventAttributes().StartedEventId
	due := events[task-1].EventTime.AsTime().Add(a.StartToFireTimeout.AsDuration())
	return due.Sub(events[0].EventTime.AsTime())
}

// The timeout counts from the run's start, as the backstop does, and not from when a worker
// first takes the run.
func TestACalledRunThatWaitedForAWorkerKeepsItsDeadline(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, hangs, callable("child", leaf(), "wave"))
	timeout := testutil.Scale(8 * time.Second)
	run := l.start(ir.Definition{Namespace: "ns", Name: "child"}, map[string]any{"n": 1}, func(in *engine.RunInput) {
		in.Call = &engine.Call{Ancestors: []string{"wave"}, Timeout: timeout}
	})
	time.Sleep(timeout / 2)
	l.worker()
	if err := run.Get(t.Context(), nil); engine.ErrorType(err) != engine.ErrTimedOut {
		t.Fatalf("the run ended with %v, want StepTimedOut", err)
	}
	if got := l.deadline(run.GetID()); got != timeout {
		t.Errorf("the run's deadline is %s after its start, want %s", got, timeout)
	}
}

// A called run reports its stages' visits, and a caller reads an empty result from a Workflow
// with no output.
func TestACalledRunsVisitsAndEmptyOutput(t *testing.T) {
	t.Parallel()
	child := callable("child", graph("work", stage(agentStep("work", "PR 1"), 2, when("steps.work.visits < 2", "work"), to(ir.End))), "wave")
	l := newCallLab(t, succeeds, child)
	l.worker()
	run := l.start(showSteps(one("child", true)), map[string]any{})
	out := l.result(run).Steps["change"].Output
	if result, ok := out["result"].(map[string]any); !ok || len(result) != 0 || out["resultDropped"] != false {
		t.Errorf("change = %v, want an empty result", out)
	}
	v, err := engine.ReadRun(t.Context(), l.Client, l.calls(run.GetID())[0], time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	wantRows(t, v.RunStatus, "work succeeded x2")
}

func TestCallsGoAheadWhenTheCountFails(t *testing.T) {
	if testing.Short() {
		t.Skip("waits 25 seconds for the count to give up")
	}
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.count = func(string) (int64, error) { return 0, errors.New("visibility is down") }
	l.worker()
	begin := time.Now()
	res := l.result(l.start(showSteps(wave("child", 2)), prs(2)))
	wantEqual(t, "calls", ends(t, res), slices.Repeat([]string{"succeeded/succeeded"}, 2))
	if took := time.Since(begin); took < 20*time.Second {
		t.Errorf("the calls went ahead after %s", took)
	}
}

// No worker takes the count for a minute, and the tree is full.
func TestACountWaitsForAWorker(t *testing.T) {
	if testing.Short() {
		t.Skip("waits over a minute")
	}
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.count = func(string) (int64, error) { return engine.MaxTreeRuns, nil }
	stop := l.worker(func(o *worker.Options) { o.LocalActivityWorkerOnly = true })
	run := l.start(showSteps(wave("child", 2)), prs(2))
	time.Sleep(65 * time.Second)
	stop()
	l.worker()
	for _, it := range items(t, l.result(run)) {
		if got := failureType(inner(it, "change")["output"]); got != engine.ErrRunTooLarge {
			t.Errorf("a call ended %q, want RunTooLarge", got)
		}
	}
}

func TestACalledRunAnswersQueriesWhileItLoads(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	child := callable("child", leaf(), "wave")
	child.Senders, child.Place = &ir.Senders{Users: []string{"bob"}}, ir.PlaceNone
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	t.Cleanup(release)
	l.load = func(string) (*ir.Definition, error) { <-hold; return &child, nil }
	l.worker()
	run := l.start(one("child", true), map[string]any{})
	eventually(t, "the call to start", func() bool { return len(l.calls(run.GetID())) == 1 })
	id := l.calls(run.GetID())[0]
	l.awaitEvent(id, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
	v, err := engine.ReadRun(t.Context(), l.Client, id, time.Time{})
	if err != nil || v.Status != string(engine.ExecutionRunning) {
		t.Errorf("ReadRun = %+v, %v", v, err)
	}
	require.Empty(t, v.Steps, "a reader waits for the steps before it trusts that there is no place")
	require.Empty(t, v.Place)
	// alice started the root, and only the definition says that she may not send messages.
	may := func() (bool, error) {
		q, err := l.QueryWorkflow(t.Context(), id, "", engine.MaySendQuery, engine.Sender{User: "alice"})
		if err != nil {
			return false, err
		}
		var ok bool
		return ok, q.Get(&ok)
	}
	if ok, err := may(); err == nil {
		t.Errorf("maySend answered %v before the definition loaded", ok)
	}
	release()
	l.result(run)
	if ok, err := may(); ok || err != nil {
		t.Errorf("maySend = %v, %v once loaded, want false", ok, err)
	}
	v, err = engine.ReadRun(t.Context(), l.Client, id, time.Time{})
	require.NoError(t, err)
	require.Len(t, v.Steps, 1)
	require.Equal(t, ir.PlaceNone, v.Place)
	l.replay(id)
}

// Spans of the called run and its agent step are in the caller's trace, under its span.
func TestACalledRunJoinsItsCallersTrace(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds, callable("child", leaf(), "wave"))
	l.worker()
	run := l.start(one("child", true), map[string]any{})
	l.result(run)
	attr := func(s sdktrace.ReadOnlySpan, key string) string {
		for _, a := range s.Attributes() {
			if string(a.Key) == key {
				return a.Value.AsString()
			}
		}
		return ""
	}
	child := l.calls(run.GetID())[0]
	var spans []sdktrace.ReadOnlySpan
	find := func(name, id string) sdktrace.ReadOnlySpan {
		for _, s := range spans {
			if s.Name() == name && attr(s, "temporalWorkflowID") == id {
				return s
			}
		}
		return nil
	}
	var parent, called, load, agent sdktrace.ReadOnlySpan
	eventually(t, "the runs' spans", func() bool {
		spans = l.spans.Ended()
		parent, called = find("RunWorkflow:"+engine.RunWorkflowName, run.GetID()), find("RunWorkflow:"+engine.RunWorkflowName, child)
		load, agent = find("RunActivity:LoadDefinition", child), find("RunWorkflow:"+engine.AgentStepWorkflowName, child+"/s/work/a1")
		return parent != nil && called != nil && load != nil && agent != nil
	})
	above := map[string]string{}
	for _, s := range spans {
		above[s.SpanContext().SpanID().String()] = s.Parent().SpanID().String()
	}
	under := func(s, root sdktrace.ReadOnlySpan) bool {
		if s.SpanContext().TraceID() != root.SpanContext().TraceID() {
			return false
		}
		for id := s.SpanContext().SpanID().String(); id != ""; id = above[id] {
			if id == root.SpanContext().SpanID().String() {
				return true
			}
		}
		return false
	}
	for name, s := range map[string]sdktrace.ReadOnlySpan{"called run": called, "load": load, "agent step": agent} {
		if !under(s, parent) {
			t.Errorf("the %s's span is not under the calling run's", name)
		}
	}
	if !under(agent, called) || !under(load, called) {
		t.Error("the load and the agent step are not under the called run's span")
	}
}
