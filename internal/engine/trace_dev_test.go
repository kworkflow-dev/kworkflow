package engine_test

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	oteltrace "go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

func attr(s sdktrace.ReadOnlySpan, key string) string {
	i := slices.IndexFunc(s.Attributes(), func(a attribute.KeyValue) bool { return string(a.Key) == key })
	if i < 0 {
		return ""
	}
	return s.Attributes()[i].Value.String()
}

// under calls do with a caller's span in its context, and returns the span.
func (l *callLab) under(name string, do func(context.Context)) oteltrace.SpanContext {
	ctx, span := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(l.spans)).Tracer("test").Start(l.t.Context(), name)
	defer span.End()
	do(ctx)
	return span.SpanContext()
}

// ended waits for the first span that ended with name and has want of the attributes.
func (l *callLab) ended(name string, want map[string]string) sdktrace.ReadOnlySpan {
	l.t.Helper()
	var found sdktrace.ReadOnlySpan
	eventually(l.t, fmt.Sprintf("span %s with %v", name, want), func() bool {
		for _, s := range l.spans.Ended() {
			matches := s.Name() == name
			for k, v := range want {
				matches = matches && attr(s, k) == v
			}
			if matches {
				found = s
				return true
			}
		}
		return false
	})
	return found
}

func linked(from sdktrace.ReadOnlySpan, to oteltrace.SpanContext) bool {
	return slices.ContainsFunc(from.Links(), func(l sdktrace.Link) bool {
		return l.SpanContext.TraceID() == to.TraceID() && l.SpanContext.SpanID() == to.SpanID()
	})
}

// ownTrace checks that every span of the runs is in the trace that its "start run" span opens,
// and that no other workflow's span is. It returns the "start run" spans.
func (l *callLab) ownTrace(runs ...string) []sdktrace.ReadOnlySpan {
	l.t.Helper()
	var starts []sdktrace.ReadOnlySpan
	for _, id := range runs {
		l.ended("RunWorkflow:"+engine.RunWorkflowName, map[string]string{"kworkflow.run": id})
		start := l.ended("start run", map[string]string{"kworkflow.run": id})
		if start.Parent().IsValid() {
			l.t.Errorf("the trace of %s starts under another span", id)
		}
		for _, s := range l.spans.Ended() {
			at := attr(s, "temporalWorkflowID")
			if at == "" {
				continue
			}
			of, in := at == id || strings.HasPrefix(at, id+"/"), s.SpanContext().TraceID() == start.SpanContext().TraceID()
			if of != in {
				l.t.Errorf("%s of %s: in the trace of %s = %t", s.Name(), at, id, in)
			}
		}
		starts = append(starts, start)
	}
	return starts
}

func TestALanesRunsHaveTheirOwnTraces(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	l.worker()
	var events []oteltrace.SpanContext
	var runs []string
	for i := range 2 {
		id := fmt.Sprintf("run/%s/x/e%d", l.queue, i)
		runs = append(runs, id)
		events = append(events, l.under("event", func(ctx context.Context) {
			in := engine.DispatchInput{EventID: id}
			in.Add(engine.Target{Trigger: "x", WorkflowID: id, Lane: &engine.Lane{
				Namespace: l.queue, Group: "x", Key: "7", Policy: ir.Queue,
			}}, definition(agentStep("work", "PR 1")))
			if _, err := l.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evt/" + id, TaskQueue: l.queue}, engine.DispatchWorkflowName, in); err != nil {
				t.Fatal(err)
			}
			l.ended("RunWorkflow:"+engine.RunWorkflowName, map[string]string{"kworkflow.run": id})
		}))
	}
	for i, start := range l.ownTrace(runs...) {
		if !slices.ContainsFunc(start.Links(), func(k sdktrace.Link) bool { return k.SpanContext.TraceID() == events[i].TraceID() }) {
			t.Errorf("run %d has no link to its event: %v", i, start.Links())
		}
	}
}

func TestRunsThatShareAMailboxHaveTheirOwnTraces(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	l.worker()
	def := definition(agentStep("work", "PR 1"), waitStep("k", ""))
	def.Namespace = l.queue
	key := engine.MailboxKey{Namespace: l.queue, Source: "github", Key: "commit", Value: "k"}
	event := engine.MailboxEvent{Event: map[string]any{"id": "1"}, Retention: 24 * time.Hour}
	var runs []string
	caller := l.under("caller", func(ctx context.Context) {
		for i := range 2 {
			id := fmt.Sprintf("run/%s/y/%d", l.queue, i)
			runs = append(runs, id)
			if _, err := engine.StartRun(ctx, l.Client, l.queue, engine.DispatchTarget{WorkflowID: id, Run: engine.RunInput{Definition: def}}); err != nil {
				t.Fatal(err)
			}
			l.ended("RunActivity:Subscribe", map[string]string{"temporalWorkflowID": id})
			if i == 0 {
				if _, err := l.SignalWithStartWorkflow(t.Context(), key.ID(), engine.EventSignal, event, client.StartWorkflowOptions{ID: key.ID(), TaskQueue: l.queue},
					engine.MailboxWorkflowName, engine.MailboxState{Namespace: key.Namespace, Source: key.Source, Key: key.Key, Retention: event.Retention}); err != nil {
					t.Fatal(err)
				}
			}
			if err := l.GetWorkflow(t.Context(), id, "").Get(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
		}
	})
	from := l.ended("caller", nil)
	for i, start := range l.ownTrace(runs...) {
		if !linked(start, caller) || !linked(from, start.SpanContext()) {
			t.Errorf("run %d and its caller don't link to each other", i)
		}
	}
}

func TestAFailedStepIsInTheTraceWithItsReason(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.fake.PlanText, l.fake.Plan = nil, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: failed}} }
	l.worker()
	step := agentStep("plan", "go")
	step.MaxAttempts = 2
	def := graph("plan", stage(step, 1, to(ir.End)))
	def.Name = l.queue
	id := "run/ns/" + l.queue
	steps := func(status string) func() float64 {
		return growth(t, "kw_steps_total", map[string]string{"workflow": def.Name, "step": "plan", "status": status, "failure_type": engine.ErrAgentFailed})
	}
	retried, ended := steps("retried"), steps("failed")
	if _, err := engine.StartRun(t.Context(), l.Client, l.queue, engine.DispatchTarget{WorkflowID: id, Run: engine.RunInput{Definition: def}}); err != nil {
		t.Fatal(err)
	}
	if err := l.GetWorkflow(t.Context(), id, "").Get(t.Context(), nil); engine.ErrorType(err) != engine.ErrAgentFailed {
		t.Fatalf("err = %v, want %s", err, engine.ErrAgentFailed)
	}
	if r, f := retried(), ended(); r != 1 || f != 1 {
		t.Errorf("counted %v retried attempts and %v failed steps, want one of each", r, f)
	}
	run := map[string]string{"kworkflow.namespace": "ns", "kworkflow.workflow": def.Name, "kworkflow.run": id, "kworkflow.failure.type": engine.ErrAgentFailed}
	with := func(more ...string) map[string]string {
		out := maps.Clone(run)
		for i := 0; i < len(more); i += 2 {
			out[more[i]] = more[i+1]
		}
		return out
	}
	root := l.ended("RunWorkflow:"+engine.RunWorkflowName, run)
	if s := l.ended("step failed", with("kworkflow.step", "plan", "kworkflow.visit", "1")); s.Parent().SpanID() != root.SpanContext().SpanID() {
		t.Error("the step failed span is not under its run's")
	}
	wait := l.ended("wait to try again", with("kworkflow.step", "plan", "kworkflow.visit", "1", "kworkflow.attempt", "1"))
	if took := wait.EndTime().Sub(wait.StartTime()); wait.Parent().SpanID() != root.SpanContext().SpanID() || took < 7*time.Second || wait.Status().Code == codes.Error {
		t.Errorf("the span of the wait took %s, with the status %v, under %s", took, wait.Status(), wait.Parent().SpanID())
	}
	for attempt := 1; attempt <= 2; attempt++ {
		s := l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, with("kworkflow.step", "plan", "kworkflow.visit", "1", "kworkflow.attempt", strconv.Itoa(attempt)))
		if got, want := attr(s, "kworkflow.agent.context_id"), fmt.Sprintf("ctx-%d", attempt-1); got != want {
			t.Errorf("attempt %d: the span's session is %q, want %q", attempt, got, want)
		}
		i := slices.IndexFunc(l.spans.Ended(), func(a sdktrace.ReadOnlySpan) bool {
			return a.Name() == "kagent.SendMessage" && linked(s, a.SpanContext()) && attr(s, "kworkflow.agent.trace_id") == a.SpanContext().TraceID().String()
		})
		if i < 0 {
			t.Errorf("attempt %d: the span doesn't lead to the agent's trace: %v", attempt, s.Links())
		}
	}
	l.replay(id)
}

// A worker that takes over a run replays it, and must not add the span again.
func TestAReplayAddsNoFailedStep(t *testing.T) {
	// Not parallel, because PurgeStickyWorkflowCache takes the runs of every test out of the cache.
	l := newCallLab(t, nil)
	var ready atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: failed}}
		}
		return until(&ready)(i)
	}
	stop := l.worker()
	both := ir.Step{Name: "both", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: time.Hour, Parallel: &ir.ParallelStep{
		ContinueOnFailure: true, Branches: [][]ir.Step{{agentStep("plan", "go")}},
	}}
	run := l.start(definition(both, agentStep("after", "go")), nil)
	eventually(t, "the second step", func() bool { return len(l.fake.Opens()) == 2 })
	stop()
	worker.PurgeStickyWorkflowCache()
	l.worker()
	ready.Store(true)
	l.result(run)
	n := 0
	for _, s := range l.spans.Ended() {
		if s.Name() == "step failed" && attr(s, "kworkflow.step") == "plan" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("the trace has %d step failed spans for plan, want 1", n)
	}
}

// Without its entry in failures, a type would read as StepFailed in Grafana.
func TestFailureTypesAreListed(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "types.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	// These refuse one answer or message and fail no step.
	refusals := []string{engine.ErrIneligible, engine.ErrAlreadyDecided, engine.ErrInvalidResponse, engine.ErrNoMoreMessages, engine.ErrApprovalOpen, engine.ErrApprovalOver, engine.ErrQueueFull, engine.ErrNothingToInterrupt, engine.ErrInterrupting, engine.ErrUnsigned}
	seen := 0
	ast.Inspect(f, func(n ast.Node) bool {
		c, ok := n.(*ast.ValueSpec)
		if !ok || !strings.HasPrefix(c.Names[0].Name, "Err") {
			return true
		}
		kind, err := strconv.Unquote(c.Values[0].(*ast.BasicLit).Value)
		if err != nil {
			t.Fatal(err)
		}
		if seen++; !slices.Contains(refusals, kind) && engine.KnownFailure(kind) != kind {
			t.Errorf("%s is not in failures", c.Names[0].Name)
		}
		return true
	})
	if got := engine.KnownFailure("wrapError"); got != engine.ErrStepFailed {
		t.Errorf("a Go error's type reads as %s, want %s", got, engine.ErrStepFailed)
	}
	if seen < 20 {
		t.Errorf("found %d failure types in types.go", seen)
	}
}
