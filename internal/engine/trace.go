package engine

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const tracerName = "github.com/kworkflow-dev/kworkflow/internal/engine"

const (
	namespaceAttr   = attribute.Key("kworkflow.namespace")
	workflowAttr    = attribute.Key("kworkflow.workflow")
	runAttr         = attribute.Key("kworkflow.run")
	eventAttr       = attribute.Key("kworkflow.event.id")
	stepAttr        = attribute.Key("kworkflow.step")
	fieldAttr       = attribute.Key("kworkflow.field")
	visitAttr       = attribute.Key("kworkflow.visit")
	attemptAttr     = attribute.Key("kworkflow.attempt")
	turnAttr        = attribute.Key("kworkflow.turn")
	askedByAttr     = attribute.Key("kworkflow.asked_by")
	interruptedAttr = attribute.Key("kworkflow.interrupted")
	failureAttr     = attribute.Key("kworkflow.failure.type")
	contextAttr     = attribute.Key("kworkflow.agent.context_id")
	leftAttr        = attribute.Key("kworkflow.agent.last_task")
	agentAttr       = attribute.Key("kworkflow.agent.trace_id")
)

// traceSpanKey is the workflow context key of the workflow's span.
type traceSpanKey struct{}

// NewTracingInterceptor traces a Temporal client's calls and its workers' workflows with
// tracer, or with the global provider's when tracer is nil. It leaves signals out: a mailbox
// and a lane outlive the run that opened them, so their signals to later runs would put
// those runs in the first run's trace.
func NewTracingInterceptor(tracer trace.Tracer) (interceptor.Interceptor, error) {
	return opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{
		Tracer: tracer, SpanContextKey: traceSpanKey{}, DisableSignalTracing: true,
		SpanStarter: func(ctx context.Context, t trace.Tracer, name string, opts ...trace.SpanStartOption) trace.Span {
			_, span := t.Start(ctx, name, opts...)
			if name == "RunActivity:AwaitTask" || name == "RunActivity:ShowStatus" {
				return pollSpan{span}
			}
			return span
		},
	})
}

// pollSpan is the span of an activity that ends each try with a benign error while an agent works, because Temporal then
// makes the next one. It records no exception for that error (TestAPollOfAWorkingAgentIsNoException).
type pollSpan struct{ trace.Span }

func (s pollSpan) RecordError(err error, opts ...trace.EventOption) {
	if e, ok := errors.AsType[*temporal.ApplicationError](err); !ok || e.Category() != temporal.ApplicationErrorCategoryBenign {
		s.Span.RecordError(err, opts...)
	}
}

type starter interface {
	ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
}

// newTrace starts a trace and links it with the span in ctx, both ways.
func newTrace(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	caller := trace.SpanFromContext(ctx)
	ctx, span := caller.TracerProvider().Tracer(tracerName).Start(ctx, name, trace.WithNewRoot(),
		trace.WithLinks(trace.Link{SpanContext: caller.SpanContext()}), trace.WithAttributes(attrs...))
	caller.AddLink(trace.Link{SpanContext: span.SpanContext(), Attributes: attrs})
	return ctx, span
}

// StartRun starts t's run on queue in a trace of its own, whatever t.Lane says. created is false
// when a run with its ID exists. The trace also links to t.Run.Traceparent, the event that a lane
// held the run for.
func StartRun(ctx context.Context, c starter, queue string, t DispatchTarget) (created bool, err error) {
	ctx, span := newTrace(ctx, "start run",
		namespaceAttr.String(t.Run.Definition.Namespace), workflowAttr.String(t.Run.Definition.Name), runAttr.String(t.WorkflowID))
	defer span.End()
	if t.Run.Traceparent != "" {
		span.AddLink(trace.Link{SpanContext: spanContext(t.Run.Traceparent)})
	}
	o := client.StartWorkflowOptions{
		ID:                                       t.WorkflowID,
		TaskQueue:                                queue,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}
	if t.Memo != nil {
		o.Memo = map[string]any{RunMemoField: *t.Memo}
	}
	_, err = c.ExecuteWorkflow(ctx, o, RunWorkflowName, t.Run)
	if _, dup := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); dup {
		return false, nil
	}
	return err == nil, err
}

func traceparent(sc trace.SpanContext) string {
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(context.Background(), sc), c)
	return c["traceparent"]
}

func spanContext(traceparent string) trace.SpanContext {
	return trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": traceparent}))
}

// workflowSpan is the span of the workflow that ctx runs, which records nothing without a
// tracing interceptor.
func workflowSpan(ctx workflow.Context) trace.Span {
	if span, ok := ctx.Value(traceSpanKey{}).(trace.Span); ok {
		return span
	}
	return trace.SpanFromContext(context.Background())
}

// traceMessage links an agent step's span to the trace of a message it sent the agent.
func traceMessage(ctx workflow.Context, sent TaskRef) {
	span := workflowSpan(ctx)
	span.SetAttributes(contextAttr.String(sent.ContextID))
	if sc := spanContext(sent.Traceparent); sc.IsValid() {
		span.SetAttributes(agentAttr.String(sc.TraceID().String()))
		span.AddLink(trace.Link{SpanContext: sc})
	}
}

// traceRefused adds an event that the filter of step's wait refused to the run's span.
func traceRefused(ctx workflow.Context, step, id string) {
	workflowSpan(ctx).AddEvent("event refused by the wait's filter", trace.WithAttributes(stepAttr.String(step), eventAttr.String(id)))
}

// traceLeftOut adds an event to the run's span for the text of field, which failed to evaluate.
func traceLeftOut(ctx workflow.Context, field string) {
	workflowSpan(ctx).AddEvent("a text failed to evaluate and is left out", trace.WithAttributes(fieldAttr.String(field)))
}

// traceEvent links the run's span to an event that step's wait returned. A mailbox's signals carry no
// span, so the event brings its own.
func traceEvent(ctx workflow.Context, step, traceparent string) {
	if sc := spanContext(traceparent); sc.IsValid() {
		workflowSpan(ctx).AddLink(trace.Link{SpanContext: sc, Attributes: []attribute.KeyValue{stepAttr.String(step)}})
	}
}

// traceStep adds a span, which ends now, for what failed in a step or for a wait after a failure.
// Temporal gives a step none, and only an agent's turns are workflows with a span of their own.
func (r *runner) traceStep(ctx workflow.Context, status codes.Code, name, step string, visit int, began time.Time, failure string, more ...attribute.KeyValue) {
	if workflow.IsReplaying(ctx) {
		return
	}
	run := workflowSpan(ctx)
	attrs := append([]attribute.KeyValue{
		namespaceAttr.String(r.in.Definition.Namespace), workflowAttr.String(r.in.Definition.Name), runAttr.String(r.id),
		stepAttr.String(step), failureAttr.String(failure),
	}, more...)
	if visit > 0 {
		attrs = append(attrs, visitAttr.Int(visit))
	}
	_, span := run.TracerProvider().Tracer(tracerName).Start(trace.ContextWithSpan(context.Background(), run), name,
		trace.WithTimestamp(began), trace.WithAttributes(attrs...))
	span.SetStatus(status, failure)
	span.End(trace.WithTimestamp(workflow.Now(ctx)))
}
