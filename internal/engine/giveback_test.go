package engine_test

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestTheChecklistAfterAMessageAtAWaitsEnd reads the run while the coder answers a message that came between the end of
// the wait's second visit and the stage after it. Events go back to the wait, which then has nothing to report. A wait
// that ran out of time has nothing to give back.
func TestTheChecklistAfterAMessageAtAWaitsEnd(t *testing.T) {
	row := func(s engine.RunStatus) engine.StepState {
		return s.Steps[slices.IndexFunc(s.Steps, func(s engine.StepState) bool { return s.Name == "feedback" })]
	}
	during := func(start string, merged bool) engine.RunStatus {
		env := newEnv(t, crew())
		mb := newMailbox(env)
		mb.arrive(time.Hour, "7", comment("e1"))
		if merged {
			mb.arrive(3*time.Hour, "7", comment("merged"))
		}
		def := feedback("", 5)
		def.Start, def.MessagesTo, def.Stages[0].Report = start, []string{"code"}, "it was merged"
		def.Stages[0].Timeout, def.Stages[0].WaitEvent.ContinueOnTimeout = 5*time.Hour, true
		def.Stages[0].Next = append([]ir.Transition{when("steps.feedback.status == 'timed_out'", ir.End)}, def.Stages[0].Next...)
		at := 6 * time.Hour
		if merged {
			at = 3 * time.Hour
		}
		// Registered after the event and the wait's timer, the message comes after them.
		env.RegisterDelayedCallback(func() { tell(env, at-2*time.Hour, "thanks") }, 2*time.Hour)
		began := env.Now()
		var s engine.RunStatus
		env.SetOnChildWorkflowStartedListener(func(*workflow.Info, workflow.Context, converter.EncodedValues) {
			if env.Now().Sub(began) >= at {
				env.RegisterDelayedCallback(func() { s = queryStatus(t, env) }, 0)
			}
		})
		_, err := runWith(t, env, def)
		require.NoError(t, err)
		require.NotNil(t, s.Current())
		require.Equal(t, "code", s.Current().Name)
		return s
	}
	s := during("feedback", true)
	require.Equal(t, engine.StatusReplied, row(s).Status)
	require.Empty(t, row(s).Report)
	s = during("code", true)
	require.Equal(t, &engine.Return{From: "feedback", Visit: "feedback/2", Status: engine.StatusReplied}, s.Current().Back)
	require.Equal(t, engine.StatusTimedOut, row(during("feedback", false)).Status)
}

// TestTheRunsTraceHasAnEventOnce although the wait returns it again after a message.
func TestTheRunsTraceHasAnEventOnce(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tracer, err := engine.NewTracingInterceptor(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"))
	require.NoError(t, err)
	env := newEnv(t, crew())
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: testutil.DeadlockTimeout, Interceptors: []interceptor.WorkerInterceptor{tracer}})
	mb := newMailbox(env)
	mb.arrive(time.Hour, "7", comment("e1"))
	env.RegisterDelayedCallback(func() {
		w := forwarded(mb.paths[0], comment("merged"))
		w.Events[0].Traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		env.SignalWorkflow(engine.WaitEventSignal, w)
	}, 5*time.Hour)
	tell(env, 5*time.Hour, "thanks")
	def := feedback("", 5)
	def.MessagesTo = []string{"code"}
	res, err := runWith(t, env, def)
	require.NoError(t, err)
	require.Equal(t, 3, res.Steps["feedback"].Visits)
	links := 0
	for _, s := range spans.Ended() {
		if s.Name() == "RunWorkflow:"+engine.RunWorkflowName {
			links += len(s.Links())
		}
	}
	require.Equal(t, 1, links)
}
