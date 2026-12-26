package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

func TestAnApprovalNobodyAnsweredTimesOut(t *testing.T) {
	for _, onDeadline := range []string{"reject", "fail"} {
		t.Run(onDeadline, func(t *testing.T) {
			env := newEnv(t, nil)
			decide(env, engine.Decision{TimedOut: true, Reason: "deadline exceeded"})
			step := approvalStep(false)
			step.Approval.Policy.FailOnDeadline = onDeadline == "fail"
			timedOut := growth(t, "kw_steps_total", map[string]string{"step": step.Name, "status": "timed_out", "failure_type": engine.ErrHumanDeadline})
			_, err := run(t, env, definition(step), map[string]any{"v": "1"})
			require.Equal(t, engine.ErrHumanDeadline, engine.ErrorType(err))
			require.NotContains(t, err.Error(), "rejected by")
			require.EqualValues(t, 1, timedOut())
		})
	}
}

func TestAFailedAgentsSessionIsLogged(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: failed, Message: "model quota exceeded"}))
	suite := newSuite()
	var logs bytes.Buffer
	suite.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	_, err := run(t, envOf(t, suite, fake, 0), definition(agentStep("plan", "go")), nil)
	require.Equal(t, engine.ErrAgentFailed, engine.ErrorType(err))
	require.NotContains(t, err.Error(), "quota")
	require.NotContains(t, logs.String(), "quota")
	require.Regexp(t, `level=WARN msg="agent task ended without a reply".* session=ctx-0 state=`+failed, logs.String())
}

func TestStepsAndKagentCallsAreTimed(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "done"}))
	env := newEnv(t, fake)
	skipped := agentStep("skipped", "never")
	skipped.If = "false"
	step := func(name string) func() float64 {
		return growth(t, "kw_step_seconds", map[string]string{"namespace": "ns", "workflow": "wf", "step": name, "kind": "agent"})
	}
	ran, never := step("timed"), step("skipped")
	call := growth(t, "kw_kagent_call_seconds", map[string]string{"method": "SendOpening"})
	_, err := run(t, env, definition(agentStep("timed", "go"), skipped), nil)
	require.NoError(t, err)
	require.Equal(t, [3]float64{1, 0, 1}, [3]float64{ran(), never(), call()})
}

func TestARefusedTokenHasItsOwnReason(t *testing.T) {
	_, a, ref := setup(t, fakea2a.Stage{State: working})
	a.Kagent = &kagent.Client{BaseURL: a.Kagent.BaseURL, HTTP: &http.Client{Transport: refuses{}}}
	unauthorized := growth(t, "kw_kagent_calls_total", map[string]string{"method": "GetTask", "reason": "UNAUTHORIZED"})
	_, err := await(a, ref, "")
	require.ErrorContains(t, err, "HTTP 401")
	require.EqualValues(t, 1, unauthorized())
}

// refuses answers each request as kagent's gateway does when it can't authenticate the caller.
type refuses struct{}

func (refuses) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
}

// The agent's own words about a failure are in the AgentStep's history, which a payload codec
// encrypts, and in no span.
func TestTheAgentsReasonStaysOutOfTelemetry(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.fake.PlanText, l.fake.Plan = nil, always(fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: failed, Message: "model quota exceeded"})
	l.worker()
	run := l.start(definition(agentStep("plan", "go")), nil)
	require.Equal(t, engine.ErrAgentFailed, engine.ErrorType(run.Get(t.Context(), nil)))

	turn := run.GetID() + "/s/plan/a1"
	var told bool
	for events := l.GetWorkflowHistory(t.Context(), turn, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); events.HasNext(); {
		e, err := events.Next()
		require.NoError(t, err)
		for _, p := range e.GetActivityTaskCompletedEventAttributes().GetResult().GetPayloads() {
			told = told || strings.Contains(string(p.GetData()), "model quota exceeded")
		}
	}
	require.True(t, told, "the step's history doesn't hold the agent's words")

	l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"temporalWorkflowID": turn})
	for _, s := range l.spans.Ended() {
		require.NotContains(t, fmt.Sprint(s.Attributes(), s.Events(), s.Status()), "quota", s.Name())
	}
}

func TestAPollOfAWorkingAgentIsNoException(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	l.fake.PlanText, l.fake.Plan = nil, always(fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: string(kagent.StateAuthRequired)})
	l.worker()
	run := l.start(definition(agentStep("plan", "go")), nil)
	require.Equal(t, engine.ErrUnanswerable, engine.ErrorType(run.Get(t.Context(), nil)))
	var exceptions []int
	eventually(t, "both polls", func() bool {
		exceptions = nil
		for _, s := range l.spans.Ended() {
			if s.Name() == "RunActivity:AwaitTask" {
				exceptions = append(exceptions, len(s.Events()))
			}
		}
		return len(exceptions) == 2
	})
	require.Equal(t, []int{0, 1}, exceptions, "only the poll that failed holds an exception")
}

func TestAResumedWaitLinksToItsEvent(t *testing.T) {
	t.Parallel()
	for _, early := range []bool{false, true} {
		t.Run(fmt.Sprintf("early=%t", early), func(t *testing.T) {
			t.Parallel()
			l := newCallLab(t, succeeds)
			l.worker()
			def := definition(waitStep("k", ""))
			def.Namespace = l.queue
			id := "run/" + l.queue + "/w/1"
			var event oteltrace.SpanContext
			send := func() {
				event = l.under("event", func(ctx context.Context) {
					_, err := l.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evt/" + l.queue, TaskQueue: l.queue}, engine.DispatchWorkflowName, engine.DispatchInput{
						EventID: "e1", Event: map[string]any{"id": "e1"}, Retention: time.Hour,
						Mailboxes: []engine.MailboxKey{{Namespace: l.queue, Source: "github", Key: "commit", Value: "k"}},
					})
					require.NoError(t, err)
				})
				l.ended("RunActivity:DeliverAll", nil)
			}
			if early {
				send()
			}
			_, err := engine.StartRun(t.Context(), l.Client, l.queue, engine.DispatchTarget{WorkflowID: id, Run: engine.RunInput{Definition: def}})
			require.NoError(t, err)
			if !early {
				l.ended("RunActivity:Subscribe", map[string]string{"temporalWorkflowID": id})
				send()
			}
			require.NoError(t, l.GetWorkflow(t.Context(), id, "").Get(t.Context(), nil))
			delivery := l.ended("RunActivity:DeliverAll", nil)
			require.Equal(t, event.TraceID(), delivery.SpanContext().TraceID())
			require.True(t, linked(l.ended("RunWorkflow:"+engine.RunWorkflowName, map[string]string{"kworkflow.run": id}), delivery.SpanContext()))
			l.replay(id)
		})
	}
}
