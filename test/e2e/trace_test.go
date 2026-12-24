//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kubeinterceptor "sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// traced wires tracing the way the binary does, with spans kept in memory.
func traced(t *testing.T) (*tracetest.SpanRecorder, client.Client) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	tracer, err := opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{SpanContextKey: engine.TraceSpanKey})
	if err != nil {
		t.Fatal(err)
	}
	return rec, testutil.Temporal(t, client.Options{HostPort: temporalAddr, Namespace: temporalNS, Interceptors: []interceptor.ClientInterceptor{tracer}})
}

// TestTraceFromWebhookToKagent follows one event from the gateway through real Temporal to
// the kagent call, which runs in its own trace linked to the run's. The Kubernetes side is
// faked.
func TestTraceFromWebhookToKagent(t *testing.T) {
	rec, tc := traced(t)
	withFake(t, tc, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "done"}} })

	name := fmt.Sprint("trace-", time.Now().UnixNano())
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(
		&corev1.Secret{ObjectMeta: sharedWith(meta, name), Data: map[string][]byte{"current": []byte(webhookKey)}},
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}},
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			Steps: []v1alpha1.Step{{Name: "analyze", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "agent"}, Message: "go"}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
		}},
	).Build()
	mux := http.NewServeMux()
	(&gateway.Gateway{Kube: kube, Temporal: tc, Logger: slog.Default()}).Routes(mux)

	req := signedWebhook(t, "/hooks/"+testNS+"/"+name, name, `{"action":"opened","number":1,"pull_request":{}}`)
	w := httptest.NewRecorder()
	otelhttp.NewHandler(mux, "server").ServeHTTP(w, req)
	var res gateway.Result
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil || res.Outcome != gateway.OutcomeAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	want := []string{
		"POST /hooks/{namespace}/{source}",
		"StartWorkflow:EventDispatch_v2",
		"RunWorkflow:EventDispatch_v2",
		"RunActivity:StartRuns",
		"RunWorkflow:WorkflowRun_v1",
		"RunWorkflow:AgentStep_v1",
		"RunActivity:SendOpening",
		"RunActivity:AwaitTask",
		"POST",
	}
	var missing []string
	defer func() {
		if t.Failed() {
			t.Logf("missing from the trace: %v", missing)
		}
	}()
	var ended []sdktrace.ReadOnlySpan
	var run trace.TraceID
	waitFor(t, time.Minute, "every span in the run's trace", func() bool {
		ended = rec.Ended()
		i := slices.IndexFunc(ended, func(s sdktrace.ReadOnlySpan) bool { return s.Name() == want[0] })
		if i < 0 {
			missing = want
			return false
		}
		run = ended[i].SpanContext().TraceID()
		missing = slices.DeleteFunc(slices.Clone(want), func(name string) bool {
			return slices.ContainsFunc(ended, func(s sdktrace.ReadOnlySpan) bool { return s.Name() == name && s.SpanContext().TraceID() == run })
		})
		return len(missing) == 0
	})

	opening := ended[slices.IndexFunc(ended, func(s sdktrace.ReadOnlySpan) bool {
		return s.Name() == "RunActivity:SendOpening" && s.SpanContext().TraceID() == run
	})]
	var agent string
	for _, a := range opening.Attributes() {
		if a.Key == "kworkflow.agent.trace_id" {
			agent = a.Value.AsString()
		}
	}
	i := slices.IndexFunc(ended, func(s sdktrace.ReadOnlySpan) bool { return s.Name() == "kagent.SendMessage" })
	if i < 0 {
		t.Fatal("no kagent.SendMessage span")
	}
	root := ended[i]
	if root.SpanContext().TraceID() == run || root.SpanContext().TraceID().String() != agent {
		t.Errorf("the opening went to kagent in trace %s, the run's trace is %s, and RunActivity:SendOpening names %q", root.SpanContext().TraceID(), run, agent)
	}
	if links := root.Links(); len(links) != 1 || links[0].SpanContext.SpanID() != opening.SpanContext().SpanID() {
		t.Errorf("kagent.SendMessage links = %v, want one to RunActivity:SendOpening", links)
	}
	if !slices.ContainsFunc(ended, func(s sdktrace.ReadOnlySpan) bool {
		return s.Name() == "POST" && s.Parent().SpanID() == root.SpanContext().SpanID()
	}) {
		t.Error("the opening's POST is not under kagent.SendMessage")
	}
}

// TestTraceFromAConversationMessageToKagent posts one conversation two messages, and follows
// each from its HTTP request to its turn's kagent call.
func TestTraceFromAConversationMessageToKagent(t *testing.T) {
	rec, tc := traced(t)
	withFake(t, tc, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "done"}} })
	agent := &unstructured.Unstructured{}
	agent.SetGroupVersionKind(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Agent"})
	agent.SetNamespace("ns")
	agent.SetName("agent")
	kube := fake.NewClientBuilder().WithObjects(agent).WithInterceptorFuncs(kubeinterceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			obj.(*authorizationv1.SubjectAccessReview).Status.Allowed = true
			return nil
		},
	}).Build()
	mux := http.NewServeMux()
	(&inbox.Inbox{Temporal: tc, Tokens: inbox.Tokens{"alice-token": {User: "alice"}}, Logger: slog.Default(),
		Conversations: &inbox.Conversations{Temporal: tc, Agents: kube, Access: &inbox.Impersonators{Kube: kube}}}).Routes(mux)
	path := fmt.Sprintf("/v1/conversations/ns/agent/trace-%d/messages", time.Now().UnixNano())
	want := []string{
		"POST /v1/conversations/{namespace}/{agent}/{key}/messages",
		"UpdateWithStartWorkflow:message",
		"HandleUpdate:message",
		"StartChildWorkflow:AgentStep_v1",
		"RunWorkflow:AgentStep_v1",
		"RunActivity:SendOpening",
		"RunActivity:AwaitTask",
	}
	for i, text := range []string{"one", "two"} {
		ctx, send := otel.Tracer("test").Start(t.Context(), "send "+text)
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(fmt.Sprintf(`{"text": %q}`, text)))
		req.Header.Set("Authorization", "Bearer alice-token")
		otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
		w := httptest.NewRecorder()
		otelhttp.NewHandler(mux, "server").ServeHTTP(w, req)
		send.End()
		if w.Code != http.StatusAccepted {
			t.Fatalf("send %q: %d %s", text, w.Code, w.Body)
		}
		sent := send.SpanContext().TraceID()
		var missing []string
		var ended []sdktrace.ReadOnlySpan
		index := func(name string) int {
			return slices.IndexFunc(ended, func(s sdktrace.ReadOnlySpan) bool { return s.Name() == name && s.SpanContext().TraceID() == sent })
		}
		defer func() {
			if t.Failed() {
				t.Logf("message %q: missing from its trace: %v", text, missing)
			}
		}()
		waitFor(t, time.Minute, "every span of message "+text, func() bool {
			ended = rec.Ended()
			missing = slices.DeleteFunc(slices.Clone(want), func(name string) bool { return index(name) >= 0 })
			return len(missing) == 0
		})
		attrs := attribute.NewSet(ended[index(want[0])].Attributes()...)
		conversation, _ := attrs.Value("kworkflow.conversation")
		if i == 0 {
			t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), conversation.AsString(), "", "test over") })
		}
		if turn, _ := attrs.Value("kworkflow.turn"); !strings.HasPrefix(conversation.AsString(), "conv/ns/agent/") || turn.AsInt64() != int64(i+1) {
			t.Errorf("message %q: its request's span has conversation %q and turn %d", text, conversation.AsString(), turn.AsInt64())
		}
		opening := ended[index("RunActivity:SendOpening")]
		if !slices.ContainsFunc(ended, func(s sdktrace.ReadOnlySpan) bool {
			return s.Name() == "kagent.SendMessage" && len(s.Links()) == 1 && s.Links()[0].SpanContext.SpanID() == opening.SpanContext().SpanID()
		}) {
			t.Errorf("no kagent.SendMessage span links to the SendOpening of message %q", text)
		}
	}
}
