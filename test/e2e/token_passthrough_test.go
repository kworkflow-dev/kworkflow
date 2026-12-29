//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

type staticToken string

func (s staticToken) Token(context.Context, string, string) (string, error) { return string(s), nil }

// TestTokenPassthroughIsRefusedAtRunTime checks the worker against the agent as it is when
// a step runs, not when its workflow compiled: once the agent's MCP server sets
// tokenPassthrough, a run of the same definition fails before our token reaches kagent.
func TestTokenPassthroughIsRefusedAtRunTime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	tc := dial(t)
	gateway := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "reviewed"}}
	})
	t.Cleanup(gateway.Close)

	mapper := meta.NewDefaultRESTMapper(nil)
	for _, kind := range []string{"Agent", "AgentTemplate", "RemoteMCPServer", "ModelConfig", "Harness"} {
		mapper.Add(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: kind}, meta.RESTScopeNamespace)
	}
	server, agent := &unstructured.Unstructured{}, &unstructured.Unstructured{}
	for obj, doc := range map[*unstructured.Unstructured]string{server: `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: ns}
spec: {description: GitHub, url: "https://mcp.example.com"}`, agent: `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: agent, namespace: ns, generation: 1}
status: {observedGeneration: 1, desiredRevision: r1, latestSuccessfulRevision: r1}
spec:
  template:
    inline:
      tools:
        - mcp: {server: {kind: RemoteMCPServer, name: github}}`} {
		if err := yaml.Unmarshal([]byte(doc), &obj.Object); err != nil {
			t.Fatal(err)
		}
	}
	kube := fake.NewClientBuilder().WithRESTMapper(mapper).WithObjects(server, agent).Build()
	queue := queueWorker(t, ctx, tc, "passthrough-", &engine.Activities{Temporal: tc,
		Kagent: &kagent.Client{BaseURL: gateway.URL, HTTP: http.DefaultClient, Tokens: staticToken("worker"), Kube: kube}})

	in := agentRun(time.Minute)
	suffix := fmt.Sprint(time.Now().UnixNano())
	start := func(id string) error {
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, in)
		if err != nil {
			t.Fatal(err)
		}
		return run.Get(ctx, nil)
	}

	if err := start("passthrough-before-" + suffix); err != nil {
		t.Fatalf("a run before the server forwarded tokens: %v", err)
	}
	if n := len(gateway.Opens()); n != 1 {
		t.Fatalf("openings = %d, want 1", n)
	}

	if err := unstructured.SetNestedField(server.Object, true, "spec", "tokenPassthrough"); err != nil {
		t.Fatal(err)
	}
	if err := kube.Update(ctx, server); err != nil {
		t.Fatal(err)
	}
	err := start("passthrough-after-" + suffix)
	if app, ok := errors.AsType[*temporal.ApplicationError](err); !ok || app.Type() != engine.ErrForwardsToken {
		t.Fatalf("error = %v, want %s", err, engine.ErrForwardsToken)
	}
	if n := len(gateway.Opens()); n != 1 {
		t.Errorf("openings = %d: the refused step reached kagent", n)
	}
}
