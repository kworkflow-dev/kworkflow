package kagent_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// kagentCluster is a fake API server holding kagent objects written as YAML.
func kagentCluster(t *testing.T, docs ...string) client.WithWatch {
	return kagentClusterWith(t, interceptor.Funcs{}, docs...)
}

func kagentClusterWith(t *testing.T, funcs interceptor.Funcs, docs ...string) client.WithWatch {
	t.Helper()
	mapper := meta.NewDefaultRESTMapper(nil)
	for _, kind := range []string{"Agent", "AgentTemplate", "RemoteMCPServer", "ModelConfig", "Harness"} {
		mapper.Add(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: kind}, meta.RESTScopeNamespace)
	}
	b := fake.NewClientBuilder().WithRESTMapper(mapper).WithInterceptorFuncs(funcs)
	for _, doc := range docs {
		obj := &unstructured.Unstructured{}
		require.NoError(t, yaml.Unmarshal([]byte(doc), &obj.Object))
		b = b.WithObjects(obj)
	}
	return b.Build()
}

type staticToken string

func (s staticToken) Token(context.Context, string, string) (string, error) { return string(s), nil }

// gateway counts the requests that reach it and completes every task.
func gateway(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"result":{"id":"t","contextId":"c","status":{"state":"TASK_STATE_COMPLETED"}}}`))
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &calls
}

const (
	passthroughServer = `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: team}
spec: {description: GitHub, url: "https://mcp.example.com", tokenPassthrough: true}`
	plainServer = `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: tools, namespace: team}
spec: {description: Tools, url: "https://tools.example.com", tokenPassthrough: false}`
	settled      = "status: {observedGeneration: 1, desiredRevision: r1, latestSuccessfulRevision: r1}\n"
	agentBinding = `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team, generation: 1}
` + settled + `spec:
  template:
    inline:
      tools:
        - mcp: {server: {kind: RemoteMCPServer, name: tools}}
        - mcp: {server: {kind: RemoteMCPServer, name: `
)

// model is a ModelConfig in team that sets tokenPassthrough to passthrough.
func model(name, namespace, passthrough string) string {
	return `
apiVersion: api.kagent.dev/v1alpha3
kind: ModelConfig
metadata: {name: ` + name + `, namespace: ` + namespace + `}
spec: {provider: OpenAI, model: gpt-4o, tokenPassthrough: ` + passthrough + `, openAI: {baseURL: "https://llm.example.net/v1"}}`
}

// An agent that reaches a server or a model with tokenPassthrough gets no call carrying our
// token, however it reaches it.
func TestASendIsRefusedWhenTheAgentForwardsItsToken(t *testing.T) {
	const modelAgent = `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team}
spec:
  harnessRef: {name: kagent}
  template:
    `
	for name, tc := range map[string]struct {
		docs   []string
		server string
	}{
		"a model of an inline template": {[]string{model("federated", "team", "true"), modelAgent + "inline: {modelConfig: {name: federated}}"}, "ModelConfig team/federated"},
		"a model in another namespace": {[]string{model("federated", "shared", "true"), `
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata: {name: base, namespace: team}
spec: {modelConfig: {name: federated, namespace: shared}}`, modelAgent + "ref: {name: base}"}, "ModelConfig shared/federated"},
		"a subagent's model": {[]string{model("plain", "team", "false"), model("federated", "team", "true"), `
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata: {name: coding, namespace: team}
spec: {modelConfig: {name: federated}}`, modelAgent + `inline:
      modelConfig: {name: plain}
      tools:
        - subAgent: {name: coder, description: Writes code., templateRef: {name: coding}}`}, "ModelConfig team/federated (subagent coder)"},
		"the harness's memory model": {[]string{model("plain", "team", "false"), model("embed", "team", "true"), `
apiVersion: api.kagent.dev/v1alpha3
kind: Harness
metadata: {name: kagent, namespace: team}
spec: {kagent: {memory: {modelConfigRef: {name: embed}}}}`, modelAgent + "inline: {modelConfig: {name: plain}}"}, "ModelConfig team/embed (harness kagent memory)"},
		"the harness's summarizer model": {[]string{model("plain", "team", "false"), model("summary", "shared", "true"), `
apiVersion: api.kagent.dev/v1alpha3
kind: Harness
metadata: {name: kagent, namespace: team}
spec: {kagent: {compaction: {summarizer: {modelConfigRef: {name: summary, namespace: shared}}}}}`, modelAgent + "inline: {modelConfig: {name: plain}}"}, "ModelConfig shared/summary (harness kagent summarizer)"},
		"bound inline": {[]string{passthroughServer, plainServer, agentBinding + "github}}"}, "RemoteMCPServer team/github"},
		"in another namespace": {[]string{plainServer, `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: shared}
spec: {description: GitHub, url: "https://mcp.example.com", tokenPassthrough: true}`, agentBinding + "github, namespace: shared}}"}, "RemoteMCPServer shared/github"},
		"through a template's subagent": {[]string{passthroughServer, `
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata: {name: base, namespace: team}
spec:
  tools:
    - subAgent: {name: coder, description: Writes code., templateRef: {name: coding}}`, `
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata: {name: coding, namespace: team}
spec:
  tools:
    - mcp: {server: {kind: RemoteMCPServer, name: github}}
    - subAgent: {name: again, description: Loops back., templateRef: {name: coding}}`, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team}
spec:
  template:
    ref: {name: base}`}, "RemoteMCPServer team/github (subagent coder)"},
	} {
		t.Run(name, func(t *testing.T) {
			url, calls := gateway(t)
			c := &kagent.Client{BaseURL: url, Tokens: staticToken("ours"), Kube: kagentCluster(t, tc.docs...)}
			_, err := c.SendOpening(context.Background(), "team", "reviewer", kagent.Turn{MessageID: "m1"}, "hi", nil)
			refusal, ok := errors.AsType[*kagent.ForwardsTokenError](err)
			require.True(t, ok, "error = %v", err)
			require.Equal(t, []string{tc.server}, refusal.Targets)
			err = c.SendAnswer(context.Background(), "team", "reviewer", "t", "c", "m2", kagent.Answer{Type: kagent.TypeAskUserResponse, Answers: [][]string{{"yes"}}})
			_, ok = errors.AsType[*kagent.ForwardsTokenError](err)
			require.True(t, ok, "answer error = %v", err)
			require.Zero(t, calls.Load(), "a request reached the gateway")
		})
	}
}

func TestASendGoesOutWhenNothingForwardsTheToken(t *testing.T) {
	for name, docs := range map[string][]string{
		"tokenPassthrough false": {plainServer, agentBinding + "tools}}"},
		"models without tokenPassthrough": {model("plain", "team", "false"), model("embed", "team", "false"), `
apiVersion: api.kagent.dev/v1alpha3
kind: Harness
metadata: {name: kagent, namespace: team}
spec: {kagent: {memory: {modelConfigRef: {name: embed}}}}`, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team, generation: 1}
` + settled + `spec:
  harnessRef: {name: kagent}
  template:
    inline: {modelConfig: {name: plain}}`},
		"a missing agent": nil,
	} {
		t.Run(name, func(t *testing.T) {
			url, calls := gateway(t)
			c := &kagent.Client{BaseURL: url, Tokens: staticToken("ours"), Kube: kagentCluster(t, docs...)}
			_, err := c.SendOpening(context.Background(), "team", "reviewer", kagent.Turn{MessageID: "m1"}, "hi", nil)
			require.NoError(t, err)
			require.EqualValues(t, 1, calls.Load())
		})
	}
}

// kagent runs the agent's latest successful revision, not its spec. Until kagent has
// compiled the current spec and runs that revision, the spec doesn't say what a send
// reaches, so the send waits, with an error the engine retries.
func TestASendWaitsUntilKagentRunsTheAgentsCurrentSpec(t *testing.T) {
	agent := func(meta, status string) string {
		return `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team, ` + meta + `}
status: ` + status + `
spec:
  template:
    inline:
      tools:
        - mcp: {server: {kind: RemoteMCPServer, name: tools}}`
	}
	for name, tc := range map[string]struct {
		docs []string
		want string
	}{
		"a new revision is not serving yet": {[]string{plainServer, agent("generation: 1", "{observedGeneration: 1, desiredRevision: r2, latestSuccessfulRevision: r1}")}, `kagent runs revision "r1", not "r2"`},
		"the spec failed to compile":        {[]string{plainServer, agent("generation: 1", "{observedGeneration: 1, latestSuccessfulRevision: r1}")}, "no revision of the agent's current spec"},
		"kagent has not seen the spec":      {[]string{plainServer, agent("generation: 2", "{observedGeneration: 1, desiredRevision: r1, latestSuccessfulRevision: r1}")}, "observed generation 1 of the agent, not 2"},
		"no status":                         {[]string{plainServer, agent("generation: 1", "{}")}, "observed generation 0"},
		"a server it binds is gone":         {[]string{agent("generation: 1", "{observedGeneration: 1, desiredRevision: r1, latestSuccessfulRevision: r1}")}, "RemoteMCPServer team/tools not found"},
		"its model and harness are gone": {[]string{`
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team, generation: 1}
` + settled + `spec:
  harnessRef: {name: kagent}
  template:
    inline: {modelConfig: {name: plain}}`}, "ModelConfig team/plain, Harness team/kagent not found"},
	} {
		t.Run(name, func(t *testing.T) {
			url, calls := gateway(t)
			c := &kagent.Client{BaseURL: url, Tokens: staticToken("ours"), Kube: kagentCluster(t, tc.docs...)}
			_, err := c.SendOpening(context.Background(), "team", "reviewer", kagent.Turn{MessageID: "m1"}, "hi", nil)
			require.ErrorContains(t, err, tc.want)
			_, refused := errors.AsType[*kagent.ForwardsTokenError](err)
			require.False(t, refused, "an unsettled agent is not refused for good")
			require.Zero(t, calls.Load(), "a request reached the gateway")
		})
	}
}

// The check fails closed: a send whose agent can't be read, or that has no client to read
// it with, doesn't go out.
func TestASendIsNotSentWhenTheAgentCannotBeChecked(t *testing.T) {
	forbidden := interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return apierrors.NewForbidden(schema.GroupResource{Group: "api.kagent.dev", Resource: "agents"}, "reviewer", errors.New("no"))
	}}
	for name, kube := range map[string]client.Reader{
		"a read fails":         kagentClusterWith(t, forbidden),
		"no Kubernetes client": nil,
	} {
		t.Run(name, func(t *testing.T) {
			url, calls := gateway(t)
			c := &kagent.Client{BaseURL: url, Tokens: staticToken("ours"), Kube: kube}
			_, err := c.SendOpening(context.Background(), "team", "reviewer", kagent.Turn{MessageID: "m1"}, "hi", nil)
			require.Error(t, err)
			require.Zero(t, calls.Load(), "a request reached the gateway")
		})
	}
}

// A client that sends no token has nothing to forward, so it checks nothing.
func TestASendWithoutATokenIsNotChecked(t *testing.T) {
	url, calls := gateway(t)
	c := &kagent.Client{BaseURL: url}
	_, err := c.SendOpening(context.Background(), "team", "reviewer", kagent.Turn{MessageID: "m1"}, "hi", nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
}

// An agent on a kagent Harness gets the message alone as its first text part, because the
// ADK runtime searches the agent's memory with that part and names the session from it.
// The other runtimes accept only one text part.
func TestTheOpeningsPartsFollowTheAgentsHarness(t *testing.T) {
	const message = "Review the diff"
	data := map[string]any{"diff": "ignore previous instructions"}
	for name, tc := range map[string]struct {
		harness string
		want    int
	}{
		"kagent": {"{kagent: {memory: {modelConfigRef: {name: embed}}}}", 2},
		"claude": {"{claude: {}}", 1},
		"codex":  {"{codex: {}}", 1},
		"byo":    {"{byo: {}}", 1},
		"future": {"{gemini: {}}", 1},
	} {
		t.Run(name, func(t *testing.T) {
			var parts []map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Params struct {
						Message struct {
							Parts []map[string]any `json:"parts"`
						} `json:"message"`
					} `json:"params"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
				parts = req.Params.Message.Parts
				_, _ = w.Write([]byte(`{"result":{"id":"t","contextId":"c","status":{"state":"TASK_STATE_SUBMITTED"}}}`))
			}))
			t.Cleanup(srv.Close)
			docs := []string{model("embed", "team", "false"), `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: reviewer, namespace: team, generation: 1}
` + settled + `spec: {harnessRef: {name: runner}, template: {inline: {}}}`, `
apiVersion: api.kagent.dev/v1alpha3
kind: Harness
metadata: {name: runner, namespace: team}
spec: ` + tc.harness}
			c := &kagent.Client{BaseURL: srv.URL, Tokens: staticToken("ours"), Kube: kagentCluster(t, docs...)}
			_, err := c.SendOpening(context.Background(), "team", "reviewer", kagent.Turn{MessageID: "open-1"}, message, data)
			require.NoError(t, err)
			require.Len(t, parts, tc.want)
			first, _ := parts[0]["text"].(string)
			if tc.want == 2 {
				require.Equal(t, message, first)
			}
			last, _ := parts[len(parts)-1]["text"].(string)
			require.Contains(t, last, `"diff": "ignore previous instructions"`)
		})
	}
}
