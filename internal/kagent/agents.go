package kagent

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// An Agent's template is spec.template.inline, or the AgentTemplate that
// spec.template.ref names. Its Harness adds models for memory and compaction.
var (
	agentGVK    = schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Agent"}
	templateGVK = schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "AgentTemplate"}
	serverGVK   = schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "RemoteMCPServer"}
	modelGVK    = schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "ModelConfig"}
	harnessGVK  = schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Harness"}
)

// Agent is what an agent's runtime reaches with the bearer token of the call that runs it,
// read from its spec and the objects the spec names.
type Agent struct {
	MCP    []MCPBinding
	Models []ModelBinding
	// KagentHarness says the agent's Harness is of kind kagent, which runs kagent's ADK
	// runtime.
	KagentHarness bool
	// missing describes each object the spec names that doesn't exist.
	missing []string
	// unsettled says why kagent may not run a revision compiled from this spec, or is empty.
	unsettled string
}

// MCPBinding is an MCP tool binding an agent reaches, directly or through the subagents it
// binds, which run in its runtime with its caller's token.
type MCPBinding struct {
	// Server is the RemoteMCPServer the binding names.
	Server client.ObjectKey
	// Tools are the tools it selects. Empty selects every tool of the server.
	Tools           []string
	RequireApproval bool
	// Via names the subagents it was reached through, as " (subagent name)" for each.
	Via string
	// Forwards is set when the server sets spec.tokenPassthrough.
	Forwards bool
}

// ModelBinding is a ModelConfig the agent's runtime calls.
type ModelBinding struct {
	Config client.ObjectKey
	// Via says what uses it, such as " (subagent name)" or " (harness name memory)".
	Via string
	// Forwards is set when the ModelConfig sets spec.tokenPassthrough.
	Forwards bool
}

// Forwarding describes each object that kagent sends the agent's caller's token to.
func (a *Agent) Forwarding() []string {
	var out []string
	for _, b := range a.MCP {
		if b.Forwards {
			out = append(out, "RemoteMCPServer "+b.Server.String()+b.Via)
		}
	}
	for _, m := range a.Models {
		if m.Forwards {
			out = append(out, "ModelConfig "+m.Config.String()+m.Via)
		}
	}
	return out
}

// Settled returns an error unless kagent runs the agent from its current spec: kagent has
// observed the spec's generation, compiled it, and made that revision the one new sessions
// pin, and every object the spec names exists. Until then the revision that runs may differ
// from what the spec says. kagent recompiles when a named object changes without changing
// the Agent's generation, so a change made moments ago can still be unobserved.
func (a *Agent) Settled() error {
	var problems []string
	if a.unsettled != "" {
		problems = append(problems, a.unsettled)
	}
	if len(a.missing) > 0 {
		problems = append(problems, strings.Join(a.missing, ", ")+" not found")
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(strings.Join(problems, "; "))
}

// ReadAgent reads an agent and the objects it names. A missing agent returns nil: kagent
// has no revision of it to run.
func ReadAgent(ctx context.Context, kube client.Reader, namespace, name string) (*Agent, error) {
	obj, err := getKagent(ctx, kube, agentGVK, client.ObjectKey{Namespace: namespace, Name: name})
	if obj == nil {
		return nil, err
	}
	w := &agentWalk{kube: kube, namespace: namespace, seen: map[string]bool{}, agent: &Agent{unsettled: unsettled(obj)}}
	if ref, ok, _ := unstructured.NestedString(obj.Object, "spec", "template", "ref", "name"); ok {
		err = w.template(ctx, ref, "")
	} else {
		inline, _, _ := unstructured.NestedMap(obj.Object, "spec", "template", "inline")
		err = w.spec(ctx, inline, "")
	}
	if err != nil {
		return nil, err
	}
	if harness, ok, _ := unstructured.NestedString(obj.Object, "spec", "harnessRef", "name"); ok {
		if err := w.harness(ctx, harness); err != nil {
			return nil, err
		}
	}
	return w.agent, nil
}

// unsettled compares the Agent's status with its generation. kagent sets desiredRevision
// to the revision compiled from the current spec, empty when it fails to compile, and
// latestSuccessfulRevision to the revision a new session pins.
func unsettled(agent *unstructured.Unstructured) string {
	observed, _, _ := unstructured.NestedInt64(agent.Object, "status", "observedGeneration")
	desired, _, _ := unstructured.NestedString(agent.Object, "status", "desiredRevision")
	latest, _, _ := unstructured.NestedString(agent.Object, "status", "latestSuccessfulRevision")
	switch {
	case observed != agent.GetGeneration():
		return fmt.Sprintf("kagent has observed generation %d of the agent, not %d", observed, agent.GetGeneration())
	case desired == "":
		return "kagent has no revision of the agent's current spec"
	case latest != desired:
		return fmt.Sprintf("kagent runs revision %q, not %q of the current spec", latest, desired)
	}
	return ""
}

// agentWalk reads each AgentTemplate once, so a template that binds itself as a subagent
// ends the walk
// (the case "through a template's subagent" in TestASendIsRefusedWhenTheAgentForwardsItsToken).
type agentWalk struct {
	kube      client.Reader
	namespace string
	seen      map[string]bool
	agent     *Agent
}

func (w *agentWalk) template(ctx context.Context, name, via string) error {
	if w.seen[name] {
		return nil
	}
	w.seen[name] = true
	key := client.ObjectKey{Namespace: w.namespace, Name: name}
	tmpl, err := getKagent(ctx, w.kube, templateGVK, key)
	if err != nil {
		return fmt.Errorf("read AgentTemplate %s: %w", key, err)
	}
	if tmpl == nil {
		w.agent.missing = append(w.agent.missing, "AgentTemplate "+key.String())
		return nil
	}
	spec, _, _ := unstructured.NestedMap(tmpl.Object, "spec")
	return w.spec(ctx, spec, via)
}

// spec reads a template's model and tools.
func (w *agentWalk) spec(ctx context.Context, spec map[string]any, via string) error {
	if model, ok, _ := unstructured.NestedMap(spec, "modelConfig"); ok {
		if err := w.model(ctx, model, via); err != nil {
			return err
		}
	}
	tools, _, _ := unstructured.NestedSlice(spec, "tools")
	for _, t := range tools {
		binding, _ := t.(map[string]any)
		if ref, ok, _ := unstructured.NestedString(binding, "subAgent", "templateRef", "name"); ok {
			sub, _, _ := unstructured.NestedString(binding, "subAgent", "name")
			if err := w.template(ctx, ref, via+" (subagent "+sub+")"); err != nil {
				return err
			}
			continue
		}
		name, _, _ := unstructured.NestedString(binding, "mcp", "server", "name")
		namespace, _, _ := unstructured.NestedString(binding, "mcp", "server", "namespace")
		if namespace == "" {
			namespace = w.namespace
		}
		key := client.ObjectKey{Namespace: namespace, Name: name}
		server, err := getKagent(ctx, w.kube, serverGVK, key)
		if err != nil {
			return fmt.Errorf("read RemoteMCPServer %s: %w", key, err)
		}
		var forwards bool
		if server == nil {
			w.agent.missing = append(w.agent.missing, "RemoteMCPServer "+key.String())
		} else {
			forwards, _, _ = unstructured.NestedBool(server.Object, "spec", "tokenPassthrough")
		}
		selected, _, _ := unstructured.NestedStringSlice(binding, "mcp", "tools")
		gated, _, _ := unstructured.NestedBool(binding, "mcp", "requireApproval")
		w.agent.MCP = append(w.agent.MCP, MCPBinding{Server: key, Tools: selected, RequireApproval: gated, Via: via, Forwards: forwards})
	}
	return nil
}

// harness reads whether a Harness in the agent's namespace is of kind kagent, and the
// models it adds to the runtime.
func (w *agentWalk) harness(ctx context.Context, name string) error {
	key := client.ObjectKey{Namespace: w.namespace, Name: name}
	harness, err := getKagent(ctx, w.kube, harnessGVK, key)
	if err != nil {
		return fmt.Errorf("read Harness %s: %w", key, err)
	}
	if harness == nil {
		w.agent.missing = append(w.agent.missing, "Harness "+key.String())
		return nil
	}
	_, w.agent.KagentHarness, _ = unstructured.NestedFieldNoCopy(harness.Object, "spec", "kagent")
	for _, use := range []struct {
		name string
		path []string
	}{
		{"memory", []string{"spec", "kagent", "memory", "modelConfigRef"}},
		{"summarizer", []string{"spec", "kagent", "compaction", "summarizer", "modelConfigRef"}},
	} {
		if ref, ok, _ := unstructured.NestedMap(harness.Object, use.path...); ok {
			if err := w.model(ctx, ref, " (harness "+name+" "+use.name+")"); err != nil {
				return err
			}
		}
	}
	return nil
}

// model reads the ModelConfig a reference names. A reference with no namespace is in the
// agent's.
func (w *agentWalk) model(ctx context.Context, ref map[string]any, via string) error {
	name, _, _ := unstructured.NestedString(ref, "name")
	namespace, _, _ := unstructured.NestedString(ref, "namespace")
	if namespace == "" {
		namespace = w.namespace
	}
	key := client.ObjectKey{Namespace: namespace, Name: name}
	config, err := getKagent(ctx, w.kube, modelGVK, key)
	if err != nil {
		return fmt.Errorf("read ModelConfig %s: %w", key, err)
	}
	if config == nil {
		w.agent.missing = append(w.agent.missing, "ModelConfig "+key.String())
		return nil
	}
	forwards, _, _ := unstructured.NestedBool(config.Object, "spec", "tokenPassthrough")
	w.agent.Models = append(w.agent.Models, ModelBinding{Config: key, Via: via, Forwards: forwards})
	return nil
}

// AgentExists says whether kagent has the Agent.
func AgentExists(ctx context.Context, kube client.Reader, namespace, name string) (bool, error) {
	obj, err := getKagent(ctx, kube, agentGVK, client.ObjectKey{Namespace: namespace, Name: name})
	return obj != nil, err
}

// getKagent reads a kagent object, or returns nil with no error when it doesn't exist.
func getKagent(ctx context.Context, kube client.Reader, gvk schema.GroupVersionKind, key client.ObjectKey) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	if err := kube.Get(ctx, key, obj); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return obj, nil
}
