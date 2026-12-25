package authoring

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// checkAgents refuses an agent step or a policy's notifier whose agent would forward our
// kagent token to an MCP server or a model; the worker refuses to call it too. It refuses an agent
// step with no policy whose agent asks a person before some tool calls, because the engine
// fails such a step at its first approval. It refuses such an agent as a policy's notifier
// too, used by a step or not. engine.Activities.Remind starts the notifier and doesn't poll
// it, so a gated tool pauses it for an approval nobody is asked for. An agent can still ask
// a free-form question at run time, which nothing in its spec announces.
func checkAgents(ctx context.Context, kube client.Client, wf *v1alpha1.Workflow) error {
	var errs []error
	check := func(where, name, gatedFix string) {
		agent, err := kagent.ReadAgent(ctx, kube, wf.Namespace, name)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: read agent %s: %w", where, name, err))
			return
		}
		if agent == nil {
			return
		}
		if forwarding := agent.Forwarding(); len(forwarding) > 0 {
			errs = append(errs, fmt.Errorf("%s: agent %s would forward our kagent token to %s, which sets tokenPassthrough, and the worker refuses to call it; remove tokenPassthrough there, or use an agent that doesn't reach it",
				where, name, strings.Join(forwarding, ", ")))
		}
		if gated := gatedTools(agent.MCP); gatedFix != "" && len(gated) > 0 {
			errs = append(errs, fmt.Errorf("%s: agent %s asks a person before calling %s, and %s", where, name, strings.Join(gated, ", "), gatedFix))
		}
	}
	for _, step := range wf.Spec.AllSteps() {
		for _, s := range step.Leaves() {
			if s.Agent == nil {
				continue
			}
			fix := "the step has no policy to ask; give the step a policy from humanPolicies, or use an agent without approval-gated tools"
			if s.Agent.Policy != "" {
				fix = ""
			}
			where := "step " + s.Name
			if _, ok := wf.Spec.Stages[s.Name]; ok && s.Name == step.Name {
				where = "stage " + s.Name
			}
			check(where, s.Agent.AgentRef.Name, fix)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(wf.Spec.HumanPolicies)) {
		if remind := wf.Spec.HumanPolicies[name].Remind; remind != nil {
			check("humanPolicies."+name+".remind", remind.AgentRef.Name, "a reminder has no policy to ask; use a notifier without approval-gated tools")
		}
	}
	if c := wf.Spec.Conversation; c != nil && c.Agent != nil {
		check("conversation.agent", c.Agent.Name, "its answers in the thread have no policy to ask; use an agent without tools")
	}
	return errors.Join(errs...)
}

// gatedTools lists the tools the bindings ask approval for. A gated binding with no tool
// list gates every tool of its server.
func gatedTools(bindings []kagent.MCPBinding) []string {
	var gated []string
	for _, b := range bindings {
		if !b.RequireApproval {
			continue
		}
		tools := b.Tools
		if len(tools) == 0 {
			tools = []string{"every tool of " + b.Server.Name}
		}
		for _, tool := range tools {
			gated = append(gated, tool+b.Via)
		}
	}
	return gated
}
