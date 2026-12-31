package main

import (
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
)

// A process that the chart can run only once is a single point of failure. So each Deployment
// takes its number of pods from the values, spreads them over nodes, keeps one through a drain,
// and serves on while Kubernetes takes a pod out of its Service.
func TestEveryDeploymentCanRunMoreThanOnce(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	once := map[string]string{
		"authoring": "it keeps an agent's applies in line in memory",
		"temporal":  "the quickstart's Temporal keeps its state in memory",
	}
	// 3 is no default, so a number written in a template fails.
	const (
		common = "responseSigning.publicKeys={k},authoring.identity.agentTokensSecret=agent-tokens,controller.replicas=3,worker.replicas=3,server.replicas=3"
		tools  = `tools.enabled=true,tools.replicas=3,tools.servers[0].namespace=ci,tools.servers[0].server=s,tools.servers[0].url=http://s:80,tools.servers[0].tools={t},tools.egress[0].to[0].ipBlock.cidr=10.0.0.1/32`
	)
	renders := [][]string{
		{common, tools,
			"temporal.proxy.enabled=true,temporal.proxy.replicas=3,temporal.tls.certManager.issuerRef.name=ca",
			"slack.enabled=true,slack.tokensSecret=slack,server.inboxTokenReview.enabled=true,slack.mode=webhook,slack.webhook.replicas=3",
			"slack.agents.directMessages.namespace=kagent,slack.agents.directMessages.name=a",
			"authoring.gitops.enabled=true,authoring.gitops.replicas=3,authoring.gitops.repository=o/r,authoring.gitops.tokenSecret=gh"},
		{common, "authoring.enabled=true,authoring.policy.enabled=true,authoring.approvers.users={alice}"},
		{common, "quickstart.enabled=true"},
	}
	seen := map[string]bool{}
	for i, values := range renders {
		budgets := map[string]policyv1.PodDisruptionBudget{}
		for _, b := range chartObjects[policyv1.PodDisruptionBudget](t, "PodDisruptionBudget", "", values) {
			budgets[b.Name] = b
		}
		for _, d := range chartObjects[appsv1.Deployment](t, "Deployment", "", values) {
			name := strings.TrimPrefix(d.Name, "kw-")
			seen[name] = true
			quickstart := i == len(renders)-1
			if got := d.Spec.Template.Labels["app.kubernetes.io/instance"]; got != "kw" {
				t.Errorf("%s pods carry instance %q, want kw", name, got)
			}
			// A Deployment's selector can't change on upgrade, so it stays instance-free;
			// every mutable selector below matches the pod labels, instance included.
			selector := maps.Clone(d.Spec.Template.Labels)
			delete(selector, "app.kubernetes.io/instance")
			if !maps.Equal(d.Spec.Selector.MatchLabels, selector) {
				t.Errorf("%s Deployment selector %v, want its pod labels without the instance: %v", name, d.Spec.Selector.MatchLabels, selector)
			}
			if _, ok := once[name]; ok || quickstart {
				if *d.Spec.Replicas != 1 {
					t.Errorf("%s runs %d pods, want 1", name, *d.Spec.Replicas)
				}
				continue
			}
			if *d.Spec.Replicas != 3 {
				t.Errorf("%s runs %d pods with every replicas value at 3: give it one", name, *d.Spec.Replicas)
			}
			if !spreads(d) {
				t.Errorf("%s doesn't prefer a node of its own for each pod: include kworkflow.spread", name)
			}
			if b, ok := budgets[d.Name]; !ok || !maps.Equal(b.Spec.Selector.MatchLabels, d.Spec.Template.Labels) {
				t.Errorf("%s has no PodDisruptionBudget for its pods: include kworkflow.disruptionBudget", name)
			}
			for _, c := range d.Spec.Template.Spec.Containers {
				serves := slices.ContainsFunc(c.Ports, func(p corev1.ContainerPort) bool { return p.Name != "metrics" })
				sleeps := c.Lifecycle != nil && c.Lifecycle.PreStop != nil && c.Lifecycle.PreStop.Sleep != nil && c.Lifecycle.PreStop.Sleep.Seconds == 5
				if serves != sleeps {
					t.Errorf("%s serves requests: %t, sleeps 5 seconds before it stops: %t", name, serves, sleeps)
				}
			}
		}
	}

	templates, err := filepath.Glob(filepath.Join("..", "..", "charts", "kworkflow", "templates", "*"))
	if err != nil {
		t.Fatal(err)
	}
	written := 0
	for _, file := range templates {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		written += strings.Count("\n"+string(b), "\nkind: Deployment\n")
	}
	if written != len(seen) {
		t.Errorf("the templates hold %d Deployments, and this test rendered %v: turn the others on here", written, slices.Sorted(maps.Keys(seen)))
	}
}

// A budget for the only pod would block every node drain.
func TestTheOnlyPodHasNoDisruptionBudget(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	const proxy = "temporal.proxy.enabled=true,temporal.tls.certManager.issuerRef.name=ca,responseSigning.publicKeys={k}"
	for _, values := range [][]string{
		{proxy, "controller.replicas=1,worker.replicas=1,server.replicas=1,temporal.proxy.replicas=1"},
		{proxy, "controller.replicas=null,worker.replicas=null,server.replicas=null,temporal.proxy.replicas=null"},
		{"quickstart.enabled=true,worker.replicas=3"},
	} {
		if budgets := chartObjects[policyv1.PodDisruptionBudget](t, "PodDisruptionBudget", "", values); len(budgets) > 0 {
			t.Errorf("%v: %s has a budget, want none", values, budgets[0].Name)
		}
	}
}

// The sleep action is on by default from Kubernetes 1.30. k3s adds a suffix to its version.
func TestTheChartNeedsKubernetes130(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	for version, accepted := range map[string]bool{"v1.29.14": false, "v1.30.0": true, "v1.32.5+k3s1": true} {
		out, err := exec.Command("helm", "template", "kw", filepath.Join("..", "..", "charts", "kworkflow"),
			"--set", "responseSigning.publicKeys={k}", "--kube-version", version).CombinedOutput()
		if refused := strings.Contains(string(out), "chart requires kubeVersion"); refused == accepted || accepted != (err == nil) {
			t.Errorf("%s: err = %v, want accepted %t", version, err, accepted)
		}
	}
}

func spreads(d appsv1.Deployment) bool {
	a := d.Spec.Template.Spec.Affinity
	return a != nil && a.PodAntiAffinity != nil &&
		slices.ContainsFunc(a.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution, func(w corev1.WeightedPodAffinityTerm) bool {
			return w.PodAffinityTerm.TopologyKey == corev1.LabelHostname &&
				maps.Equal(w.PodAffinityTerm.LabelSelector.MatchLabels, d.Spec.Template.Labels)
		})
}
