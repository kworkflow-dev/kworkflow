//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestAWrongInputIsRefusedThroughTheBinaries applies a Workflow with spec.inputs and one that misspells an input in
// its call. The API server refuses an input that is there twice and a type that doesn't exist. The controller names
// the misspelled input in CallsBlocked, the server answers a wrong start with 400, and the call fails when it runs.
// A right start gets the default.
func TestAWrongInputIsRefusedThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, "kw-e2e-inputs-")

	workflow := func(name, spec string) *v1alpha1.Workflow {
		wf := &v1alpha1.Workflow{Namespace: testNS, Name: name}
		if err := yaml.UnmarshalStrict([]byte("spec: "+spec), wf); err != nil {
			t.Fatal(err)
		}
		return wf
	}
	build := func(name, inputs string) *v1alpha1.Workflow {
		return workflow(name, `{inputs: `+inputs+`, allowedStarters: {users: [alice], workflows: [outer]}, output: {got: "${{ input.brief + string(size(input.labels)) }}"},
  steps: [{name: never, if: "false", approval: {policy: p, title: "${{ input.brief }}"}}], humanPolicies: {p: {users: [alice]}}}`)
	}
	apply(t, ctx, kube, &corev1.Namespace{Name: testNS},
		build("build", `[{name: brief}, {name: labels, type: list, default: [a, b]}]`),
		workflow("outer", `{allowedStarters: {users: [alice]}, steps: [{name: call, timeout: 1m, workflow: {workflowRef: {name: build}, input: {breef: x}}}]}`))
	for inputs, want := range map[string]string{
		`[{name: brief}, {name: labels}, {name: brief}]`:          "Duplicate value",
		`[{name: brief, type: text}, {name: labels, type: list}]`: "Unsupported value",
	} {
		if err := kube.Create(ctx, build("odd", inputs)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("inputs %s: %v, want the API server to refuse them with %q", inputs, err, want)
		}
	}

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	env := []string{"TEMPORAL_NAMESPACE=" + ns, "KUBECONFIG=" + kubeconfig}
	controller := &process{t: t, bin: bin, name: "controller", log: filepath.Join(t.ArtifactDir(), "inputs-controller.log"), env: env, args: []string{"--leader-election-namespace", testNS}}
	controller.start()
	t.Cleanup(controller.crash)
	_, server := startPair(t, bin, "inputs", procSpec{env, []string{"--kagent-url", "http://127.0.0.1:1", "--namespace", testNS}}, procSpec{env, []string{"--inbox-tokens", tokensFile}})
	alice := inboxClient{t, "http://" + server.addr("http"), aliceToken}

	controller.waitFor(time.Minute, "the controller to name the misspelled input", func() bool {
		var outer v1alpha1.Workflow
		if err := kube.Get(ctx, ctrlclient.ObjectKey{Namespace: testNS, Name: "outer"}, &outer); err != nil {
			t.Fatal(err)
		}
		blocked := meta.FindStatusCondition(outer.Status.Conditions, "CallsBlocked")
		return blocked != nil && blocked.Message == `step "call": input for workflow "build": the input "brief" is missing; there is no input "breef", only brief, labels`
	})
	if status, body := alice.Start(testNS, "build", map[string]any{"brief": 7}, ""); status != http.StatusBadRequest || !strings.Contains(body, `the input \"brief\" is of type number, not string`) {
		t.Errorf("a start with a number for the brief: %d %s, want 400 and why", status, body)
	}

	status, id := alice.Start(testNS, "build", map[string]any{"brief": "x"}, "")
	if status != http.StatusCreated {
		t.Fatalf("a right start: %d %s", status, id)
	}
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, id, "").Get(ctx, &result); err != nil || result.Output["got"] != "x2" {
		t.Errorf("the run's output is %v, %v, want the brief and the size of the default", result.Output, err)
	}
	if status, id = alice.Start(testNS, "outer", map[string]any{}, ""); status != http.StatusCreated {
		t.Fatalf("start the caller: %d %s", status, id)
	}
	err := tc.GetWorkflow(ctx, id, "").Get(ctx, nil)
	if err == nil || !strings.Contains(err.Error(), "ended: "+engine.ErrCallRefused) {
		t.Errorf("the caller ended with %v, want a called run that ended with %s", err, engine.ErrCallRefused)
	}
}
