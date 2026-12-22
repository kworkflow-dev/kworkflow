package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
)

const serverTrigger = `apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: hello
spec:
  workflowRef:
    name: hello
  sources:
    - eventSourceRef:
        name: hook
  filter: event.type == 'x'
  input:
    a: ${{ event.data.a }}
`

// TestCompileAgreesWithTheAPIServer creates each object in a dry run on a real API server
// with strict field validation, as kubectl applies it. compile must refuse exactly what the
// server refuses, and print the digest the compiler gives the object the server stores, or
// none when the server picks the name.
func TestCompileAgreesWithTheAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	c, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}

	wf := strings.Replace(strings.Replace(compileWorkflow, "%s", "Say hello", 1), "  namespace: team-a\n", "", 1)
	step := "    - name: greet\n"
	meta := func(fields string) string { return strings.Replace(wf, "metadata:\n", "metadata:\n"+fields, 1) }
	for _, tc := range []struct{ name, yaml string }{
		{"workflow", wf},
		{"trigger", serverTrigger},
		{"event source", strings.Replace(compileSource, "maxDeliver: 0", "maxDeliver: 3", 1)},
		{"null filter", strings.Replace(serverTrigger, "filter: event.type == 'x'", "filter:", 1)},
		{"null input value", strings.Replace(serverTrigger, "a: ${{ event.data.a }}", "a:", 1)},
		{"null suspend", serverTrigger + "  suspend:\n"},
		{"null retry", strings.Replace(wf, step, step+"      retry:\n", 1)},
		{"null stages beside steps", wf + "  stages:\n"},
		{"null policy with a default", serverTrigger + "  concurrency:\n    key: x\n    policy:\n"},
		{"policy left out", serverTrigger + "  concurrency:\n    key: x\n"},
		{"null overlap with a default", strings.Replace(serverTrigger, "    - eventSourceRef:\n        name: hook\n", "    - schedule:\n        cron: '0 * * * *'\n        overlap:\n", 1)},
		{"invalid policy", serverTrigger + "  concurrency:\n    key: x\n    policy: sometimes\n"},
		{"zero retries", strings.Replace(wf, step, step+"      retry: {maxAttempts: 0}\n", 1)},
		{"zero deliveries", compileSource},
		{"unknown field", strings.Replace(wf, step, step+"      mesage: typo\n", 1)},
		{"invalid name", strings.Replace(wf, "name: hello", "name: Hello_X", 1)},
		{"managed fields without an operation", meta("  managedFields: [{manager: x}]\n")},
		{"generate name", strings.Replace(wf, "name: hello", "generateName: hello-", 1)},
		{"invalid generate name", strings.Replace(wf, "name: hello", "generateName: Hello_", 1)},
		{"uid", meta("  uid: 0b5ad0f4-1b4f-4a5c-9a8e-1d2b3c4d5e6f\n")},
		{"resource version", meta("  resourceVersion: \"5\"\n")},
		{"creation timestamp", meta("  creationTimestamp: \"2020-01-01T00:00:00Z\"\n")},
		{"deletion timestamp", meta("  deletionTimestamp: \"2020-01-01T00:00:00Z\"\n")},
		{"negative deletion grace", meta("  deletionGracePeriodSeconds: -1\n")},
		{"negative generation", meta("  generation: -1\n")},
		{"self link", meta("  selfLink: /x\n")},
		{"invalid finalizer", meta("  finalizers: [\"a b\"]\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, compileErr := runCompile(t, tc.yaml, "-f", "-")

			u := &unstructured.Unstructured{}
			if err := yaml.Unmarshal([]byte(tc.yaml), &u.Object); err != nil {
				t.Fatal(err)
			}
			u.SetNamespace("default")
			generated := u.GetName() == ""
			serverErr := c.Create(t.Context(), u, client.DryRunAll, client.FieldValidation("Strict"))
			if (compileErr == nil) != (serverErr == nil) {
				t.Fatalf("compile printed %q, the API server returned %v", out, serverErr)
			}
			if serverErr != nil || u.GetKind() != "Workflow" {
				return
			}
			if generated {
				if strings.Contains(out, "digest=") {
					t.Errorf("compile printed %q, a digest for a name the API server picks at random", out)
				}
				return
			}
			var stored v1alpha1.Workflow
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &stored); err != nil {
				t.Fatal(err)
			}
			def, err := compiler.Compile(&stored, 0)
			if err != nil {
				t.Fatal(err)
			}
			if !regexp.MustCompile(`digest=` + regexp.QuoteMeta(def.Digest) + `$`).MatchString(strings.TrimSpace(out)) {
				t.Errorf("compile printed %q, the stored object's digest is %s", out, def.Digest)
			}
		})
	}
}
