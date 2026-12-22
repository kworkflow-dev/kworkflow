package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/client-go/rest"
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

// TestCompileAgreesWithTheAPIServer creates each case on a real API server. compile must
// accept exactly what the server stores and the controller compiles, and print the digest
// the controller gives the stored Workflow, or none when the server picks the name. It posts
// each of the rows below, the cases in testdata/compile-server-cases.yaml and mutations of
// every example Workflow, WorkflowTrigger and EventSource with strict field validation. It
// creates each file in testdata/kubectl with kubectl create.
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
	hc, err := rest.HTTPClientFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := apiServer{hc, strings.TrimSuffix(cfg.Host, "/") + "/apis/kworkflow.dev/v1alpha1/namespaces/default/"}

	wf := strings.Replace(strings.Replace(compileWorkflow, "%s", "Say hello", 1), "  namespace: team-a\n", "", 1)
	step := "    - name: greet\n"
	meta := func(fields string) string { return strings.Replace(wf, "metadata:\n", "metadata:\n"+fields, 1) }
	message := func(n int) string { return strings.Replace(wf, "Say hello", strings.Repeat("x", n), 1) }
	cases := []serverCase{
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
		{"creation timestamp", meta("  creationTimestamp: \"2020-01-01T00:00:00Z\"\n")},
		{"deletion timestamp", meta("  deletionTimestamp: \"2020-01-01T00:00:00Z\"\n")},
		{"negative deletion grace", meta("  deletionGracePeriodSeconds: -1\n")},
		{"negative generation", meta("  generation: -1\n")},
		{"self link", meta("  selfLink: /x\n")},
		{"invalid finalizer", meta("  finalizers: [\"a b\"]\n")},
		{"message of 1 MiB", message(1 << 20)},
		{"message over etcd's limit", message(1638400)},
		{"body over the API server's limit", message(3 << 20)},
	}
	raw, err := os.ReadFile(filepath.Join("testdata", "compile-server-cases.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		name, _, _ := strings.Cut(strings.TrimPrefix(doc, "# "), "\n")
		cases = append(cases, serverCase{name, doc})
	}
	cases = append(cases, exampleMutations(t)...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { s.agree(t, tc.yaml) })
	}

	admin, err := env.AddUser(envtest.User{Name: "admin", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kc, err := admin.Kubectl()
	if err != nil {
		t.Fatal(err)
	}
	kubectl := func(args ...string) (string, error) {
		stdout, stderr, err := kc.Run(args...)
		out, _ := io.ReadAll(stdout)
		msg, _ := io.ReadAll(stderr)
		if err != nil {
			return string(out), fmt.Errorf("kubectl %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return string(out), nil
	}
	files, err := filepath.Glob(filepath.Join("testdata", "kubectl", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for i, file := range files {
		t.Run("kubectl "+filepath.Base(file), func(t *testing.T) { kubectlAgrees(t, kubectl, fmt.Sprintf("kubectl-%d", i), file) })
	}
}

// compileRefuses names the files in testdata/kubectl that kubectl creates in full and
// compile refuses. docs/operations.md lists these shapes.
var compileRefuses = []string{
	"a08-kind-list-kworkflow.yaml",
	"d04-configmaplist-inferred-plus-valid.yaml",
	"e01-v1-list-metadata-name.yaml",
	"e02-v1-list-unknown-field.yaml",
	"items-with-object.yaml",
	"p6-wflist-holds-v1-list.yaml",
}

// kubectlRefusesASkip names the files in testdata/kubectl where kubectl refuses an object
// in another group, which compile skips without checking.
var kubectlRefusesASkip = []string{"b11-foreign-group-plus-valid.yaml"}

// kubectlAgrees creates a file's objects with kubectl create in a namespace of their own.
// kubectl parses the YAML on the client and sends JSON, as Flux and Argo CD do, so these
// cases cover how a file splits into objects: duplicate keys, apiVersions and Lists. When
// kubectl refuses the file or creates fewer objects than compile prints, compile has to
// fail. When both accept it, compile prints the stored Workflows' digests. compile may
// refuse a file kubectl creates only when compileRefuses names it.
func kubectlAgrees(t *testing.T, kubectl func(args ...string) (string, error), namespace, file string) {
	if _, err := kubectl("create", "namespace", namespace); err != nil {
		t.Fatal(err)
	}
	out, compileErr := runCompile(t, "", "-n", namespace, "-f", file)
	names, stored := kubectl("create", "-n", namespace, "-f", file, "-o", "name")
	var digests []string
	for name := range strings.FieldsSeq(names) {
		body, err := kubectl("get", "-n", namespace, name, "-o", "json")
		if err != nil {
			t.Fatal(err)
		}
		var head struct{ Kind string }
		if err := json.Unmarshal([]byte(body), &head); err != nil {
			t.Fatal(err)
		}
		digest, err := controllerReads(head.Kind, []byte(body))
		stored = cmp.Or(stored, err)
		if digest != "" {
			digests = append(digests, digest)
		}
	}
	if printed := len(regexp.MustCompile(`(?m)^(ok|skip|fail) `).FindAllString(out, -1)); stored == nil && len(strings.Fields(names)) < printed {
		stored = fmt.Errorf("kubectl created %d of the %d objects compile printed", len(strings.Fields(names)), printed)
	}
	base := filepath.Base(file)
	switch {
	case slices.Contains(kubectlRefusesASkip, base):
		if compileErr != nil || stored == nil {
			t.Fatalf("want compile to pass and kubectl to refuse the object compile skips; compile printed %.800q; kubectl created %q and returned %v", out, names, stored)
		}
	case slices.Contains(compileRefuses, base):
		if compileErr == nil || stored != nil {
			t.Fatalf("want kubectl to create the file and compile to refuse it; compile printed %.800q; kubectl created %q and returned %v", out, names, stored)
		}
	case stored != nil && compileErr == nil:
		t.Fatalf("compile passed a file kubectl refuses: compile printed %.800q; kubectl created %q and returned %v", out, names, stored)
	case stored == nil && compileErr != nil:
		t.Fatalf("compile refused a file kubectl creates, and compileRefuses doesn't name it: compile printed %.800q; kubectl created %q", out, names)
	case compileErr == nil:
		var got []string
		for _, m := range regexp.MustCompile(`(?m)^ok \S+( digest=\S+)$`).FindAllStringSubmatch(out, -1) {
			got = append(got, m[1])
		}
		if !slices.Equal(got, digests) {
			t.Errorf("compile printed %q, want the stored objects' digests %q", out, digests)
		}
	}
}

type serverCase struct{ name, yaml string }

type apiServer struct {
	hc   *http.Client
	base string
}

var plurals = map[string]string{"Workflow": "workflows", "WorkflowTrigger": "workflowtriggers", "EventSource": "eventsources"}

func (s apiServer) do(t *testing.T, method, url, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/yaml")
	resp, err := s.hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, b
}

func (s apiServer) agree(t *testing.T, doc string) {
	out, compileErr := runCompile(t, doc, "-f", "-")
	var head struct{ Kind string }
	_ = yaml.Unmarshal([]byte(doc), &head)
	collection := s.base + plurals[cmp.Or(head.Kind, "Workflow")]
	code, body := s.do(t, http.MethodPost, collection+"?fieldValidation=Strict", doc)
	var stored error
	digest := ""
	switch {
	case code == http.StatusCreated:
		digest, stored = controllerReads(head.Kind, body)
		var created struct{ Metadata struct{ Name string } }
		if err := json.Unmarshal(body, &created); err != nil {
			t.Fatal(err)
		}
		if code, body := s.do(t, http.MethodDelete, collection+"/"+created.Metadata.Name, ""); code != http.StatusOK {
			t.Fatalf("delete returned %d: %.500s", code, body)
		}
	case slices.Contains([]int{http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusRequestEntityTooLarge}, code),
		code == http.StatusInternalServerError && strings.Contains(string(body), "request is too large"):
		stored = errors.New("the API server refused it")
	default:
		t.Fatalf("the API server returned %d: %.500s", code, body)
	}
	if (compileErr == nil) != (stored == nil) {
		t.Fatalf("compile printed %.800q; the API server returned %d (%v): %.800s", out, code, stored, body)
	}
	if want := regexp.QuoteMeta(digest); compileErr == nil && !regexp.MustCompile(`^ok \S+`+want+`\n$`).MatchString(out) {
		t.Errorf("compile printed %q, want the stored object's digest%s", out, cmp.Or(digest, " (none for a generated name)"))
	}
}

// controllerReads decodes the stored object as the controller does and compiles it. For a
// Workflow with a name it returns the digest compile has to print.
func controllerReads(kind string, body []byte) (string, error) {
	switch kind {
	case "Workflow":
		var wf v1alpha1.Workflow
		if err := json.Unmarshal(body, &wf); err != nil {
			return "", err
		}
		def, err := compiler.Compile(&wf, 0)
		if err != nil || wf.GenerateName != "" {
			return "", err
		}
		return " digest=" + def.Digest, nil
	case "WorkflowTrigger":
		var trig v1alpha1.WorkflowTrigger
		if err := json.Unmarshal(body, &trig); err != nil {
			return "", err
		}
		_, err := compiler.CompileTrigger(&trig)
		return "", err
	case "EventSource":
		return "", json.Unmarshal(body, &v1alpha1.EventSource{})
	}
	return "", nil
}

// exampleMutations changes one field of an example Workflow, WorkflowTrigger or
// EventSource at a time: to null, deleted, the wrong type, or an edge value of its type.
func exampleMutations(t *testing.T) []serverCase {
	files, err := filepath.Glob(filepath.Join("..", "..", "examples", "*", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []serverCase
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for doc := range strings.SplitSeq(string(raw), "\n---\n") {
			var o map[string]any
			if err := yaml.Unmarshal([]byte(doc), &o); err != nil {
				t.Fatalf("%s: %v", file, err)
			}
			if _, ok := plurals[fmt.Sprint(o["kind"])]; !ok || o["apiVersion"] != v1alpha1.GroupVersion.String() {
				continue
			}
			delete(o["metadata"].(map[string]any), "namespace")
			name := fmt.Sprintf("%s %s", strings.TrimPrefix(filepath.ToSlash(file), "../../examples/"), o["kind"])
			add := func(path []any, label string, mutate func(parent any)) {
				c := clone(o)
				var parent any = c
				for _, key := range path[:len(path)-1] {
					parent = index(parent, key)
				}
				mutate(parent)
				b, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				cases = append(cases, serverCase{fmt.Sprintf("%s %v %s", name, path, label), string(b)})
			}
			b, err := json.Marshal(o)
			if err != nil {
				t.Fatal(err)
			}
			cases = append(cases, serverCase{name, string(b)})
			for _, root := range []string{"spec", "metadata"} {
				mutations([]any{root}, o[root], add)
			}
		}
	}
	return cases
}

func mutations(path []any, node any, add func(path []any, label string, mutate func(parent any))) {
	last := path[len(path)-1]
	set := func(label string, v any) {
		add(path, label, func(parent any) {
			switch p := parent.(type) {
			case map[string]any:
				p[last.(string)] = v
			case []any:
				p[last.(int)] = v
			}
		})
	}
	if len(path) > 1 {
		set("null", nil)
		if key, ok := last.(string); ok {
			add(path, "deleted", func(parent any) { delete(parent.(map[string]any), key) })
		}
	}
	switch n := node.(type) {
	case map[string]any:
		set("empty map", map[string]any{})
		set("string", "x")
		keys := make([]string, 0, len(n))
		for k := range n {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			mutations(append(slices.Clone(path), k), n[k], add)
		}
	case []any:
		set("empty list", []any{})
		set("null item", append(slices.Clone(n), nil))
		if len(n) > 0 {
			set("first item twice", append(slices.Clone(n), n[0]))
		}
		set("string", "x")
		for i := range n {
			mutations(append(slices.Clone(path), i), n[i], add)
		}
	case string:
		set("empty", "")
		set("number", 1)
		set("control characters", "A B!\x1b")
	case float64:
		for _, v := range []any{0, -1, 3.0, 2.5, 1e30, json.Number("9223372036854775808"), "3", true} {
			set(fmt.Sprint(v), v)
		}
	case bool:
		set("string", "true")
	}
}

func clone(o map[string]any) map[string]any {
	b, err := json.Marshal(o)
	if err != nil {
		panic(err)
	}
	var c map[string]any
	if err := json.Unmarshal(b, &c); err != nil {
		panic(err)
	}
	return c
}

func index(node, key any) any {
	if m, ok := node.(map[string]any); ok {
		return m[key.(string)]
	}
	return node.([]any)[key.(int)]
}
