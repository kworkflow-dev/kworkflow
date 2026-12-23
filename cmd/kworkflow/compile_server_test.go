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

	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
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
		{"null namespace", meta("  namespace:\n")},
		{"namespace that is a number", meta("  namespace: 5\n")},
		{"namespace that is a bool", meta("  namespace: true\n")},
		{"namespace that is a map", meta("  namespace: {}\n")},
		{"namespace that is a list", meta("  namespace: []\n")},
		{"generate name that is a number", strings.Replace(wf, "name: hello", "generateName: 5", 1)},
		{"null generate name", meta("  generateName:\n")},
		{"kind that is a list", strings.Replace(wf, "kind: Workflow", "kind: [Workflow]", 1)},
		{"apiVersion that is a map", strings.Replace(wf, "apiVersion: kworkflow.dev/v1alpha1", "apiVersion: {}", 1)},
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
		// Run appends to Opts, so calls that run at once need their own.
		kc := *kc
		kc.Opts = slices.Clone(kc.Opts)
		stdout, stderr, err := kc.Run(args...)
		out, _ := io.ReadAll(stdout)
		msg, _ := io.ReadAll(stderr)
		if err != nil {
			return string(out), fmt.Errorf("kubectl %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return string(out), nil
	}
	paths, err := filepath.Glob(filepath.Join("testdata", "kubectl", "*"))
	if err != nil {
		t.Fatal(err)
	}
	for i, path := range paths {
		files := []string{path}
		if dir, err := os.Stat(path); err != nil {
			t.Fatal(err)
		} else if dir.IsDir() {
			if files, err = filepath.Glob(filepath.Join(path, "*.yaml")); err != nil {
				t.Fatal(err)
			}
		}
		namespace := fmt.Sprintf("kubectl-%d", i)
		if strings.HasPrefix(filepath.Base(path), "no-n-") {
			namespace = "default"
		}
		t.Run("kubectl "+filepath.Base(path), func(t *testing.T) {
			if namespace != "default" {
				t.Parallel()
			}
			kubectlAgrees(t, kubectl, namespace, files...)
		})
	}
	for _, file := range requestSizeCases(t) {
		t.Run("kubectl "+filepath.Base(file), func(t *testing.T) {
			t.Parallel()
			kubectlAgrees(t, kubectl, strings.TrimSuffix(filepath.Base(file), ".yaml"), file)
		})
	}
}

// requestSizeCases writes Workflows that are exactly the API server's limit of 3 MiB as JSON
// with the namespace kubectl -n fills in, and one byte over it, each followed by a Workflow
// with the same name. Each file's namespace is its name without the extension. The padding
// is in a field the API server drops: status in YAML with a character that JSON escapes, and
// managedFields in JSON. Or it is in a resourceVersion, which kubectl clears before it sends
// the object.
func requestSizeCases(t *testing.T) []string {
	var files []string
	for _, over := range []int{0, 1} {
		for _, field := range []string{"status", "managedFields", "resourceVersion"} {
			name := fmt.Sprintf("%s-%d", strings.ToLower(field), over)
			meta := map[string]any{"name": name, "namespace": name}
			o := map[string]any{
				"apiVersion": "kworkflow.dev/v1alpha1", "kind": "Workflow", "metadata": meta,
				"spec": map[string]any{"steps": []any{map[string]any{"name": "greet", "agent": map[string]any{"agentRef": map[string]any{"name": "greeter"}, "message": "hi"}}}},
			}
			pad := func(n int) {
				switch field {
				case "status":
					o["status"] = map[string]any{"latestRevision": strings.Repeat("<", n/6) + strings.Repeat("x", n%6)}
					return
				case "resourceVersion":
					meta["resourceVersion"] = strings.Repeat("1", n)
					return
				}
				meta["managedFields"] = []any{map[string]any{
					"manager": "m", "operation": "Update", "apiVersion": "kworkflow.dev/v1alpha1", "fieldsType": "FieldsV1", "time": "2020-01-01T00:00:00Z",
					"fieldsV1": map[string]any{"f:metadata": map[string]any{"f:labels": map[string]any{"f:" + strings.Repeat("x", n): map[string]any{}}}},
				}}
			}
			// body counts the JSON kubectl sends, with the namespace it fills in and a newline,
			// plus any resourceVersion, which kubectl clears first.
			body := func() int {
				b, err := json.Marshal(o)
				if err != nil {
					t.Fatal(err)
				}
				return len(b) + 1
			}
			pad(0)
			want := 3<<20 + over
			pad(want - body())
			if got := body(); got != want {
				t.Fatalf("%s: the object is %d bytes, want %d", name, got, want)
			}
			delete(meta, "namespace")
			var raw []byte
			var err error
			if field == "status" {
				raw, err = yaml.Marshal(o)
			} else {
				raw, err = json.Marshal(o)
			}
			if err != nil {
				t.Fatal(err)
			}
			delete(o, "status")
			delete(meta, "managedFields")
			delete(meta, "resourceVersion")
			dup, err := json.Marshal(o)
			if err != nil {
				t.Fatal(err)
			}
			separator := "\n"
			if field == "status" {
				separator = "---\n"
			}
			file := filepath.Join(t.TempDir(), name+".yaml")
			if err := os.WriteFile(file, slices.Concat(raw, []byte(separator), dup), 0o600); err != nil {
				t.Fatal(err)
			}
			files = append(files, file)
		}
	}
	return files
}

// kubectlAgrees checks compile's verdict on each object of the files against kubectl create.
// kubectl parses the YAML on the client and sends JSON, as Flux and Argo CD do, so the files
// cover how they split into objects: duplicate keys, BOMs and line endings. A directory in
// testdata/kubectl is one case, its files passed in order as repeated -f.
//
// Each kworkflow.dev object kubectl creates from the whole files must have an ok line,
// unless compile refused a List in them. The exemption covers every object of the case.
// Then the test empties the namespace and creates each document alone, in order. Each ok
// line must name an object, with the printed digest, that kubectl creates from the
// document that printed it. compile runs with -n, except on a case whose name starts with
// no-n-, which kubectl creates in default.
func kubectlAgrees(t *testing.T, kubectl func(args ...string) (string, error), namespace string, files ...string) {
	args := []string{"-n", namespace}
	for _, file := range files {
		args = append(args, "-f", file)
	}
	if namespace == "default" {
		args = args[2:]
		t.Cleanup(func() { _, _ = kubectl("delete", "-n", namespace, "workflows,workflowtriggers,eventsources", "--all") })
	} else if _, err := kubectl("create", "namespace", namespace); err != nil && !strings.Contains(err.Error(), "AlreadyExists") {
		t.Fatal(err)
	}
	out, _ := runCompile(t, "", args...)
	verdicts := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	okLine := regexp.MustCompile(`^ok (\w+)/[^/\s]+/(\S+?)( digest=\S+)?$`)
	var passed []string
	for _, line := range verdicts {
		if m := okLine.FindStringSubmatch(line); m != nil {
			passed = append(passed, m[1]+"/"+m[2]+m[3])
		}
	}
	extra := createdObjects(t, kubectl, namespace, files...)
	for _, ok := range passed {
		if i := slices.Index(extra, ok); i >= 0 {
			extra = slices.Delete(extra, i, i+1)
		}
	}
	if len(extra) > 0 && !strings.Contains(out, "compile doesn't read Lists") {
		t.Errorf("kubectl created %q, which compile didn't pass: compile printed %.800q", extra, out)
	}
	if _, err := kubectl("delete", "-n", namespace, "workflows,workflowtriggers,eventsources", "--all"); err != nil {
		t.Fatal(err)
	}
	// compile prints one line for each document that isn't empty, in order.
	line := 0
	for _, file := range files {
		r, err := os.Open(file)
		if err != nil {
			t.Fatal(err)
		}
		decoder := utilyaml.NewYAMLOrJSONDecoder(r, 4096)
		for i := 0; ; i++ {
			var doc runtime.RawExtension
			if err := decoder.Decode(&doc); err != nil {
				// compile prints a fail line for the document it can't parse.
				if !errors.Is(err, io.EOF) {
					line++
				}
				break
			}
			var v any
			if err := json.Unmarshal(doc.Raw, &v); err != nil || v == nil {
				continue
			}
			path := filepath.Join(t.TempDir(), fmt.Sprintf("%d.json", i))
			if err := os.WriteFile(path, doc.Raw, 0o600); err != nil {
				t.Fatal(err)
			}
			created := createdObjects(t, kubectl, namespace, path)
			if line >= len(verdicts) {
				t.Fatalf("compile printed %d lines for more documents: %.800q", len(verdicts), out)
			}
			if m := okLine.FindStringSubmatch(verdicts[line]); m != nil && !slices.Contains(created, m[1]+"/"+m[2]+m[3]) {
				t.Errorf("compile printed %q for %s document %d, and kubectl created %q from it after the documents before it", verdicts[line], file, i+1, created)
			}
			line++
		}
		_ = r.Close()
	}
}

// createdObjects runs kubectl create on files and returns each kworkflow.dev object it
// creates that the controller compiles, as kind/name with its digest. An object with a
// generateName is named by its prefix.
func createdObjects(t *testing.T, kubectl func(args ...string) (string, error), namespace string, files ...string) []string {
	args := []string{"create", "-n", namespace, "-o", "name"}
	for _, file := range files {
		args = append(args, "-f", file)
	}
	names, _ := kubectl(args...)
	var created []string
	for name := range strings.FieldsSeq(names) {
		if !strings.Contains(name, ".kworkflow.dev/") {
			continue
		}
		body, err := kubectl("get", "-n", namespace, name, "-o", "json")
		if err != nil {
			t.Fatal(err)
		}
		var head struct {
			Kind     string
			Metadata struct{ Name, GenerateName string }
		}
		if err := json.Unmarshal([]byte(body), &head); err != nil {
			t.Fatal(err)
		}
		digest, err := controllerReads(head.Kind, []byte(body))
		if err != nil {
			continue
		}
		created = append(created, strings.ToLower(head.Kind)+"/"+cmp.Or(head.Metadata.GenerateName, head.Metadata.Name)+digest)
	}
	return created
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
