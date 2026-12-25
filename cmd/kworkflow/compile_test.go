package main

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const compileWorkflow = `apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: hello
  namespace: team-a
spec:
  steps:
    - name: greet
      agent:
        agentRef:
          name: greeter
        message: %s
`

const compileSource = `apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: orders
spec:
  nats:
    url: nats://nats:4222
    stream: ORDERS
    consumer: kworkflow
    maxDeliver: 0
`

func TestCompile(t *testing.T) {
	reviewLoop, err := os.ReadFile("../../examples/review-loop/workflow.yaml")
	if err != nil {
		t.Fatal(err)
	}
	hello := strings.Replace(compileWorkflow, "%s", "Say hello", 1)
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	badCEL := write("bad-cel.yaml", strings.Replace(compileWorkflow, "%s", "Say hello to ${{ input.name + }}", 1))
	helloFile := write("hello.yaml", hello)
	badEnum := write("bad-enum.yaml", `apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: hello
spec:
  humanPolicies:
    p:
      groups: [ops]
      separationOfDuties: sometimes
  steps:
    - name: ask
      approval:
        policy: p
        title: OK?
`)
	other := write("helm.yaml", `# Source: chart/templates/cm.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: settings
---
# Source: chart/templates/empty.yaml
`)

	for _, tc := range []struct {
		name    string
		args    []string
		stdin   string
		want    []string
		wantErr bool
	}{
		{
			name: "valid example",
			args: []string{"-f", "../../examples/review-loop/workflow.yaml"},
			want: []string{
				`ok eventsource/kagent/github`,
				`ok workflow/kagent/review-loop digest=sha256:[0-9a-f]{64}`,
				`ok workflowtrigger/kagent/issue-labelled`,
			},
		},
		{
			name:    "compile error",
			args:    []string{"-f", badCEL},
			want:    []string{`fail workflow/team-a/hello: .*greet.*message`},
			wantErr: true,
		},
		{
			name:    "schema error",
			args:    []string{"-f", badEnum},
			want:    []string{`fail workflow/default/hello: .*separationOfDuties.*sometimes`},
			wantErr: true,
		},
		{
			name:    "only other kinds",
			args:    []string{"-f", other},
			want:    []string{`skip v1 configmap/settings`},
			wantErr: true,
		},
		{
			name:    "empty input",
			args:    []string{"-f", "-"},
			wantErr: true,
		},
		{
			name:    "a sequence, a scalar, no kind and no apiVersion",
			args:    []string{"-f", "-"},
			stdin:   "- a\n- b\n---\njust text\n---\napiVersion: kworkflow.dev/v1alpha1\nmetadata: {name: x}\n---\nkind: Thing\nmetadata: {name: x}\n---\n" + hello,
			want:    []string{`fail - document 1: a \[\]interface \{\} is not an object$`, `fail - document 2: a string is not an object$`, `fail - document 3: the object has no kind$`, `fail - document 4: the object has no apiVersion$`, `ok workflow/team-a/hello`},
			wantErr: true,
		},
		{
			name:    "an apiVersion that doesn't parse, or isn't a valid group and version",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "kworkflow.dev/v1alpha1", "kworkflow.dev/v1alpha1/x", 1) + "---\n" + strings.Replace(hello, "kworkflow.dev", "KWorkflow.dev", 1) + "---\n" + strings.Replace(hello, "kworkflow.dev", "example.com", 1),
			want:    []string{`fail - document 1: unexpected GroupVersion string: kworkflow.dev/v1alpha1/x$`, `fail - document 2: the group "KWorkflow.dev" is not a DNS subdomain$`, `skip example.com/v1alpha1 workflow/team-a/hello$`},
			wantErr: true,
		},
		{
			name:  "duplicate keys keep the last value, as kubectl does",
			args:  []string{"-f", "-"},
			stdin: strings.Replace(hello, "  name: hello\n", "  name: hi\n  name: hello\n", 1) + "---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: c}\ndata: {a: '1', a: '2'}\n",
			want:  []string{`ok workflow/team-a/hello digest=`, `skip v1 configmap/c$`},
		},
		{
			name:    "Lists and objects with items",
			args:    []string{"-f", "-"},
			stdin:   "apiVersion: v1\nkind: List\nitems:\n- " + strings.ReplaceAll(strings.TrimSpace(hello), "\n", "\n  ") + "\n---\napiVersion: kworkflow.dev/v1alpha1\nkind: WorkflowList\n---\napiVersion: apps/v1\nkind: Deployment\nitems: []\n",
			want:    []string{`fail - document 1: compile doesn't read Lists`, `fail - document 2: compile doesn't read Lists`, `fail - document 3: compile doesn't read Lists`},
			wantErr: true,
		},
		{
			name:    "a kind, apiVersion, name or namespace that isn't a string",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "kind: Workflow", "kind: [Workflow]", 1) + "---\n" + strings.Replace(hello, "apiVersion: kworkflow.dev/v1alpha1", "apiVersion: {}", 1) + "---\n" + strings.Replace(hello, "name: hello", "name: 5", 1) + "---\n" + strings.Replace(hello, "name: hello", "generateName: true", 1) + "---\n" + strings.Replace(hello, "namespace: team-a", "namespace: 5", 1) + "---\n" + strings.Replace(hello, "namespace: team-a", "namespace:", 1),
			want:    []string{`fail - document 1: kind is a \[\]interface \{\}, not a string$`, `fail - document 2: apiVersion is a map\[string\]interface \{\}, not a string$`, `fail - document 3: metadata.name is a int64, not a string$`, `fail - document 4: metadata.generateName is a bool, not a string$`, `fail - document 5: metadata.namespace is a int64, not a string$`, `ok workflow/default/hello digest=`},
			wantErr: true,
		},
		{
			name:    "the same object twice",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "  namespace: team-a\n", "", 1) + "---\n" + strings.Replace(hello, "namespace: team-a", "namespace: default", 1),
			want:    []string{`ok workflow/default/hello digest=`, `fail workflow/default/hello: - document 2 names the same object as - document 1`},
			wantErr: true,
		},
		{
			name:  "two objects with the same generateName",
			args:  []string{"-f", "-"},
			stdin: strings.Repeat(strings.Replace(hello, "name: hello", "generateName: hello-", 1)+"---\n", 2),
			want:  []string{`ok workflow/team-a/hello-\n(?s:.*)ok workflow/team-a/hello-$`},
		},
		{
			name:    "the same object in two files",
			args:    []string{"-f", "-", "-f", helloFile},
			stdin:   hello,
			want:    []string{`ok workflow/team-a/hello digest=`, `fail workflow/team-a/hello: .*hello.yaml document 1 names the same object as - document 1`},
			wantErr: true,
		},
		{
			name:    "an object with no namespace beside one in default, with -n",
			args:    []string{"-n", "team-a", "-f", "-"},
			stdin:   strings.Replace(hello, "  namespace: team-a\n", "", 1) + "---\n" + hello + "---\n" + strings.Replace(hello, "namespace: team-a", "namespace: default", 1),
			want:    []string{`ok workflow/team-a/hello digest=`, `fail workflow/team-a/hello: - document 2 names the same object as - document 1`, `fail - document 3: the object's namespace default is not team-a`},
			wantErr: true,
		},
		{
			name:    "explicit zero retries",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "      agent:\n", "      retry: {maxAttempts: 0}\n      agent:\n", 1),
			want:    []string{`fail workflow/team-a/hello: .*maxAttempts.*greater than or equal to 1`},
			wantErr: true,
		},
		{
			name:    "explicit zero deliveries",
			args:    []string{"-f", "-"},
			stdin:   compileSource,
			want:    []string{`fail eventsource/default/orders: .*maxDeliver.*greater than or equal to 1`},
			wantErr: true,
		},
		{
			name:    "empty condition on the last transition",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(string(reviewLoop), "        - to: stuck", "        - when: \"\"\n          to: stuck", 1),
			want:    []string{`fail workflow/kagent/review-loop: .*when`},
			wantErr: true,
		},
		{
			name:    "a condition on the last transition",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(string(reviewLoop), "        - to: stuck", "        - when: \"true\"\n          to: stuck", 1),
			want:    []string{`fail workflow/kagent/review-loop: .*the last transition must leave out when`},
			wantErr: true,
		},
		{
			name:    "a concurrency group that is not a DNS label",
			args:    []string{"-f", "-"},
			stdin:   serverTrigger + "  concurrency: {key: x, group: team/pr}\n",
			want:    []string{`fail workflowtrigger/default/.*spec.concurrency.group: Invalid value: "team/pr"`},
			wantErr: true,
		},
		{
			name:    "concurrency beside a schedule",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(serverTrigger, "    - eventSourceRef:\n        name: hook\n", "    - schedule: {cron: '0 * * * *'}\n", 1) + "  concurrency: {key: x}\n",
			want:    []string{`fail workflowtrigger/default/.*concurrency is not allowed on a trigger with a schedule source`},
			wantErr: true,
		},
		{
			name:    "no name",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "  name: hello\n", "", 1),
			want:    []string{`fail workflow/team-a/: .*metadata.name: Required`},
			wantErr: true,
		},
		{
			name:  "generate name",
			args:  []string{"-f", "-"},
			stdin: strings.Replace(hello, "name: hello", "generateName: hello-", 1),
			want:  []string{`ok workflow/team-a/hello-$`},
		},
		{
			name:    "invalid name",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "name: hello", "name: Hello_X", 1),
			want:    []string{`fail workflow/team-a/Hello_X: .*metadata.name: Invalid value`},
			wantErr: true,
		},
		{
			name:    "a name with a path in it",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "name: hello", "name: ../kagent/review-loop", 1),
			want:    []string{`fail workflow/team-a/\.\./kagent/review-loop: `},
			wantErr: true,
		},
		{
			name:    "name too long",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "name: hello", "name: "+strings.Repeat("a", 254), 1),
			want:    []string{`fail .*metadata.name: Invalid value: .*no more than 253`},
			wantErr: true,
		},
		{
			name:    "many schema errors",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "namespace: team-a", "namespace: team-a\n  labels: {"+manyLabels(26)+"}", 1),
			want:    []string{`fail workflow/team-a/hello: the API server would refuse it: .*, and more$`},
			wantErr: true,
		},
		{
			name:    "invalid namespace and label",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(hello, "namespace: team-a", "namespace: BAD_NS\n  labels: {'a b': c}", 1),
			want:    []string{`fail workflow/BAD_NS/hello: .*metadata.namespace: Invalid value.*metadata.labels: Invalid value: "a b"`},
			wantErr: true,
		},
		{
			name:  "stdin and a file",
			args:  []string{"-f", "-", "-f", other},
			stdin: hello,
			want:  []string{`ok workflow/team-a/hello digest=sha256:[0-9a-f]{64}`, `skip v1 configmap/settings`},
		},
		{
			name:    "unknown field",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(compileWorkflow, "%s", "Say hello\n        mesage: typo", 1),
			want:    []string{`fail workflow/team-a/hello: .*unknown field.*mesage`},
			wantErr: true,
		},
		{
			name: "report inside a parallel",
			args: []string{"-f", "-"},
			stdin: "apiVersion: kworkflow.dev/v1alpha1\nkind: Workflow\nmetadata: {name: hello, namespace: team-a}\nspec:\n  steps:\n    - name: both\n      parallel:\n        branches:\n" +
				strings.Repeat("          - steps: [{name: a, report: hi, agent: {agentRef: {name: a}, message: hi}}]\n", 2),
			want:    []string{`fail workflow/team-a/hello: .*unknown field "spec.steps.0..parallel.branches.0..steps.0..report": a report goes on a stage or a top-level step`},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := runCompile(t, tc.stdin, tc.args...)
			if (err != nil) != tc.wantErr {
				t.Errorf("run() = %v, want an error: %t", err, tc.wantErr)
			}
			for _, pattern := range tc.want {
				if !regexp.MustCompile("(?m)^" + pattern).MatchString(out) {
					t.Errorf("output:\n%s\nhas no line matching %q", out, pattern)
				}
			}
		})
	}
}

func manyLabels(n int) string {
	labels := make([]string, n)
	for i := range labels {
		labels[i] = fmt.Sprintf("'bad key %d': c", i)
	}
	return strings.Join(labels, ", ")
}

// TestCompileBoundsItsErrors feeds one object with thousands of errors of each kind, and
// checks that compile reports each in a short message.
func TestCompileBoundsItsErrors(t *testing.T) {
	// The schema validator's cost grows with the square of its errors, so the compiler
	// has to refuse these first, in a short message.
	if out, err := runCompile(t, emptyBranches(5, 1000), "-f", "-"); err == nil || len(out) > 10<<10 {
		t.Errorf("compile printed %d bytes for 5000 empty branches and returned %v, want an error in at most 10 KiB", len(out), err)
	}
	start := time.Now()
	ints := `{"apiVersion": "kworkflow.dev/v1alpha1", "kind": "Workflow", "metadata": {"name": "hello"}, "spec": {"steps": [` + strings.Repeat("5,", 80000) + `5]}}`
	if out, err := runCompile(t, ints, "-f", "-"); err == nil || len(out) > 10<<10 {
		t.Errorf("compile printed %d bytes for 80001 steps that are numbers and returned %v, want an error in at most 10 KiB", len(out), err)
	}
	if took, limit := time.Since(start), testutil.Scale(10*time.Second); took > limit {
		t.Errorf("compile took %v for 80001 steps that are numbers, want at most %v", took, limit)
	}
	var badCEL strings.Builder
	badCEL.WriteString("apiVersion: kworkflow.dev/v1alpha1\nkind: Workflow\nmetadata: {name: hello}\nspec:\n  steps:\n")
	for i := range 2000 {
		fmt.Fprintf(&badCEL, "    - {name: s%d, agent: {agentRef: {name: a}, message: '${{ input.x + }}'}}\n", i)
	}
	for _, tc := range []struct{ name, yaml string }{
		{"compiler errors", badCEL.String()},
		{"a long name", strings.Replace(strings.Replace(compileWorkflow, "%s", "hi", 1), "name: hello", "name: "+strings.Repeat("a", 1<<20), 1)},
		{"a long apiVersion", "apiVersion: x/" + strings.Repeat("v", 1<<20) + "\nkind: Workflow\nmetadata: {name: " + strings.Repeat("a", 1<<20) + "}\n"},
		{"a long value", "apiVersion: kworkflow.dev/v1alpha1\nkind: Workflow\nmetadata: {name: hello}\nspec:\n  humanPolicies:\n    p: {groups: [ops], separationOfDuties: " + strings.Repeat("x", 1<<20) + "}\n  steps:\n    - {name: ask, approval: {policy: p, title: ok}}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := runCompile(t, tc.yaml, "-f", "-")
			if err == nil {
				t.Fatal("compile accepted it")
			}
			if len(out) > 10<<10 {
				t.Errorf("compile printed %d bytes, want at most 10 KiB:\n%.2000s", len(out), out)
			}
			if !regexp.MustCompile(`\.\.\. and \d+ more bytes\n$`).MatchString(out) {
				t.Errorf("compile printed %.2000q, want it to say how much it left out", out)
			}
		})
	}
}

func runCompile(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	i := slices.IndexFunc(components, func(c componentEntry) bool { return c.name == "compile" })
	c, _, err := components[i].parse(args)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	cf := c.(*compileFlags)
	cf.in, cf.out = strings.NewReader(stdin), &out
	err = cf.run(t.Context(), nil)
	return out.String(), err
}

func emptyBranches(stages, branches int) string {
	var b strings.Builder
	b.WriteString("apiVersion: kworkflow.dev/v1alpha1\nkind: Workflow\nmetadata: {name: big, namespace: a}\nspec:\n  stages:\n")
	for i := range stages {
		fmt.Fprintf(&b, "    s%d:\n      parallel:\n        branches:\n%s", i, strings.Repeat("          - {}\n", branches))
	}
	return b.String()
}

func TestCompileFillsTheNamespace(t *testing.T) {
	hello := strings.Replace(compileWorkflow, "%s", "Say hello", 1)
	digest := func(stdin string, args ...string) string {
		out, err := runCompile(t, stdin, append(args, "-f", "-")...)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	inline := digest(hello)
	filled := digest(strings.Replace(hello, "  namespace: team-a\n", "", 1), "-n", "team-a")
	if inline != filled {
		t.Errorf("-n team-a printed %q, the namespace in the file %q", filled, inline)
	}
	if out, err := runCompile(t, hello, "-n", "team-b", "-f", "-"); err == nil {
		t.Errorf("-n team-b passed an object in team-a, which kubectl create -n team-b refuses: %q", out)
	}
}

func TestCompileStartsNoTracing(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	path := filepath.Join(t.TempDir(), "wf.yaml")
	if err := os.WriteFile(path, []byte(strings.Replace(compileWorkflow, "%s", "Say hello", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), slog.New(slog.DiscardHandler), "compile", []string{"-f", path}); err != nil {
		t.Fatal(err)
	}
	if tp, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); ok {
		t.Errorf("compile installed the tracer provider %v", tp)
	}
}

func TestCompileNeedsAFile(t *testing.T) {
	if err := (&compileFlags{}).run(t.Context(), nil); err == nil {
		t.Error("compile with no -f succeeded")
	}
}

func TestCompileEscapesItsOutput(t *testing.T) {
	forged := strings.Replace(strings.Replace(compileWorkflow, "%s", "hi", 1), "name: hello", "name: \"a\\nok workflow/x/y\\u001b[31m\\u202e\"", 1)
	out, err := runCompile(t, forged+"---\n"+strings.Replace(forged, "message: hi", "message: '${{ \"\\u001b[2J\" + }}'", 1), "-f", "-")
	if err == nil {
		t.Fatal("compile accepted an invalid name")
	}
	if lines := strings.Count(out, "\n"); lines != 2 || strings.ContainsAny(out, "\x1b\u202e") || strings.Contains(out, "\nok") {
		t.Errorf("compile printed %q, want two lines with the control characters escaped", out)
	}
}

func TestCompileFailsAnObjectThatTakesTooLong(t *testing.T) {
	var out strings.Builder
	big := emptyBranches(50, 50)
	f := &compileFlags{files: fileList{"-"}, in: strings.NewReader(big + "---\n" + big), out: &out, objectLimit: time.Nanosecond}
	if err := f.run(t.Context(), nil); err == nil {
		t.Errorf("compile passed an object it stopped checking: %q", out.String())
	}
	lines := strings.Split(out.String(), "\n")
	if want := "fail workflow/a/big: compile stopped checking it after 1ns"; !strings.HasPrefix(lines[0], want) {
		t.Errorf("compile printed %q, want a line that starts %q", lines[0], want)
	}
	// The API server may create the first, and then it refuses the second.
	if want := "names the same object as"; len(lines) < 2 || !strings.Contains(lines[1], want) {
		t.Errorf("compile printed %q for the same object again, want a line with %q", out.String(), want)
	}
}

// A CI job that stops compile gets a failure, even while compile waits for input.
func TestCompileStopsOnSIGTERM(t *testing.T) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "KW_TEST_MAIN_ARGS=compile -f -")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	lines := make(chan string)
	exited := make(chan error, 1)
	go func() {
		scan := bufio.NewScanner(stdout)
		for scan.Scan() {
			lines <- scan.Text()
		}
		close(lines)
		exited <- cmd.Wait()
	}()
	// The decoder reads 4096 bytes before the first document, so a comment pads the second.
	hello := strings.Replace(compileWorkflow, "%s", "Say hello", 1)
	if _, err := io.WriteString(stdin, hello+"---\n# "+strings.Repeat("x", 4096)+"\n"); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(testutil.Scale(30 * time.Second))
	select {
	case line := <-lines:
		if !strings.HasPrefix(line, "ok workflow/team-a/hello") {
			t.Fatalf("compile printed %q for a valid Workflow", line)
		}
	case <-deadline:
		t.Fatal("compile printed nothing for a valid Workflow")
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case line, ok := <-lines:
			if ok {
				t.Errorf("compile printed %q after SIGTERM", line)
				continue
			}
			if err := <-exited; err == nil {
				t.Error("compile exited 0 after SIGTERM, before it read all its input")
			}
			return
		case <-deadline:
			t.Fatal("compile kept running after SIGTERM")
		}
	}
}
