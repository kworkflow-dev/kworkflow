package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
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

func TestCompile(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	badCEL := write("bad-cel.yaml", strings.Replace(compileWorkflow, "%s", "Say hello to ${{ input.name + }}", 1))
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
			want:    []string{`fail workflow/hello: the API server would refuse it: .*separationOfDuties.*sometimes`},
			wantErr: true,
		},
		{
			name: "other kinds",
			args: []string{"-f", other},
			want: []string{`skip v1 configmap/settings`},
		},
		{
			name:  "stdin and a file",
			args:  []string{"-f", "-", "-f", other},
			stdin: strings.Replace(compileWorkflow, "%s", "Say hello", 1),
			want:  []string{`ok workflow/team-a/hello digest=sha256:[0-9a-f]{64}`, `skip v1 configmap/settings`},
		},
		{
			name:    "unknown field",
			args:    []string{"-f", "-"},
			stdin:   strings.Replace(compileWorkflow, "%s", "Say hello\n        mesage: typo", 1),
			want:    []string{`fail workflow/team-a/hello: .*unknown field.*mesage`},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := slices.IndexFunc(components, func(c componentEntry) bool { return c.name == "compile" })
			c, _, err := components[i].parse(tc.args)
			if err != nil {
				t.Fatal(err)
			}
			var out strings.Builder
			cf := c.(*compileFlags)
			cf.in, cf.out = strings.NewReader(tc.stdin), &out
			err = cf.run(t.Context(), nil)
			if (err != nil) != tc.wantErr {
				t.Errorf("run() = %v, want an error: %t", err, tc.wantErr)
			}
			for _, pattern := range tc.want {
				if !regexp.MustCompile("(?m)^" + pattern).MatchString(out.String()) {
					t.Errorf("output:\n%s\nhas no line matching %q", out.String(), pattern)
				}
			}
		})
	}
}

func TestCompileNeedsAFile(t *testing.T) {
	if err := (&compileFlags{}).run(t.Context(), nil); err == nil {
		t.Error("compile with no -f succeeded")
	}
}
