package authoring_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
)

const watch = `
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: jira-dashboard-watch
  labels:
    kworkflow.dev/authored-by: someone-else
    team: platform
spec:
  steps:
    - name: diff
      agent:
        agentRef: {name: assistant}
        message: Read ${{ input.dashboard }} and report the changes.
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: jira-dashboard-watch
  namespace: kagent
spec:
  workflowRef: {name: jira-dashboard-watch}
  sources:
    - schedule: {cron: "*/10 * * * *"}
  input:
    dashboard: "https://jira.example.com/dashboard"
  suspend: false
`

func TestParseStampsWhatTheServerDecides(t *testing.T) {
	b, err := authoring.Parse(watch, "assistant", "kagent", 0)
	require.NoError(t, err)
	require.Equal(t, "jira-dashboard-watch", b.Name)
	require.True(t, strings.HasPrefix(b.Digest, "sha256:"))
	for _, labels := range []map[string]string{b.Workflow.Labels, b.Trigger.Labels} {
		require.Equal(t, "assistant", labels[authoring.AuthoredBy], "the agent's own label value is overwritten")
	}
	require.Equal(t, "platform", b.Workflow.Labels["team"], "other labels are kept")
	require.Equal(t, "kagent", b.Workflow.Namespace)
}

// TestParseBoundsItsErrors feeds a Workflow with thousands of schema errors. The schema
// validator's cost grows with the square of its errors, so the compiler has to refuse the
// Workflow first, in a short message.
func TestParseBoundsItsErrors(t *testing.T) {
	var wf strings.Builder
	wf.WriteString("apiVersion: kworkflow.dev/v1alpha1\nkind: Workflow\nmetadata: {name: jira-dashboard-watch}\nspec:\n  stages:\n")
	for i := range 5 {
		fmt.Fprintf(&wf, "    s%d:\n      parallel:\n        branches:\n%s", i, strings.Repeat("          - {}\n", 1000))
	}
	_, err := authoring.Parse(wf.String()+"---"+strings.SplitN(watch, "---", 2)[1], "assistant", "kagent", 0)
	require.Error(t, err)
	require.Less(t, len(err.Error()), 10<<10)
}

func TestParseRejectsWhatTheAgentCannotDecide(t *testing.T) {
	tests := []struct{ name, yaml, want string }{
		{"another namespace", strings.Replace(watch, "namespace: kagent", "namespace: kube-system", 1), `namespace "kube-system"`},
		{"a name that is not an object name", strings.ReplaceAll(watch, "jira-dashboard-watch", "sub/x"), `name "sub/x": a lowercase RFC 1123 subdomain`},
		{"a mismatched name", strings.Replace(watch, "workflowRef: {name: jira-dashboard-watch}", "workflowRef: {name: other}", 1), "share one name"},
		{"an unknown field", strings.Replace(watch, "suspend: false", "suspended: false", 1), `unknown field "spec.suspended"`},
		{"another kind", watch + "---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: x}\n", "not Workflow or WorkflowTrigger"},
		{"a lone workflow", strings.SplitN(watch, "---", 2)[0], "one Workflow and one WorkflowTrigger"},
		{"a compile error", strings.Replace(watch, "${{ input.dashboard }}", "${{ steps.later.output }}", 1), "step \"diff\""},
		{"an input that the trigger leaves out", strings.Replace(watch, "spec:\n  steps:", "spec:\n  inputs: [{name: dashboard}, {name: project}]\n  steps:", 1), `trigger "jira-dashboard-watch": input for workflow "jira-dashboard-watch": the input "project" is missing`},
		{"a bad cron", strings.Replace(watch, "*/10 * * * *", "every ten minutes", 1), "cron"},
		{"an annotation the platform sets", strings.Replace(watch, "  namespace: kagent\n", "  namespace: kagent\n  annotations: {kworkflow.dev/approved-workflow: \"uid/1\"}\n", 1), `annotation "kworkflow.dev/approved-workflow": the platform sets`},
		{"annotations past the limit", strings.Replace(watch, "  namespace: kagent\n", "  namespace: kagent\n  annotations: {a: &v "+strings.Repeat("x", 40<<10)+", b: *v}\n", 1), "annotations total 81922 bytes, the limit is 65536"},
		// The API server would refuse these, so GitOps mode must too: it has no cluster to
		// dry-run against, and a PR that Flux cannot apply blocks the whole directory.
		{"a step name the CRD's pattern refuses", strings.Replace(watch, "name: diff", "name: check-diff", 1), `spec.steps[0].name`},
		{"a source the CRD's rule refuses", strings.Replace(watch, `- schedule: {cron: "*/10 * * * *"}`, `- {schedule: {cron: "*/10 * * * *"}, eventSourceRef: {name: hook}}`, 1), "exactly one of eventSourceRef or schedule"},
		{"concurrency beside a schedule", watch + "  concurrency: {key: k}\n", "concurrency is not allowed on a trigger with a schedule source"},
		{"a concurrency group that is not a DNS label", strings.Replace(watch, `schedule: {cron: "*/10 * * * *"}`, "eventSourceRef: {name: hook}", 1) + "  concurrency: {key: k, group: team/pr}\n", `spec.concurrency.group: Invalid value: "team/pr"`},
		{"a last transition with a when", strings.NewReplacer("  steps:\n    - name: diff\n", "  start: diff\n  stages:\n    diff:\n", "report the changes.\n", "report the changes.\n      next: [{when: \"true\", to: end}]\n").Replace(watch), "spec.stages[diff].next: Invalid value: the last transition must leave out when"},
		{"a value outside the CRD's enum", strings.Replace(watch, `{cron: "*/10 * * * *"}`, `{cron: "*/10 * * * *", overlap: sometimes}`, 1), `spec.sources[0].schedule.overlap`},
		{"a duplicate in a set", strings.Replace(watch, "spec:\n  steps:", "spec:\n  allowedStarters: {users: [a, a]}\n  steps:", 1), `spec.allowedStarters.users[1]: Duplicate value`},
		{"a label the API server refuses", strings.Replace(watch, "team: platform", "'a b': platform", 1), `metadata.labels: Invalid value: "a b"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := authoring.Parse(tc.yaml, "assistant", "kagent", 0)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// One call's YAML is bounded, so an agent can't make the server parse an unbounded document.
func TestOversizedYAMLIsRefused(t *testing.T) {
	padding := "\n#" + strings.Repeat("x", 256<<10)
	_, err := authoring.Parse(watch+padding, "assistant", "kagent", 0)
	require.ErrorContains(t, err, "the limit is 262144")
	_, err = authoring.ParseTool(jiraTool+padding, "assistant", testNS, toolHosts)
	require.ErrorContains(t, err, "the limit is 262144")
}
