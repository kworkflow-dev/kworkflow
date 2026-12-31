package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// planWorkflow compiles a Workflow whose plan has a document, "Plan: <the plan>", and whose second stage says what
// its message, title, about and called Workflow's input read.
func planWorkflow(t *testing.T, code, about string) *ir.Definition {
	t.Helper()
	text := fmt.Sprintf(`
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata: {name: doc, namespace: ns}
spec:
  conversation: {about: %q}
  start: plan
  stages:
    plan:
      agent: {agentRef: {name: planner}, message: Plan it.}
      document: {name: Plan, text: 'Plan: ${{ steps.plan.output.data.plan }}'}
      next: [{to: code}]
    code:
      %s
      next: [{to: end}]
`, about, code)
	var wf v1alpha1.Workflow
	require.NoError(t, yaml.UnmarshalStrict([]byte(text), &wf))
	def, err := compiler.Compile(&wf, 0)
	require.NoError(t, err)
	return def
}

func codeMessage(message string) string {
	return fmt.Sprintf("agent: {agentRef: {name: coder}, message: %q}", message)
}

func planStageOf(def *ir.Definition) *ir.Document {
	for _, st := range def.Stages {
		if st.Name == "plan" {
			return st.Document
		}
	}
	return nil
}

// Each way to read a document that compiles reaches the run with the text in it. A read that the compiler can't tell
// apart from one that needs the text makes the run keep it (TestADocumentsTextStaysOutOfTheHistoryUnlessARunReadsIt).
func TestEveryWayToReadADocumentGetsItsText(t *testing.T) {
	for name, form := range map[string]string{
		"the text":                        "steps.plan.document.text",
		"an optional document":            "steps.plan.?document.text.orValue('NONE')",
		"an optional index":               "steps.plan[?'document'].?text.orValue('NONE')",
		"a bound step":                    "cel.bind(p, steps.plan, p.?document.?text.orValue('NONE'))",
		"the whole step":                  "steps.plan",
		"an index":                        "steps.plan['document'].text",
		"parentheses":                     "(steps).plan.document.text",
		"a line break and a comment":      "steps.plan // the step\n  .\n  document.text",
		"a list of the step":              "[steps.plan].map(p, p.document.text)[0]",
		"a test for the document":         "has(steps.plan.document) ? steps.plan.document.text : 'NONE'",
		"a test of the version":           "steps.plan.document.version == 1 ? steps.plan.document.text : 'NONE'",
		"a map of the whole step":         "{'a': steps.plan}.a.document.text",
		"the text of a step in a macro":   "[1].map(i, steps.plan.document.text)[0]",
		"the step as an argument":         "string(steps.plan.document.text)",
		"the document without its fields": "steps.plan.document",
	} {
		t.Run(name, func(t *testing.T) {
			def := planWorkflow(t, codeMessage("Code: ${{ "+form+" }}"), "a")
			require.True(t, planStageOf(def).Read)
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				return []fakea2a.Stage{reply([]string{`{"plan": "A plan."}`, "done"}[min(i, 1)])}
			})
			_, err := run(t, newEnv(t, fake), *def, nil)
			require.NoError(t, err)
			require.Contains(t, messages(fake)[1], "Plan: A plan.")
			require.NotContains(t, messages(fake)[1], "NONE")
		})
	}
}

func TestAStepReadsADocumentsText(t *testing.T) {
	var wf v1alpha1.Workflow
	require.NoError(t, yaml.UnmarshalStrict([]byte(`
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata: {name: doc, namespace: ns}
spec:
  steps:
  - name: plan
    agent: {agentRef: {name: planner}, message: Plan it.}
    document: {name: Plan, text: 'Plan: ${{ steps.plan.output.data.plan }}'}
  - name: code
    agent: {agentRef: {name: coder}, message: 'Code: ${{ steps.plan.document.text }}'}
`), &wf))
	def, err := compiler.Compile(&wf, 0)
	require.NoError(t, err)
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A plan."}`, "done"}[min(i, 1)])}
	})
	_, err = run(t, newEnv(t, fake), *def, nil)
	require.NoError(t, err)
	require.Contains(t, messages(fake)[1], "Plan: A plan.")
}

func TestADocumentReadByAnAboutOrACalledInputIsKept(t *testing.T) {
	require.True(t, planStageOf(planWorkflow(t, codeMessage("x"), "${{ steps.plan.document.text }}")).Read)
	call := "workflow: {workflowRef: {name: other}, input: {plan: '${{ steps.plan.document.text }}'}}"
	require.True(t, planStageOf(planWorkflow(t, call, "a")).Read)
}

// A document that nothing reads but as the status, the output or the visits of its step stays out of every activity's
// input, and so out of the history, where the text would be stored each time.
func TestADocumentsTextStaysOutOfTheHistoryUnlessARunReadsIt(t *testing.T) {
	def := planWorkflow(t, codeMessage("Code: ${{ steps.plan.output.data.plan }} ${{ steps.plan.status }} ${{ steps.plan.visits }}"), "a")
	require.False(t, planStageOf(def).Read)
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A plan."}`, "done"}[min(i, 1)])}
	})
	env := newEnv(t, fake)
	var mu sync.Mutex
	var inputs []string
	env.SetOnLocalActivityStartedListener(func(_ *activity.Info, _ context.Context, args []any) {
		raw, err := json.Marshal(args)
		require.NoError(t, err)
		mu.Lock()
		inputs = append(inputs, string(raw))
		mu.Unlock()
	})
	_, err := run(t, env, *def, nil)
	require.NoError(t, err)
	require.Contains(t, messages(fake)[1], "A plan.")
	require.NotEmpty(t, inputs)
	require.NotContains(t, strings.Join(inputs, "\n"), "Plan: A plan.")
}
