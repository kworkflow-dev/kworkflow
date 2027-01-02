package compiler

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const declared = `inputs: [{name: repo}, {name: issue, type: number}, {name: brief, default: ""}, {name: talk, type: object, default: {}}]`

func TestAnExpressionReadsOnlyDeclaredInputs(t *testing.T) {
	const unknown = `input.breef isn't declared in spec.inputs, which has only brief, issue, repo, talk`
	const always = `input.brief always has a value, because spec.inputs declares it`
	for expression, want := range map[string]string{
		`input.repo + input["repo"]`:                         "",
		`input.brief == "" ? "none" : input.brief`:           "",
		`input.talk.messages.map(m, m.breef)`:                "",
		`input[input.repo]`:                                  "",
		`input.?talk.messages`:                               `input.talk always has a value`,
		`input.breef`:                                        unknown,
		`input["breef"]`:                                     unknown,
		`input.?breef.orValue("")`:                           unknown,
		`input[?"breef"].orValue("")`:                        unknown,
		`has(input.breef)`:                                   unknown,
		`"breef" in input`:                                   unknown,
		`[1].map(x, x in [input.breef])`:                     unknown,
		`cel.bind(r, input.repo, r + input.breef)`:           unknown,
		`has(input.brief)`:                                   always,
		`input.?brief.orValue("x")`:                          always,
		`input[?"brief"].orValue("x")`:                       always,
		`!("brief" in input)`:                                always,
		`has(input.talk.messages) && input.talk.?x == input`: "",
	} {
		t.Run(expression, func(t *testing.T) {
			wf := workflowOf(t, `{`+declared+`, steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]}`)
			wf.Spec.Steps[0].Agent.Message = "${{ " + expression + " }}"
			_, err := Compile(wf, 0)
			if want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, want)
		})
	}
}

func TestEveryFieldReadsOnlyDeclaredInputs(t *testing.T) {
	const step = `steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]`
	for where, spec := range map[string]string{
		"allowedStarters.concurrencyKey": step + `, allowedStarters: {users: [a], concurrencyKey: "${{ input.breef }}"}`,
		"conversation.title":             step + `, conversation: {title: "${{ input.breef }}"}`,
		"output":                         step + `, output: {x: "${{ input.breef }}"}`,
		"if":                             `steps: [{name: a, if: 'input.breef == ""', agent: {agentRef: {name: g}, message: m}}]`,
		"correlation.value":              `steps: [{name: a, waitEvent: {sourceRef: {name: s}, correlation: {key: k, value: "${{ input.breef }}"}}}]`,
		"filter":                         `steps: [{name: a, waitEvent: {sourceRef: {name: s}, correlation: {key: k, value: v}, filter: event.id == input.breef}}]`,
		"items":                          `steps: [{name: a, forEach: {items: "${{ input.breef }}", steps: [{name: b, agent: {agentRef: {name: g}, message: m}}]}}]`,
		"input.x":                        `steps: [{name: a, workflow: {workflowRef: {name: b}, input: {x: "${{ input.breef }}"}}}]`,
	} {
		t.Run(where, func(t *testing.T) {
			_, err := Compile(workflowOf(t, `{`+spec+`}`), 0)
			require.NoError(t, err, "a Workflow without inputs reads any")
			_, err = Compile(workflowOf(t, `{`+declared+`, `+spec+`}`), 0)
			require.ErrorContains(t, err, where)
			require.ErrorContains(t, err, "input.breef isn't declared in spec.inputs")
		})
	}
}

func TestAPhraseGivesTheDeclaredInputs(t *testing.T) {
	for request, want := range map[string]string{
		`{text: "fix <issue:number> in <repo>"}`:                                       "",
		`{text: "fix <issue:number>", input: {repo: a/b}, threadInput: talk}`:          "",
		`{text: "fix <issue:number> in <repo> <brief:text>"}`:                          "",
		`{text: "fix <issue:number>"}`:                                                 `allowedStarters.requests[0]: the input "repo" is missing`,
		`{text: "fix <issue> in <repo>"}`:                                              `allowedStarters.requests[0]: the input "issue" is of type string, not number`,
		`{text: "fix it in <repo>", input: {issue: "7"}}`:                              `allowedStarters.requests[0]: the input "issue" is of type string, not number`,
		`{text: "fix <issue:number> in <repo>", input: {breef: x}}`:                    `allowedStarters.requests[0]: there is no input "breef", only repo, issue, brief, talk`,
		`{text: "fix <issue:number> in <repo>", threadInput: thread}`:                  `allowedStarters.requests[0]: there is no input "thread", only repo, issue, brief, talk`,
		`{text: "fix <issue:number> in <repo>", threadInput: brief}`:                   `allowedStarters.requests[0]: the input "brief" is of type object, not string`,
		`{text: "fix <issue:number> in <repo> for <who>", input: {brief: x, more: y}}`: `there is no input "more", only repo, issue, brief, talk; there is no input "who", only repo, issue, brief, talk`,
	} {
		t.Run(request, func(t *testing.T) {
			_, err := Compile(workflowOf(t, `{`+declared+`, allowedStarters: {users: [a], requests: [`+request+`]}, steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]}`), 0)
			if want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, want)
		})
	}
}

func TestADeclarationFitsItsType(t *testing.T) {
	for input, want := range map[string]string{
		`{name: x, default: a}`:                         "",
		`{name: x, type: number, default: 5}`:           "",
		`{name: x, type: list, default: [1]}`:           "",
		`{name: x, type: boolean, default: false}`:      "",
		`{name: x, default: 5}`:                         `inputs: the default of "x" is of type number, not string`,
		`{name: x, type: number, default: "5"}`:         `inputs: the default of "x" is of type string, not number`,
		`{name: x, type: object, default: []}`:          `inputs: the default of "x" is of type list, not object`,
		`{name: x}, {name: y}, {name: x, type: number}`: `inputs: "x" is there twice`,
	} {
		t.Run(input, func(t *testing.T) {
			_, err := Compile(workflowOf(t, `{inputs: [`+input+`], steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]}`), 0)
			if want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, want)
		})
	}
	wf := workflowOf(t, `{steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]}`)
	wf.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "x", Default: &apiextensionsv1.JSON{Raw: []byte("null")}}}
	_, err := Compile(wf, 0)
	require.ErrorContains(t, err, `the default of "x" is of type null, not string`)
}

// TestADescriptionIsNotInTheDefinition shows that a better description leaves the digest alone.
func TestADescriptionIsNotInTheDefinition(t *testing.T) {
	digest := func(description string) string {
		def, err := Compile(workflowOf(t, fmt.Sprintf(`{inputs: [{name: x, type: list, default: [], description: %q}], steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]}`, description)), 0)
		require.NoError(t, err)
		require.Equal(t, []ir.Input{{Name: "x", Type: "list", Default: []any{}}}, def.Inputs)
		return def.Digest
	}
	require.Equal(t, digest("What to do"), digest("What to do, one line each"))
}

func TestATriggerGivesTheDeclaredInputs(t *testing.T) {
	wf := workflowOf(t, `{`+declared+`, steps: [{name: a, agent: {agentRef: {name: g}, message: m}}]}`)
	for name, tt := range map[string]struct {
		input map[string]string
		want  string
	}{
		"expressions":       {map[string]string{"repo": "a/b", "issue": "${{ event.data.n }}"}, ""},
		"a misspelled name": {map[string]string{"repo": "a/b", "issue": "${{ event.data.n }}", "breef": "x"}, `input for workflow "wave": there is no input "breef", only repo, issue, brief, talk`},
		"a missing one":     {map[string]string{"repo": "a/b"}, `input for workflow "wave": the input "issue" is missing`},
		"a fixed text":      {map[string]string{"repo": "a/b", "issue": "7"}, `input for workflow "wave": the input "issue" is of type string, not number`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := CompileApproved(&v1alpha1.WorkflowTrigger{Spec: v1alpha1.WorkflowTriggerSpec{Input: tt.input}}, wf, 0)
			if tt.want == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tt.want)
		})
	}
}
