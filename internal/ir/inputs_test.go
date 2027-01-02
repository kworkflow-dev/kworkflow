package ir

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFillInput also shows that a null is no value, so an expression that compares an input with its default
// takes the same branch for both.
func TestFillInput(t *testing.T) {
	def := &Definition{Inputs: []Input{
		{Name: "repo", Type: "string"}, {Name: "issue", Type: "number"}, {Name: "brief", Type: "string", Default: ""},
		{Name: "draft", Type: "boolean", Default: false}, {Name: "labels", Type: "list", Default: []any{}}, {Name: "talk", Type: "object", Default: map[string]any{}},
	}}
	full := map[string]any{"repo": "a/b", "issue": 7.0, "brief": "b", "draft": true, "labels": []any{"x"}, "talk": map[string]any{"omitted": 0.0}}
	defaults := map[string]any{"repo": "a/b", "issue": 7.0, "brief": "", "draft": false, "labels": []any{}, "talk": map[string]any{}}
	with := func(name string, v any) map[string]any { return map[string]any{"repo": "a/b", "issue": 7.0, name: v} }
	for name, tt := range map[string]struct {
		input, want map[string]any
		err         string
	}{
		"all of them":              {input: full, want: full},
		"only the required ones":   {input: map[string]any{"repo": "a/b", "issue": 7.0}, want: defaults},
		"null for a default":       {input: with("brief", nil), want: defaults},
		"null for a required one":  {input: with("repo", nil), err: `the input "repo" is missing`},
		"none at all":              {err: `the input "repo" is missing; the input "issue" is missing`},
		"a name that isn't there":  {input: with("breef", "b"), err: `there is no input "breef", only repo, issue, brief, draft, labels, talk`},
		"null for such a name":     {input: with("breef", nil), err: `there is no input "breef", only repo, issue, brief, draft, labels, talk`},
		"text for a number":        {input: with("issue", "7"), err: `the input "issue" is of type string, not number`},
		"a number for text":        {input: with("brief", int64(7)), err: `the input "brief" is of type number, not string`},
		"text for a boolean":       {input: with("draft", "true"), err: `the input "draft" is of type string, not boolean`},
		"an object for a list":     {input: with("labels", map[string]any{}), err: `the input "labels" is of type object, not list`},
		"a list for an object":     {input: with("talk", []any{}), err: `the input "talk" is of type list, not object`},
		"two problems in one line": {input: map[string]any{"repo": true, "issue": 7.0, "x": 1}, err: `the input "repo" is of type boolean, not string; there is no input "x", only repo, issue, brief, draft, labels, talk`},
	} {
		t.Run(name, func(t *testing.T) {
			before := maps.Clone(tt.input)
			got, err := def.FillInput(tt.input)
			require.Equal(t, before, tt.input, "the caller's map stays as it was")
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
	t.Run("a Workflow that declares nothing takes anything", func(t *testing.T) {
		in := map[string]any{"any": nil}
		got, err := (&Definition{}).FillInput(in)
		require.NoError(t, err)
		require.Equal(t, in, got)
	})
}
