package ir

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Input is an input that a Workflow declares. Type is one of TypeOf's names. An input with no Default is required.
type Input struct {
	Name    string
	Type    string
	Default any `json:",omitempty"`
}

// CheckInputs compares what a run gets with the inputs that its Workflow declares. given has each value's type
// by its name, or "" when only the run can tell. A Workflow that declares nothing takes anything.
func CheckInputs(declared []Input, given map[string]string) error {
	if len(declared) == 0 {
		return nil
	}
	var problems, names []string
	for _, in := range declared {
		names = append(names, in.Name)
		switch got, ok := given[in.Name]; {
		case !ok && in.Default == nil:
			problems = append(problems, fmt.Sprintf("the input %q is missing", in.Name))
		case ok && got != "" && got != in.Type:
			problems = append(problems, fmt.Sprintf("the input %q is of type %s, not %s", in.Name, got, in.Type))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(given)) {
		if !slices.Contains(names, name) {
			problems = append(problems, fmt.Sprintf("there is no input %q, only %s", name, strings.Join(names, ", ")))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(strings.Join(problems, "; "))
}

// FillInput checks a run's input and returns it with the defaults. A declared input that is null counts as not
// given (TestFillInput).
func (d *Definition) FillInput(input map[string]any) (map[string]any, error) {
	if len(d.Inputs) == 0 {
		return input, nil
	}
	out := maps.Clone(input)
	if out == nil {
		out = map[string]any{}
	}
	for _, in := range d.Inputs {
		if out[in.Name] == nil {
			delete(out, in.Name)
		}
	}
	given := map[string]string{}
	for name, v := range out {
		given[name] = TypeOf(v)
	}
	if err := CheckInputs(d.Inputs, given); err != nil {
		return nil, err
	}
	for _, in := range d.Inputs {
		if _, ok := out[in.Name]; !ok {
			out[in.Name] = in.Default
		}
	}
	return out, nil
}

// TypeOf names the type of a value that came from JSON or from an expression.
func TypeOf(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string, []byte:
		return "string"
	case bool:
		return "boolean"
	case int, int64, uint64, float64:
		return "number"
	case []any:
		return "list"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}
