package expr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
)

var vars = map[string]any{
	"input": map[string]any{
		"pr":    float64(42),
		"ratio": 0.5,
		"title": "fix",
		"m":     map[string]any{"a": "x"},
		"tags":  []any{"a", "b"},
	},
	"event": map[string]any{"type": "pull_request.opened"},
}

func TestFormatValue(t *testing.T) {
	tests := []struct{ name, tpl, want string }{
		{"plain text", "plain", "plain"},
		{"whole expression", "${{ input.title }}", "fix"},
		{"mixed template", "${{ input.title }} / PR ${{ input.pr }}", "fix / PR 42"},
		{"integer-valued float prints without a decimal", "${{ input.pr }}", "42"},
		{"fractional number", "${{ input.ratio }}", "0.5"},
		{"map value is JSON", "${{ input.m }}", `{"a":"x"}`},
		{"list value is JSON", "${{ input.tags }}", `["a","b"]`},
		{"null", "${{ json.parse('null').value() }}", ""},
		{"null inside text", "a${{ json.parse('null').value() }}b", "ab"},
		{"map inside text is JSON", "m=${{ input.m }}", `m={"a":"x"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := Value(tt.tpl, vars)
			if err != nil {
				t.Fatal(err)
			}
			if got := Format(v); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestValueMissingFieldIsAnError(t *testing.T) {
	for _, tpl := range []string{"${{ input.nope }}", "x ${{ input.nope }}"} {
		if _, err := Value(tpl, map[string]any{"input": map[string]any{}}); err == nil {
			t.Fatalf("%s: expected an error for a missing field, so a prompt never silently loses a value", tpl)
		}
	}
}

func TestValue(t *testing.T) {
	tests := []struct {
		name, tpl string
		want      any
	}{
		{"plain text", "plain", "plain"},
		{"whole expression keeps its type", "${{ input.pr }}", float64(42)},
		{"whole expression with padding", "  ${{ input.pr }} ", float64(42)},
		{"mixed template is text", "n=${{ input.pr }}", "n=42"},
		{"map value", "${{ input.m }}", map[string]any{"a": "x"}},
		{"list value", "${{ input.tags }}", []any{"a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Value(tt.tpl, vars)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestBool(t *testing.T) {
	tests := []struct {
		name, src string
		want      bool
		wantErr   bool
	}{
		{"bare condition", "event.type == 'pull_request.opened'", true, false},
		{"wrapped condition is not a condition", "${{ event.type == 'pull_request.opened' }}", false, true},
		{"false", "input.pr == 1.0", false, false},
		{"non-boolean is an error", "event.type", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Bool(tt.src, vars)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCheck(t *testing.T) {
	step := StepScope(map[string]bool{"a": true})
	stage := StepScope(map[string]bool{"a": true})
	stage.Stages = map[string]bool{"a": true}
	documented := StepScope(map[string]bool{"a": true, "b": true})
	documented.Documents = map[string]bool{"a": true}
	own := StepScope(map[string]bool{"a": true})
	own.Documents, own.OwnDocument = map[string]bool{"a": true}, "a"
	tests := []struct {
		name, src string
		scope     Scope
		wantErr   string
	}{
		{"bad syntax", "input.", step, "Syntax error"},
		{"wrapped condition", "${{ input.x == 1 }}", step, "bare CEL"},
		{"no such variable", "nonsense.field", step, "undeclared reference"},
		{"trigger reads the event", "event.type == 'x'", TriggerScope, ""},
		{"trigger cannot read input", "input.x == 1", TriggerScope, "input is not available here"},
		{"trigger cannot read steps", "steps.a.output.x == 1", TriggerScope, "steps is not available here"},
		{"step reads an earlier step", "steps.a.output.x == 1", step, ""},
		{"step cannot read a later step", "steps.b.output.x == 1", step, "steps.b is not an earlier step"},
		{"presence test of a later step", "has(steps.b.output)", step, "steps.b is not an earlier step"},
		{"step result has no such field", "steps.a.statsu", step, "steps.a has no field statsu (only status, output and, on a stage, visits)"},
		{"presence test of a field a step result has not", "has(steps.a.statsu)", step, "steps.a has no field statsu (only status, output and, on a stage, visits)"},
		{"visits on a step that is no stage", "steps.a.visits", step, "steps.a.visits: only a stage has visits"},
		{"visits on a stage", "steps.a.visits", stage, ""},
		{"a document's text", "steps.a.document.text", documented, ""},
		{"a document's version", "steps.a.document.version > 1", documented, ""},
		{"the version of the document that this is the text of", "steps.a.document.version == 0 ? 'x' : ''", own, ""},
		{"the text of the document that this is the text of", "steps.a.document.text", own, "steps.a.document.text is not available here"},
		{"a document's text in a presence test", "has(steps.a.document.text)", documented, ""},
		{"a document that the step has not", "steps.b.document.text", documented, "steps.b.document is not available here"},
		{"a document on a scope without any", "steps.a.document.text", step, "steps.a.document is not available here"},
		{"a field of a document that is none", "steps.a.document.txt", documented, "steps.a.document has no field txt (only text and version)"},
		{"a later step's document", "steps.c.document.text", documented, "steps.c is not an earlier step"},
		{"step reads the event", "event.type == 'x'", step, ""},
		{"comprehension variables are not roots", "input.tags.exists(t, t == 'a')", step, ""},
		{"step cannot read item", "item.number == 1", step, "item is not available here"},
		{"step cannot read index", "index == 0", step, "index is not available here"},
		{"forEach step reads item and index", "item.number == 1 && index == 0 && steps.a.status == 'succeeded'", ItemScope(map[string]bool{"a": true}), ""},
		{"index into steps", "steps['b'].output.x == 1", step, "steps can only be read as steps.<name>"},
		{"index into steps for an earlier step", "steps['a'].output.x == 1", step, "steps can only be read as steps.<name>"},
		{"optional select of steps", "steps.?b.output.x.orValue(0) == 1", step, "steps can only be read as steps.<name>"},
		{"optional index into steps", "steps[?'b'].output.x.orValue(0) == 1", step, "steps can only be read as steps.<name>"},
		{"steps bound to a name", "cel.bind(s, steps, s.b.output.x) == 1", step, "steps can only be read as steps.<name>"},
		{"steps in a list", "[steps][0].b.output.x == 1", step, "steps can only be read as steps.<name>"},
		{"steps in a map", "{'x': steps}.x.b.output.x == 1", step, "steps can only be read as steps.<name>"},
		{"steps in an optional", "optional.of(steps).value().b.output.x == 1", step, "steps can only be read as steps.<name>"},
		{"steps iterated", "steps.all(k, steps[k].status == 'succeeded')", step, "steps can only be read as steps.<name>"},
		{"steps compared", "steps == {}", step, "steps can only be read as steps.<name>"},
		{"later step read inside a rewritten call", "steps.a.output.xs.sortBy(x, steps.b.output.n).size() > 0", step, "steps.b is not an earlier step"},
		{"later step read inside a regex guard", "steps.a.output.s.matches(steps.b.output.p)", step, "steps.b is not an earlier step"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Check(tt.src, tt.scope)
			if tt.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("err = %v, want one containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestTemplateReadsNamesRootsAndSteps(t *testing.T) {
	reads, err := TemplateReads("PR ${{ item.number }} after ${{ has(steps.a.output.data.risk) ? steps.a.output.data.risk : input.x }}", ItemScope(map[string]bool{"a": true}))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"item": true, "steps": true, "steps.a": true, "input": true}
	if !maps.Equal(reads, want) {
		t.Errorf("reads = %v, want %v", reads, want)
	}
}

func TestTemplateReadsSeeStepsThroughRewrites(t *testing.T) {
	scope := ItemScope(map[string]bool{"a": true, "b": true})
	reads, err := TemplateReads("${{ steps.a.output.s.matches(steps.b.output.p) }} ${{ json.encode(steps.b.output.x) }} ${{ steps.a.output.xs.distinct() }} ${{ steps.b.output.xs.all(k, has(steps.a.output.data)) }}", scope)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"steps": true, "steps.a": true, "steps.b": true}
	if !maps.Equal(reads, want) {
		t.Errorf("reads = %v, want %v", reads, want)
	}
	if _, err := TemplateReads("${{ steps.?b.output.x.orValue(0) }}", scope); err == nil {
		t.Error("an optional select of steps must fail, even for a step in scope")
	}
}

func TestRewrittenCallsKeepTheirMeaning(t *testing.T) {
	in := map[string]any{"input": map[string]any{"a": "abcabc", "b": "b", "c": "X", "n": 1.0, "y": "k: [1, 2]\n", "xs": []any{3.0, 1.0, 3.0}}}
	for _, tt := range []struct{ src, want string }{
		{"input.a.indexOf('c')", "2"},
		{"input.a.indexOf(input.b, 2)", "4"},
		{"input.a.lastIndexOf(input.b)", "4"},
		{"input.a.lastIndexOf('b', 3)", "1"},
		{"'hello'.indexOf('')", "0"},
		{"input.a.replace(input.b, input.c)", "aXcaXc"},
		{"input.a.replace('b', input.c, int(input.n))", "aXcabc"},
		{"'aaa'.replace('', '_')", "_a_a_a_"},
		{"input.a.replace('a', 'b').replace('b', 'c')", "cccccc"},
		{"input.a.matches(input.b) && regex.replace(input.a, input.b, input.c) == input.a.replace('b', 'X')", "true"},
		{"yaml.parse(input.y).value().k", "[1,2]"},
		{"yaml.parse('a: &x [1, 2]\\nb: *x').value().b", "[1,2]"},
		{"yaml.parse('[').hasValue()", "false"},
		{"input.xs.distinct()", "[3,1]"},
		{"dyn(input.xs).distinct().size()", "2"},
		{"[[1], [1], [2]].distinct()", "[[1],[2]]"},
		{"cel.bind(p, input.b, input.a.indexOf(p) + input.a.lastIndexOf(p))", "5"},
	} {
		v, err := Value("${{ "+tt.src+" }}", in)
		if err != nil {
			t.Errorf("%s: %v", tt.src, err)
			continue
		}
		if got := Format(v); got != tt.want {
			t.Errorf("%s = %s, want %s", tt.src, got, tt.want)
		}
	}
}

func TestDeadlineIsNotAbsorbed(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	Overrun = func(string) { cancel() }
	t.Cleanup(func() { Overrun = nil })
	for _, src := range []string{
		"lists.range(20000).all(i, input.huge.startsWith('a')) || true",
		"(lists.range(20000).all(i, input.huge.startsWith('a')) ? 1 : 2) > 0 || true",
	} {
		_, err := NewBudget(ctx).Bool(src, costVars)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: error = %v, want the cancellation", src, err)
		}
	}
}

func TestValueReadsItemAndIndex(t *testing.T) {
	v, err := Value("PR ${{ item.number }} is item ${{ index }}", map[string]any{"item": map[string]any{"number": 41.0}, "index": 3})
	if err != nil || v != "PR 41 is item 3" {
		t.Errorf("value = %v, %v", v, err)
	}
}

func TestExpressionOverSeveralLines(t *testing.T) {
	vars := map[string]any{"input": map[string]any{"n": 3.0, "s": "done"}}
	for _, tt := range []struct {
		name, tpl string
		want      any
	}{
		{"in text", "${{ input.?missing.orValue(\n    input.s) }} Approve the plan?", "done Approve the plan?"},
		{"whole keeps its type", "${{\n  input.n\n}}\n", 3.0},
		{"CRLF", "${{ input.n +\r\n 1.0 }}", 4.0},
		{"a comment ends at the line break", "${{ input.n // the count\n + 1.0 }}", 4.0},
		{"two in one text", "${{\ninput.s }}\n${{ input.n\n}}", "done\n3"},
		{"a literal opening", "Pin ${{ '$' }}{{ github.sha }} for ${{ input.s }}", "Pin ${{ github.sha }} for done"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := CheckTemplate(tt.tpl, StepScope(nil)); err != nil {
				t.Fatal(err)
			}
			if got, err := Value(tt.tpl, vars); err != nil || got != tt.want {
				t.Errorf("got %#v, %v, want %#v", got, err, tt.want)
			}
		})
	}
	if _, err := Value("a ${{ input\n  .missing }}", vars); err == nil || !strings.HasPrefix(err.Error(), "${{ input .missing }}: ") {
		t.Errorf("got %v, want an error that quotes the expression on one line", err)
	}
	if err := CheckTemplate("${{ steps.nope.output\n.text }}", StepScope(nil)); err == nil || !strings.Contains(err.Error(), "steps.nope is not an earlier step") {
		t.Errorf("got %v, want the unknown step refused", err)
	}
}

func TestCheckTemplateRefusesAnUnclosedExpression(t *testing.T) {
	for _, tpl := range []string{
		"${{",
		"Use ${{ input.a",
		"Use ${{ input.a }",
		"${{ input.a }} then ${{ input.b",
		"Use ${{ in a job.\nFix ${{ input.a }}",
		"${{ '${{' }}",
	} {
		if err := CheckTemplate(tpl, StepScope(nil)); err == nil || !strings.Contains(err.Error(), "has no }} of its own") {
			t.Errorf("%q: got %v, want the unclosed expression refused", tpl, err)
		}
	}
	for _, tpl := range []string{"$${{ input.a }}{{", "{{ a }}", "$ {{ a", "}}"} {
		if err := CheckTemplate(tpl, StepScope(nil)); err != nil {
			t.Errorf("%q: %v", tpl, err)
		}
	}
	// The first }} ends an expression, in a string or a map too.
	for _, tpl := range []string{"${{ '}}' }}", "${{ {'a': {'b': 1}} }}"} {
		if err := CheckTemplate(tpl, StepScope(nil)); err == nil {
			t.Errorf("%q compiled", tpl)
		}
	}
}

func TestATemplateErrorIsShortAndSaysHowToWriteALiteral(t *testing.T) {
	err := CheckTemplate("${{ steps.nope.status +\n'"+strings.Repeat("x", 10_000)+"' }}", StepScope(nil))
	if err == nil || len(err.Error()) > 200 || !strings.Contains(err.Error(), "steps.nope is not an earlier step") {
		t.Errorf("got %.300v, want a short error that names the step", err)
	}
	err = CheckTemplate("Replace ${{ in the file.\nReply with {\"a\": {\"b\": 1}}", StepScope(nil))
	if err == nil || !strings.Contains(err.Error(), "write ${{ '$' }}{{") {
		t.Errorf("got %v, want the way to write a literal ${{", err)
	}
	if err := Check("input.a ==", StepScope(nil)); err == nil || strings.Contains(err.Error(), "'$'") {
		t.Errorf("got %v, want a condition's error without the template's hint", err)
	}
}

func TestCheckTemplateFindsTheBadExpression(t *testing.T) {
	if err := CheckTemplate("ok ${{ input.a }} bad ${{ input. }}", StepScope(nil)); err == nil {
		t.Error("expected an error")
	}
	if err := CheckTemplate("ok ${{ input.a }} bad ${{ steps.later.a }}", StepScope(nil)); err == nil {
		t.Error("expected an out-of-scope error")
	}
}

// An empty list must encode as [], not null, wherever it came from.
func TestEmptyListEncodesAsAnEmptyJSONList(t *testing.T) {
	scope := map[string]any{"steps": map[string]any{"a": map[string]any{
		"items": []any{map[string]any{"ready": true, "name": "x"}},
		"none":  []any(nil),
	}}}
	for _, tpl := range []string{
		"${{ [] }}",
		"${{ steps.a.none }}",
		"${{ steps.a.items.filter(i, !i.ready) }}",
		"${{ steps.a.items.filter(i, !i.ready).map(i, i.name) }}",
		"${{ {'notReady': steps.a.items.filter(i, !i.ready)} }}",
	} {
		v, err := Value(tpl, scope)
		if err != nil {
			t.Fatalf("%s: %v", tpl, err)
		}
		got, _ := json.Marshal(v)
		if strings.Contains(string(got), "null") {
			t.Errorf("%s encodes as %s", tpl, got)
		}
	}
}

// A condition runs on every event a trigger sees, so an expensive one must stop at the
// cost limit instead of tying up the gateway or a workflow task.
func TestEvaluationStopsAtTheCostLimit(t *testing.T) {
	xs := make([]any, 1000)
	for i := range xs {
		xs[i] = float64(i)
	}
	in := map[string]any{"input": map[string]any{"xs": xs}}
	if _, err := Value("${{ input.xs.size() }}", in); err != nil {
		t.Fatalf("a cheap expression failed: %v", err)
	}
	if _, err := Bool("input.xs.all(a, input.xs.all(b, a + b >= 0.0))", in); err == nil || !strings.Contains(err.Error(), "cost") {
		t.Fatalf("error = %v, want the cost limit", err)
	}
}

func TestMapIterationIsInKeyOrder(t *testing.T) {
	m := map[string]any{}
	for i := range 26 {
		m[string(rune('a'+i))] = float64(i)
	}
	in := map[string]any{"input": map[string]any{"m": m, "nested": map[string]any{"m": m}}}
	tests := []struct{ tpl, want string }{
		{"${{ input.m.map(k, k).join('') }}", "abcdefghijklmnopqrstuvwxyz"},
		{"${{ input.nested.m.filter(k, k < 'e') }}", `["a","b","c","d"]`},
		{"${{ {'z': 1, 'y': 2, 'x': 3, 'w': 4, 'v': 5, 'u': 6}.map(k, k).join('') }}", "uvwxyz"},
		{"${{ cel.bind(m, {'b': 1, 'a': 2, 'c': 3}, m.map(k, m[k])) }}", "[2,1,3]"},
		{"${{ cel.bind(m, {'a': 1e16, 'b': 1.0, 'c': -1e16}, m.map(k, m[k]).sum()) }}", "0"},
		{"${{ json.encode({'b': input.m.b, 'a': {'d': 1, 'c': 2} }) }}", `{"a":{"c":2,"d":1},"b":1}`},
		{"${{ json.encode(input.m).substring(0, 15) }}", `{"a":0,"b":1,"c`},
	}
	for _, tt := range tests {
		t.Run(tt.tpl, func(t *testing.T) {
			for range 100 {
				v, err := Value(tt.tpl, in)
				if err != nil {
					t.Fatal(err)
				}
				if got := Format(v); got != tt.want {
					t.Fatalf("got %s, want %s", got, tt.want)
				}
			}
		})
	}
}

func TestSum(t *testing.T) {
	in := map[string]any{"input": map[string]any{"amounts": []any{1.5, 2.25}, "none": []any{}}}
	tests := []struct {
		tpl  string
		want any
	}{
		{"${{ [1, 2, 3].sum() }}", int64(6)},
		{"${{ [1u, 2u].sum() }}", uint64(3)},
		{"${{ input.amounts.sum() }}", 3.75},
		{"${{ input.none.sum() }}", 0.0},
		{"${{ input.none.sum() * 1.5 }}", 0.0},
		{"${{ input.amounts.distinct().sum() }}", 3.75},
		{"${{ input.amounts.slice(0, 1).sum() }}", 1.5},
		{"${{ [input.amounts, [1.0]].flatten().sum() }}", 4.75},
		{"${{ input.amounts.sort().sum() }}", 3.75},
		{"${{ input.amounts.reverse().sum() }}", 3.75},
		{"${{ [duration('1m'), duration('1s')].sum() }}", "61s"},
		{"${{ input.amounts.map(a, a * 2.0).sum() > 7.0 }}", true},
	}
	for _, tt := range tests {
		t.Run(tt.tpl, func(t *testing.T) {
			got, err := Value(tt.tpl, in)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %#v, want %#v", got, tt.want)
			}
		})
	}
	if _, err := Value("${{ [1, 2.5].sum() }}", nil); err == nil {
		t.Error("mixed int and double summed without an error")
	}
}

func TestExtensionLibraries(t *testing.T) {
	for _, src := range []string{
		"'a,b'.split(',') == ['a', 'b']",
		"math.greatest([1, 3]) == 3",
		"[3, 1, 2].sort() == [1, 2, 3]",
		"sets.contains([1, 2], [1])",
		"base64.encode(b'hi') == 'aGk='",
		`json.parse('{"a": 1}').value().a == 1`,
		"yaml.parse('a: 1').value().a == 1",
		"yaml.encode({'b': 1, 'a': 2}) == 'a: 2\\nb: 1\\n'",
		"cel.bind(x, 2, x * x) == 4",
		"optional.of(1).orValue(2) == 1",
		"regex.replace('abc', 'b', 'x') == 'axc'",
	} {
		if ok, err := Bool(src, nil); err != nil || !ok {
			t.Errorf("%s = %v, %v", src, ok, err)
		}
	}
}

func TestCostLimitBoundaries(t *testing.T) {
	tests := []struct {
		src    string
		n      int
		within bool
	}{
		{"input.xs.sortBy(x, x.n).size() > 0", 500, true},
		{"input.xs.sortBy(x, x.n).size() > 0", 10000, true},
		{"input.xs.map(x, x.n).sum() >= 0.0", 10000, true},
		{"input.xs.map(x, x.s).distinct().size() > 0", 500, true},
		{"input.xs.map(x, x.s).distinct().size() > 0", 2000, false},
		{"lists.range(input.xs.size()).sortBy(i, -i).size() > 0", 10000, true},
		{"lists.range(input.xs.size()).sort().size() > 0", 10000, true},
		{"lists.range(input.xs.size()).sort().size() > 0", 40000, false},
		{"input.xs.all(a, input.xs.exists(b, b.n == a.n))", 500, false},
		{"input.xs.all(a, a.s in input.xs.map(b, b.s))", 2000, false},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d/%s", tt.n, tt.src), func(t *testing.T) {
			xs := make([]any, tt.n)
			for i := range xs {
				xs[i] = map[string]any{"n": float64(i), "s": fmt.Sprintf("svc-%04d", i)}
			}
			_, err := Bool(tt.src, map[string]any{"input": map[string]any{"xs": xs}})
			if tt.within && err != nil {
				t.Fatalf("want it within the limit: %v", err)
			}
			if !tt.within && (err == nil || !strings.Contains(err.Error(), "cost limit")) {
				t.Fatalf("error = %v, want the cost limit", err)
			}
		})
	}
}

func TestCanonicalEncoding(t *testing.T) {
	in := map[string]any{"input": map[string]any{
		"del":  "a\x7f",
		"flag": "Scotland \U0001F3F4\U000E0067\U000E0062\U000E0073\U000E0063\U000E0074\U000E007F",
	}}
	tests := []struct{ src, want string }{
		{"json.encode(input.del)", `"a` + "\x7f" + `"`},
		{"json.encode(input)", `{"del":"a` + "\x7f" + `","flag":"Scotland ` + "\U0001F3F4\U000E0067\U000E0062\U000E0073\U000E0063\U000E0074\U000E007F" + `"}`},
		{"json.encode({'b': [1, 2.5, {'d': null, 'c': true}], 'a': '<&>'})", `{"a":"\u003c\u0026\u003e","b":[1,2.5,{"c":true,"d":null}]}`},
		{"json.encode({1: 'a', 0: 'b', 'x': 1u})", `{"0":"b","1":"a","x":1}`},
		{"json.encode(9007199254740993)", `"9007199254740993"`},
		{"json.encode(18446744073709551615u)", `"18446744073709551615"`},
		{"json.encode(b'hi')", `"aGk="`},
		{"json.encode(duration('90s'))", `"90s"`},
		{"json.encode(timestamp('2020-01-01T00:00:00Z'))", `"2020-01-01T00:00:00Z"`},
		{"json.encode(1e21)", `1e+21`},
		{"yaml.encode({'b': 1, 'a': {'d': 'x', 'c': [1, 2.5]} })", "a:\n    c:\n        - 1\n        - 2.5\n    d: x\nb: 1\n"},
		{"yaml.encode(9007199254740993)", "\"9007199254740993\"\n"},
	}
	for _, tt := range tests {
		t.Run(tt.src, func(t *testing.T) {
			for range 20 {
				got, err := Value("${{ "+tt.src+" }}", in)
				if err != nil {
					t.Fatal(err)
				}
				if got != tt.want {
					t.Fatalf("got %q, want %q", got, tt.want)
				}
			}
		})
	}
	for _, src := range []string{
		"json.encode({1: 'a', '1': 'b'})",
		"yaml.encode({1: 'a', '1': 'b'})",
		"json.encode({true: 'a', 'true': 'b'})",
		"json.encode(1.0 / 0.0)",
	} {
		for range 20 {
			if _, err := Value("${{ "+src+" }}", in); err == nil || !strings.Contains(err.Error(), "json encode error") {
				t.Errorf("%s: error = %v, want a json encode error", src, err)
			}
		}
	}
}

func TestSortedKeysEdgeCases(t *testing.T) {
	in := map[string]any{"input": map[string]any{"s": "abc", "nothing": nil, "d": 1.5}}
	for _, tt := range []struct{ src, want string }{
		{"input.s.map(k, k)", "got 'types.String', expected iterable type"},
		{"input.nothing.exists(k, k == 'a')", "got 'types.Null', expected iterable type"},
		{"input.d.all(k, true)", "got 'types.Double', expected iterable type"},
		{"{[1]: 'a', [2]: 'b'}.map(k, k)", "map keys of type list have no order"},
		{"{{'a': 1}: 'x', {'b': 2}: 'y'}.map(k, k)", "map keys of type map have no order"},
		{"{0.0 / 0.0: 1, 1.0: 2}.map(k, k)", "have no order"},
	} {
		_, err := Value("${{ "+tt.src+" }}", in)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: error = %v, want %q", tt.src, err, tt.want)
		}
	}
	for _, tt := range []struct{ src, want string }{
		{"{1: 'a', 1u: 'b', true: 'c', 'x': 'd', null: 'e'}.map(k, k)", `[true,1,null,"x",1]`},
		{"{duration('2s'): 1, duration('1s'): 2}.map(k, k)", `["1s","2s"]`},
		{"{[1]: 'a'}.map(k, k)", `[[1]]`},
		{"{'z': 1, 'y': 2}.map(k, k.size())", `[1,1]`},
	} {
		for range 20 {
			got, err := Value("${{ "+tt.src+" }}", in)
			if err != nil {
				t.Fatal(err)
			}
			if Format(got) != tt.want {
				t.Fatalf("%s: got %s, want %s", tt.src, Format(got), tt.want)
			}
		}
	}
}
