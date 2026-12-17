package expr

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestUnderchargedCallsFailAtTheCostLimit(t *testing.T) {
	if raceEnabled {
		t.Skip("slow under the race detector, so CI runs it without -race")
	}
	timeout := EvalTimeout
	EvalTimeout = elapsedBound
	t.Cleanup(func() { EvalTimeout = timeout })
	m100k := make(map[string]any, 100_000)
	for i := range 100_000 {
		m100k[fmt.Sprintf("key-%06d", i)] = 1.0
	}
	var yamlKeys strings.Builder
	for i := range 20_000 {
		fmt.Fprintf(&yamlKeys, "key%d: v\n", i)
	}
	bigKey := strings.Repeat("k", 1<<20)
	floats := make([]any, 100_000)
	for i := range floats {
		floats[i] = float64(i)
	}
	in := map[string]any{"input": map[string]any{
		"j20k":    "[" + strings.TrimSuffix(strings.Repeat("1,", 20_000), ",") + "]",
		"jdeep":   strings.Repeat("[", 9_000) + strings.Repeat("]", 9_000),
		"m100k":   m100k,
		"ykeys":   yamlKeys.String(),
		"ydup":    strings.Repeat("key: value\n", 5_000),
		"bigkey":  bigKey,
		"bigmap":  map[string]any{bigKey: 1.0, bigKey + "2": 2.0, "a": 3.0, "b": 4.0, "c": 5.0, "d": 6.0, "e": 7.0, "f": 8.0, "g": 9.0, "h": 10.0},
		"bigkey2": strings.Clone(bigKey),
		"floats":  floats,
		"spaces":  strings.Repeat(" ", 1<<20),
	}}
	chain200 := "input.floats" + strings.Repeat(" + [1.0]", 200)
	for _, tt := range []struct{ was, src string }{
		{"220 ms building 2,000,000 values", "lists.range(100).all(i, json.parse(input.j20k).hasValue())"},
		{"149 ms nesting 900,000 lists", "lists.range(100).all(i, json.parse(input.jdeep).hasValue())"},
		{"107 ms sorting 100,000 keys", "'%s'.format([input.m100k]).size() > 0"},
		{"quadratic in the keys of one YAML mapping", "yaml.parse(input.ykeys).hasValue()"},
		{"1.9 s on 5,000 repeated YAML keys", "yaml.parse(input.ydup).hasValue()"},
		{"hashing a 1 MB key 40,000 times", "lists.range(40000).all(i, input.bigmap[input.bigkey2] == 1.0)"},
		{"hashing a 1 MB key 40,000 times", "lists.range(40000).all(i, input.bigkey2 in input.bigmap)"},
		{"1.2 s comparing a 200-link concatenation with itself", "cel.bind(L, " + chain200 + ", L == L)"},
		{"seconds and gigabytes comparing a 2,000-link concatenation", chainedBinds(20, 100, "lists.range(50000)", "L20 == L20")},
		{"seconds and gigabytes sorting a 2,000-link concatenation", chainedBinds(20, 100, "lists.range(20000)", "L20.sort().size() > 0")},
		{"seconds searching a 2,000-link concatenation", chainedBinds(20, 100, "lists.range(50000)", "7 in L20")},
		{"310 ms and 178 MB converting a 200-link concatenation", "${{ " + chain200 + " }}"},
		{"1.5 s and 832 MB converting a nested concatenation", "${{ " + chainedBinds(10, 100, "input.floats", "L10") + " }}"},
		{"70 ms and 115 MB converting 900,000 values", "${{ lists.range(900000) }}"},
		{"590 ms trimming 1 MB of spaces 900 times", "lists.range(900).exists(i, input.spaces.trim() != '')"},
	} {
		t.Run(tt.was, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			var err error
			if strings.HasPrefix(tt.src, "${{") {
				_, err = Value(tt.src, in)
			} else {
				_, err = Bool(tt.src, in)
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if err == nil || !strings.Contains(err.Error(), "cost limit") {
				t.Fatalf("error = %v, want the cost limit (was %s)", err, tt.was)
			}
			if elapsed > elapsedBound/4 {
				t.Errorf("took %v", elapsed)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 256<<20 {
				t.Errorf("allocated %d MB", allocated>>20)
			}
		})
	}
}

func chainedBinds(levels, links int, base, body string) string {
	src := body
	for i := levels; i > 0; i-- {
		src = fmt.Sprintf("cel.bind(L%d, L%d%s, %s)", i, i-1, strings.Repeat(" + [1]", links), src)
	}
	return fmt.Sprintf("cel.bind(L0, %s, %s)", base, src)
}

func TestListConcatenationIsFlat(t *testing.T) {
	for _, tt := range []struct {
		src  string
		want any
	}{
		{"${{ [1, 2] + [3] }}", []any{1.0, 2.0, 3.0}},
		{"${{ input.xs + input.ys + [9] }}", []any{1.0, 2.0, 3.0, 9.0}},
		{"${{ (input.xs + input.ys).sortBy(x, -x) }}", []any{3.0, 2.0, 1.0}},
		{"${{ input.n + 1.0 }}", 2.0},
		{"${{ input.s + '!' }}", "a!"},
		{"${{ 'a' + 'b' }}", "ab"},
		{"${{ [1, 2].map(x, x + 1) }}", []any{2.0, 3.0}},
		{"${{ [[1], [2]].map(x, x + [0]) }}", []any{[]any{1.0, 0.0}, []any{2.0, 0.0}}},
	} {
		got, err := Value(tt.src, map[string]any{"input": map[string]any{"xs": []any{1.0}, "ys": []any{2.0, 3.0}, "n": 1.0, "s": "a"}})
		if err != nil {
			t.Errorf("%s: %v", tt.src, err)
			continue
		}
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s = %#v, want %#v", tt.src, got, tt.want)
		}
	}
	if _, err := Value("${{ input.xs + 1 }}", map[string]any{"input": map[string]any{"xs": []any{1.0}}}); err == nil {
		t.Error("a list plus an int evaluated")
	}
	if _, err := Bool("lists.range(30000).map(i, [i]).size() > 0", nil); err != nil {
		t.Error(err)
	}
}

func TestCaseFoldingFitsLargeDiffs(t *testing.T) {
	diff := strings.Repeat("+ func (s *Server) Handle(w http.ResponseWriter, r *http.Request) error {\n", 13_000)
	if len(diff) < 900_000 {
		t.Fatalf("diff is %d bytes", len(diff))
	}
	for _, src := range []string{
		"input.diff.lowerAscii().contains('password')",
		"input.diff.upperAscii().contains('PASSWORD')",
		"input.diff.trim().size() > 0",
	} {
		if _, err := Bool(src, map[string]any{"input": map[string]any{"diff": diff}}); err != nil {
			t.Errorf("%s: %v", src, err)
		}
	}
}

func TestJSONParseReadsNumbersAsDoubles(t *testing.T) {
	in := map[string]any{"input": map[string]any{"s": `{"items": [{"n": 10, "c": 2.5}, {"n": 3, "c": 1}], "deep": [[1]], "big": 12345678901234567890}`}}
	for _, tt := range []struct {
		tpl  string
		want any
	}{
		{"${{ json.parse(input.s).value().items.map(i, i.n).sum() }}", 13.0},
		{"${{ json.parse(input.s).value().items.map(i, i.c).sum() }}", 3.5},
		{"${{ json.parse(input.s).value().items.sortBy(i, i.c).map(i, i.n) }}", []any{3.0, 10.0}},
		{"${{ json.parse(input.s).value().items.map(i, i.n).sort() }}", []any{3.0, 10.0}},
		{"${{ json.parse(input.s).value().items[0].n == 10 }}", true},
		{"${{ json.parse(input.s).value().items[0].n }}", 10.0},
		{"${{ json.parse(input.s).value().big }}", 12345678901234567890.0},
		{"${{ json.parse('not json').orValue('none') }}", "none"},
		{"${{ json.parse('null').hasValue() }}", true},
		{"${{ json.parse('\"text\"').value() }}", "text"},
	} {
		got, err := Value(tt.tpl, in)
		if err != nil {
			t.Errorf("%s: %v", tt.tpl, err)
			continue
		}
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s = %#v, want %#v", tt.tpl, got, tt.want)
		}
	}
}

func TestSortByIsStable(t *testing.T) {
	items := make([]any, 200)
	for i := range items {
		items[i] = map[string]any{"id": float64(i), "group": float64(i % 3)}
	}
	v, err := Value("${{ input.items.sortBy(i, i.group).map(i, i.id) }}", map[string]any{"input": map[string]any{"items": items}})
	if err != nil {
		t.Fatal(err)
	}
	ids := v.([]any)
	for i := 1; i < len(ids); i++ {
		a, b := ids[i-1].(float64), ids[i].(float64)
		if int(a)%3 == int(b)%3 && a > b {
			t.Fatalf("ids %v and %v of one group came back out of order", a, b)
		}
	}
	if _, err := Value("${{ [3, 1, 2].sortBy(x, -x) }}", nil); err != nil {
		t.Error(err)
	}
	if _, err := Value("${{ ['b', 'a'].sortBy(x, x) }}", nil); err != nil {
		t.Error(err)
	}
	if _, err := Value("${{ [1, 2].sortBy(x, [x]) }}", nil); err == nil {
		t.Error("list keys sorted without an error")
	}
	if _, err := Value("${{ input.xs.sortBy(x, x) }}", map[string]any{"input": map[string]any{"xs": []any{1.0, "a"}}}); err == nil || !strings.Contains(err.Error(), "one type") {
		t.Errorf("mixed keys = %v, want an error", err)
	}
}

func TestTemplateHolesShareOneBudget(t *testing.T) {
	hole := "${{ lists.range(90000).all(i, i >= 0) }}"
	tpl := strings.Repeat(hole+" ", 12)
	start := time.Now()
	_, err := Value(tpl, nil)
	if err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Fatalf("error = %v, want the cost limit", err)
	}
	if elapsed := time.Since(start); elapsed > elapsedBound/4 {
		t.Errorf("took %v", elapsed)
	}
	hole = "${{ lists.range(20000).all(i, input.huge.startsWith('a')) }}"
	start = time.Now()
	if _, err := Value(hole, costVars); err != nil {
		t.Fatalf("one hole: %v", err)
	}
	one := time.Since(start)
	timeout := EvalTimeout
	EvalTimeout = time.Millisecond
	t.Cleanup(func() { EvalTimeout = timeout })
	start = time.Now()
	_, err = Value(strings.Repeat(hole+" ", 12), costVars)
	if elapsed := time.Since(start); elapsed > 3*one {
		t.Errorf("12 holes took %v, one hole %v, under a %v deadline", elapsed, one, EvalTimeout)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the deadline", err)
	}
	EvalTimeout = timeout
	if _, err := Value("${{ 1 + 1 }} and ${{ 'a' + 'b' }}", nil); err != nil {
		t.Error(err)
	}
}

func TestBudgetIsSharedAcrossCalls(t *testing.T) {
	timeout := EvalTimeout
	EvalTimeout = elapsedBound
	t.Cleanup(func() { EvalTimeout = timeout })
	b := NewBudget(context.Background())
	for i := range 10 {
		_, err := b.Bool("lists.range(30000).all(i, i >= 0)", nil)
		if i < 4 && err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if i >= 6 && (err == nil || !strings.Contains(err.Error(), "cost limit")) {
			t.Fatalf("call %d: error = %v, want the cost limit", i, err)
		}
	}
	if _, err := Bool("lists.range(30000).all(i, i >= 0)", nil); err != nil {
		t.Errorf("a fresh budget: %v", err)
	}
}

func TestAnEndedBudgetStartsNoEvaluation(t *testing.T) {
	Overrun = func(src string) { t.Errorf("%s ran after its deadline", src) }
	t.Cleanup(func() { Overrun = nil })
	ctx, cancel := context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	b := NewBudget(ctx)
	for _, src := range []string{"true", "'a'.matches('(a|b)*c')"} {
		if _, err := b.Bool(src, nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s: error = %v, want the deadline", src, err)
		}
	}
}
