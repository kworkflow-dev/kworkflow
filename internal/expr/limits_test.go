package expr

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

var documentedLimits = map[string]int{
	"map(p, p.name) items":                         62_000,
	"filter(p, true) keeping maps of three fields": 47_000,
	"sortBy items":                                 21_000,
	"iterable map keys":                            30_000,
	"distinct() ints":                              1000,
	"distinct() 35-character paths":                1000,
	"sets.contains(xs, xs) ints":                   1000,
	"xs.all(a, xs.exists(b, b == a)) items":        470,
	"matches('a*b') characters":                    2_000_000,
	"matches('(a|b)*c') characters":                1_400_000,
	"lists.range(n)":                               997_000,
	"json.parse characters":                        500_000,
	"yaml.parse keys in one mapping":               4_400,
	"lowerAscii characters":                        3_300_000,
	"format map keys":                              28_000,
	"lists.range(n) returned":                      333_000,
}

func TestDocumentedLimits(t *testing.T) {
	if raceEnabled {
		t.Skip("slow under the race detector, so CI runs it without -race")
	}
	skill, err := os.ReadFile("../../skills/kworkflow/SKILL.md")
	if err != nil {
		t.Fatal(err)
	}
	cheap := func(src string, start time.Duration) {
		if took := testutil.CPUTime() - start; took > elapsedBound {
			t.Errorf("%s: took %v of CPU time, more than it is charged for", src, took)
		}
	}
	fits := func(src string, vars map[string]any) bool {
		start := cpuStart()
		_, err := Bool(src, vars)
		cheap(src, start)
		if err != nil && !strings.Contains(err.Error(), "cost limit") {
			t.Fatalf("%s: %v", src, err)
		}
		return err == nil
	}
	floats := func(n int) []any {
		xs := make([]any, n)
		for i := range xs {
			xs[i] = float64(i)
		}
		return xs
	}
	people := func(n int) []any {
		xs := make([]any, n)
		for i := range xs {
			xs[i] = map[string]any{"a": 1.0, "name": "p", "cost": 2.0}
		}
		return xs
	}
	input := func(p any) map[string]any { return map[string]any{"input": map[string]any{"p": p}} }
	measure := map[string]func(n int) bool{
		"map(p, p.name) items":                         func(n int) bool { return fits("input.p.map(p, p.name).size() > 0", input(people(n))) },
		"filter(p, true) keeping maps of three fields": func(n int) bool { return fits("input.p.filter(p, true).size() > 0", input(people(n))) },
		"sortBy items":                                 func(n int) bool { return fits("input.p.sortBy(x, -x).size() > 0", input(floats(n))) },
		"iterable map keys": func(n int) bool {
			m := make(map[string]any, n)
			for i := range n {
				m[fmt.Sprintf("k%06d", i)] = 1.0
			}
			return fits("input.p.all(k, true)", input(m))
		},
		"distinct() ints":                       func(n int) bool { return fits("input.p.distinct().size() > 0", input(floats(n))) },
		"distinct() 35-character paths":         func(n int) bool { return fits("input.p.distinct().size() > 0", input(paths(n, n))) },
		"sets.contains(xs, xs) ints":            func(n int) bool { return fits("sets.contains(input.p, input.p)", input(floats(n))) },
		"xs.all(a, xs.exists(b, b == a)) items": func(n int) bool { return fits("input.p.all(a, input.p.exists(b, b == a))", input(floats(n))) },
		"matches('a*b') characters":             func(n int) bool { return fits("input.p.matches('a*b')", input(strings.Repeat("a", n))) },
		"matches('(a|b)*c') characters":         func(n int) bool { return fits("input.p.matches('(a|b)*c')", input(strings.Repeat("a", n))) },
		"lists.range(n)": func(n int) bool {
			return n <= 1_000_000 && fits(fmt.Sprintf("lists.range(%d).size() > 0", n), nil)
		},
		"lists.range(n) returned": func(n int) bool {
			if n > 1_000_000 {
				return false
			}
			src := fmt.Sprintf("${{ lists.range(%d) }}", n)
			start := cpuStart()
			_, err := Value(src, nil)
			cheap(src, start)
			if err != nil && !strings.Contains(err.Error(), "cost limit") {
				t.Fatal(err)
			}
			return err == nil
		},
		"json.parse characters": func(n int) bool {
			return fits("json.parse(input.p).hasValue()", input("["+strings.Repeat("1,", (n-2)/2)+"1]"))
		},
		"yaml.parse keys in one mapping": func(n int) bool {
			var doc strings.Builder
			for i := range n {
				fmt.Fprintf(&doc, "k%d: v\n", i)
			}
			return fits("yaml.parse(input.p).hasValue()", input(doc.String()))
		},
		"lowerAscii characters": func(n int) bool { return fits("input.p.lowerAscii().size() > 0", input(strings.Repeat("A", n))) },
		"format map keys": func(n int) bool {
			m := make(map[string]any, n)
			for i := range n {
				m[fmt.Sprintf("k%06d", i)] = 1.0
			}
			return fits("'%s'.format([input.p]).size() > 0", input(m))
		},
	}
	for name, want := range documentedLimits {
		t.Run(name, func(t *testing.T) {
			f := measure[name]
			lo, hi := want/4, want*4
			if !f(lo) || f(hi) {
				t.Fatalf("%d should fit and %d should not", lo, hi)
			}
			for hi-lo > max(want/200, 1) {
				mid := (lo + hi) / 2
				if f(mid) {
					lo = mid
				} else {
					hi = mid
				}
			}
			t.Logf("largest that fits: %d", lo)
			if lo < want*9/10 || lo > want*11/10 {
				t.Errorf("measured %d, the table says about %d", lo, want)
			}
			if quoted := withCommas(want); !strings.Contains(string(skill), quoted) {
				t.Errorf("SKILL.md does not quote %s", quoted)
			}
		})
	}
}

func withCommas(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func paths(n, uniques int) []any {
	xs := make([]any, n)
	for i := range xs {
		xs[i] = fmt.Sprintf("src/components/widgets/file_%03d.go", i%uniques)
	}
	return xs
}
