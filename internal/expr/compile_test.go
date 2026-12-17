package expr

import (
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestAnExpressionCompilesOnce(t *testing.T) {
	src := "event.type == 'push' && event.data.n > 1"
	first, err := compile(src)
	if err != nil {
		t.Fatal(err)
	}
	again, err := compile(src)
	if err != nil {
		t.Fatal(err)
	}
	if first != again {
		t.Error("the second compile of one text built a new AST")
	}

	_, want := compile("event.type ==")
	_, got := compile("event.type ==")
	if want == nil || got == nil || got.Error() != want.Error() {
		t.Errorf("a text that fails to compile: first %v, then %v", want, got)
	}
}

func TestOneExpressionEvaluatesConcurrently(t *testing.T) {
	src := "event.data.items.map(x, x * 2.0).sum() == 12.0"
	vars := map[string]any{"event": map[string]any{"data": map[string]any{"items": []any{1.0, 2.0, 3.0}}}}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 50 {
				if ok, err := Bool(src, vars); err != nil || !ok {
					t.Errorf("Bool = %v, %v", ok, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// Nested lists keep the most heap for their weight of the shapes measured. The bound is the
// one docs/operations.md states.
func TestCompiledHeapIsBounded(t *testing.T) {
	if raceEnabled {
		t.Skip("slow under the race detector, so CI runs it without -race")
	}
	nest := func(open, close string, depth int) func(i int) string {
		return func(i int) string {
			return strings.Repeat(open, depth) + strconv.Itoa(i) + strings.Repeat(close, depth)
		}
	}
	shapes := map[string]func(i int) string{
		"nested lists": nest("[", "]", 40),
		"nested maps":  nest("{'a': ", "}", 10),
		"all and exists": func(i int) string {
			return fmt.Sprintf("event.items.all(x, x.exists(y, y.all(z, z.exists(w, w > %d))))", i)
		},
		"literals": func(i int) string { return fmt.Sprintf("{'a': [1, 2, 3], 'b': {'c': %d}, 'd': ['x', 'y']}", i) },
		"OR chain": func(i int) string { return fmt.Sprintf("event.n > %d", i) + strings.Repeat(" || event.n > 0", 50) },
		"tiny":     func(i int) string { return fmt.Sprintf("event.n > %d", i) },
		"errors":   func(i int) string { return fmt.Sprintf("event.n > %d &&", i) },
		"a hole cut from a long template": func(i int) string {
			return (strings.Repeat("x", 16000) + fmt.Sprintf("event.n > %d", i))[16000:]
		},
		"a wide character in a comment": func(i int) string {
			return fmt.Sprintf("event.n > %d // \U0001F600", i) + strings.Repeat(" ", 60000)
		},
	}
	const bound = 40 << 20
	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			compiled.Clear()
			before := heap()
			added := 0
			for i := 0; added < maxCompiledWeight*5/4; i++ {
				src := shape(i)
				ast, err := compile(src)
				added += weigh(src, ast, err)
			}
			kept := int(heap()) - int(before)
			t.Logf("%d entries, weight %d, heap %.1f MiB", compiled.Len(), compiledWeight, float64(kept)/(1<<20))
			if compiledWeight > maxCompiledWeight {
				t.Errorf("weight %d kept, more than %d", compiledWeight, maxCompiledWeight)
			}
			if kept > bound {
				t.Errorf("%.1f MiB of heap kept, more than %d MiB", float64(kept)/(1<<20), bound>>20)
			}
			if _, ok := compiled.Get(shape(0)); ok {
				t.Error("the least recently used expression was kept past the bound")
			}
		})
	}
}

func heap() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func TestAHeavyExpressionIsNotKept(t *testing.T) {
	small := "event.n > -1"
	if _, err := compile(small); err != nil {
		t.Fatal(err)
	}
	heavy := "event.n > 0" + strings.Repeat(" || event.n > 0", 1000)
	if _, err := compile(heavy); err != nil {
		t.Fatal(err)
	}
	if _, ok := compiled.Get(heavy); ok {
		t.Error("an expression heavier than a sixteenth of the bound was kept")
	}
	huge := strings.Repeat("x", maxCompiledWeight)
	if _, err := compile(huge); err == nil {
		t.Fatal("a text longer than CEL's limit compiled")
	}
	if _, ok := compiled.Get(small); !ok {
		t.Error("a text heavier than the whole bound emptied the cache")
	}
}
