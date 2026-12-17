package expr

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

var costVars = func() map[string]any {
	keys := map[string]any{}
	for i := range 100000 {
		keys[fmt.Sprintf("key-%d", i)] = 1.0
	}
	big := map[string]any{}
	for i := range 10000 {
		big[fmt.Sprintf("k%05d", i)] = float64(i)
	}
	xs := make([]any, 20000)
	for i := range xs {
		xs[i] = map[string]any{"n": float64(i), "s": fmt.Sprintf("svc-%05d", i)}
	}
	nums := make([]any, 50000)
	for i := range nums {
		nums[i] = float64(i)
	}
	people := make([]any, 50000)
	for i := range people {
		people[i] = map[string]any{"a": float64(i), "name": fmt.Sprintf("p%d", i), "cost": float64(i % 97)}
	}
	huge := strings.Repeat("a", 1<<20)
	return map[string]any{"input": map[string]any{"m": keys, "big": big, "xs": xs, "nums": nums, "people": people, "huge": huge, "huge2": huge + "b", "wide": strings.Repeat("é", 1<<19)}}
}()

func tenfoldBinds(levels int, then string) string {
	src := "[1,2,3,4,5,6,7,8,9,10]"
	for i := 1; i < levels; i++ {
		v := string(rune('a' + i))
		src = fmt.Sprintf("cel.bind(%s, %s, [%s])", v, src, strings.TrimSuffix(strings.Repeat(v+",", 10), ","))
	}
	return fmt.Sprintf("cel.bind(g, %s, %s)", src, then)
}

func TestCostLimitStopsWorkEarly(t *testing.T) {
	if raceEnabled {
		t.Skip("slow under the race detector, so CI runs it without -race")
	}
	// The deadline is lifted so the race detector's slowdown can't preempt the cost limit.
	timeout := EvalTimeout
	EvalTimeout = elapsedBound
	t.Cleanup(func() { EvalTimeout = timeout })
	in := costVars
	longPattern := strings.Repeat("[a-z]{1000}", 8)
	for _, tt := range []struct{ cause, src string }{
		{"a call reads its whole list but is charged 1", "cel.bind(L, dyn(lists.range(20000)), lists.range(30000).all(i, math.greatest(L) >= 0))"},
		{"a call reads its whole list but is charged 1", "cel.bind(L, dyn(lists.range(20000)), lists.range(30000).all(i, math.least(L) >= 0))"},
		{"a call reads its whole list but is charged 1", "input.nums.all(x, math.greatest(input.nums) > -1.0)"},
		{"a call reads its whole list but is charged 1", "lists.range(20000).all(i, input.huge.size() > 0)"},
		{"a call reads its whole list but is charged 1", "input.xs.all(x, input.nums == input.nums)"},
		{"a call reads its whole list but is charged 1", "lists.range(20000).all(i, size(input.huge) > 0)"},
		{"a pairwise call is charged pairs, not element size", "cel.bind(base, lists.range(1000), lists.range(400).map(i, base+[i]).distinct().size() > 0)"},
		{"a pairwise call is charged pairs, not element size", "cel.bind(base, lists.range(1000), cel.bind(L, lists.range(400).map(i, base+[i]), sets.contains(L, L)))"},
		{"a pairwise call is charged pairs, not element size", "cel.bind(base, lists.range(1000), cel.bind(L, lists.range(400).map(i, base+[i]), lists.range(400).all(j, !((base+[-1]) in L))))"},
		{"a pattern is charged its text, not its compiled size", "cel.bind(p, '" + longPattern + "', lists.range(20000).all(i, !'x'.matches(p)))"},
		{"a pattern is charged its text, not its compiled size", "cel.bind(p, '" + longPattern + "', lists.range(20000).all(i, regex.replace('x', p, 'y') == 'x'))"},
		{"a pattern is charged its text, not its compiled size", "input.huge.matches('[ab]{0,1000}c')"},
		{"a pattern is charged its text, not its compiled size", "regex.extractAll(input.huge, '[ab]{0,1000}c').size() > 0"},
		{"a pattern is charged its text, not its compiled size", "regex.extract(input.huge, '[ab]{0,1000}c').hasValue()"},
		{"a comprehension sorts its map's keys", "lists.range(1000).all(i, input.m.exists(k, true))"},
		{"a comprehension sorts its map's keys", "input.big.all(k, input.big.exists(j, j.startsWith('k')))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, dyn(lists.range(300000).reverse()), lists.range(2000).all(i, l.sum() > 0))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, dyn(lists.range(300000).reverse()), lists.range(200).all(i, size(l.sort()) > 0))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, input.xs.map(x, x.s), input.xs.all(x, l.sort().size() > 0))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, input.xs.map(x, x.s), input.xs.all(x, l.sortBy(s, s).size() > 0))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, input.xs.map(x, x.s), input.xs.all(x, '%s'.format([l]).size() > 0))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, input.xs.map(x, x.s), input.xs.all(x, json.encode(l).size() > 0))"},
		{"a call with dyn arguments has no overload", "cel.bind(l, input.xs.map(x, x.s), input.xs.all(x, yaml.encode(l).size() > 0))"},
		{"a call with dyn arguments has no overload", "input.xs.all(x, x in input.xs)"},
		{"a call with dyn arguments has no overload", "lists.range(1000).all(i, (input.huge + input.huge).size() > 0)"},
		{"a call with dyn arguments has no overload", "lists.range(1000).all(i, input.xs.reverse().size() > 0)"},
		{"a call with dyn arguments has no overload", "lists.range(20000).all(i, input.huge < input.huge2)"},
		{"a quadratic call is charged after the work", "lists.range(40000).distinct().size() > 0"},
		{"a quadratic call is charged after the work", "dyn(lists.range(300000)).distinct().size() > 0"},
		{"a quadratic call is charged after the work", "dyn(lists.range(300000)).sort().size() > 0"},
		{"a quadratic call is charged after the work", "lists.range(300000).sortBy(i, -i).size() > 0"},
		{"a quadratic call is charged after the work", "sets.intersects(lists.range(30000), lists.range(30000).map(i, -i-1))"},
		{"a quadratic call is charged after the work", "cel.bind(l, input.xs.map(x, x.s), input.xs.all(x, sets.contains(l, l)))"},
	} {
		t.Run(tt.cause+"/"+tt.src, func(t *testing.T) {
			start := time.Now()
			_, err := Bool(tt.src, in)
			if elapsed := time.Since(start); elapsed > elapsedBound {
				t.Errorf("took %v", elapsed)
			}
			if err == nil || !strings.Contains(err.Error(), "cost limit") {
				t.Fatalf("error = %v, want the cost limit", err)
			}
		})
	}
}

func TestCrossProductListFunctionsAreOff(t *testing.T) {
	for _, src := range []string{"[1].hasAny([1])", "[1].hasAll([1])", "[1].hasOnly([1])", "[1].hasExactly([1])"} {
		if err := Check(src, TriggerScope); err == nil || !strings.Contains(err.Error(), "undeclared reference") {
			t.Errorf("%s: error = %v, want undeclared", src, err)
		}
	}
}

// The plain values pad the document under yaml.v3's alias ratio check, which otherwise
// refuses it before cel-go's 10 MB cap on the expanded form.
func yamlBomb(leafLen, pad, top, levels int) string {
	lines := []string{"p: [" + strings.TrimSuffix(strings.Repeat("0, ", pad), ", ") + "]", "a0: &a0 \"" + strings.Repeat("x", leafLen) + "\""}
	for i := 1; i <= levels; i++ {
		lines = append(lines, fmt.Sprintf("a%d: &a%d [%s]", i, i, strings.TrimSuffix(strings.Repeat(fmt.Sprintf("*a%d, ", i-1), 10), ", ")))
	}
	lines = append(lines, "b: ["+strings.TrimSuffix(strings.Repeat(fmt.Sprintf("*a%d, ", levels), top), ", ")+"]")
	return strings.Join(lines, "\n")
}

func TestYAMLAliasBombFailsBeforeExpanding(t *testing.T) {
	bomb := yamlBomb(3000, 4000, 10, 4)
	if len(bomb) > 20_000 {
		t.Fatalf("the bomb is %d bytes, it should be small", len(bomb))
	}
	for _, src := range []string{"size(yaml.parse(input.y).value().b) > 0", "yaml.parse(input.y).hasValue()"} {
		t.Run(src, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			_, err := Bool(src, map[string]any{"input": map[string]any{"y": bomb}})
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if err == nil || !strings.Contains(err.Error(), "cost limit") {
				t.Fatalf("error = %v, want the cost limit", err)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
				t.Errorf("allocated %d MB", allocated>>20)
			}
			if elapsed > elapsedBound {
				t.Errorf("took %v", elapsed)
			}
		})
	}
	v, err := Value("${{ yaml.parse(input.y).value().b.size() }}", map[string]any{"input": map[string]any{"y": yamlBomb(3, 10, 5, 2)}})
	if err != nil || v != int64(5) {
		t.Errorf("a small document with aliases = %v, %v, want 5", v, err)
	}
}

// indexOf and lastIndexOf compare the needle at every position, and replace builds its
// output, before cel-go charges either.
func TestStringSearchAndReplaceAreChargedBeforeTheWork(t *testing.T) {
	for _, src := range []string{
		"input.huge.indexOf(input.huge.substring(0, 20000) + 'b') < 0",
		"input.huge.lastIndexOf(input.huge.substring(0, 5000) + 'b') < 0",
		"input.huge.indexOf(input.huge.substring(0, 20000) + 'b', 1) < 0",
		"cel.bind(s, lists.range(20000).map(i, 'a').join(), cel.bind(t, s + s + s + s + s, cel.bind(u, t + t + t + t + t, u.lastIndexOf(s + 'b', 1) < 0)))",
		"cel.bind(s, lists.range(30000).map(i, 'a').join(), s.replace('a', s).size() > 0)",
		"cel.bind(s, lists.range(30000).map(i, 'a').join(), s.replace('a', s, 20000).size() > 0)",
		"cel.bind(s, lists.range(30000).map(i, 'a').join(), s.replace('', s).size() > 0)",
	} {
		t.Run(src, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			_, err := Bool(src, costVars)
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if err == nil || !strings.Contains(err.Error(), "cost limit") {
				t.Fatalf("error = %v, want the cost limit", err)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
				t.Errorf("allocated %d MB", allocated>>20)
			}
			if elapsed > elapsedBound/10 {
				t.Errorf("took %v", elapsed)
			}
		})
	}
}

func optBinds(levels int, then string) string {
	src := "[1,2,3,4,5,6,7,8,9,10]"
	for i := 1; i < levels; i++ {
		v := string(rune('a' + i))
		src = fmt.Sprintf("cel.bind(%s, %s, [%s])", v, src, strings.TrimSuffix(strings.Repeat("optional.of("+v+"),", 10), ","))
	}
	return fmt.Sprintf("cel.bind(g, %s, %s)", src, then)
}

func TestOptionalsDoNotHideSize(t *testing.T) {
	for _, then := range []string{"g", "json.encode(g).size()", "yaml.encode(g).size()", "'%s'.format([g]).size()", "g == g", "g in [g]", "sets.contains([g], [g])", "[g, g].distinct().size()"} {
		t.Run(then, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			_, err := Value("${{ "+optBinds(7, then)+" }}", nil)
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if err == nil || !strings.Contains(err.Error(), "cost limit") {
				t.Fatalf("error = %v, want the cost limit", err)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
				t.Errorf("allocated %d MB", allocated>>20)
			}
			if elapsed > elapsedBound {
				t.Errorf("took %v", elapsed)
			}
		})
	}
	src := "cel.bind(L, dyn(input.nums), lists.range(20000).all(i, optional.of(L) == optional.of(L)))"
	if _, err := Bool(src, costVars); err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Errorf("error = %v, want the cost limit", err)
	}
}

func TestComparisonsWalkOnlyWhatTheyCharge(t *testing.T) {
	terms := make([]string, 2000)
	for i := range terms {
		terms[i] = fmt.Sprintf("%d != input.xs", i)
	}
	for _, src := range []string{"lists.range(240).all(i, i != input.xs)", strings.Join(terms, " && "), "lists.range(240).all(i, input.xs != i)"} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		ok, err := Bool(src, costVars)
		elapsed := time.Since(start)
		runtime.ReadMemStats(&after)
		if err != nil || !ok {
			t.Errorf("%.60s: %v, %v, want true", src, ok, err)
		}
		if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
			t.Errorf("%.60s: allocated %d MB", src, allocated>>20)
		}
		if elapsed > elapsedBound/4 {
			t.Errorf("%.60s: took %v", src, elapsed)
		}
	}
	// A chain without a comprehension never checks the deadline, so the cost limit alone
	// must stop one whose terms do real work.
	for i := range terms {
		terms[i] = "input.xs == input.xs"
	}
	start := time.Now()
	_, err := Bool(strings.Join(terms, " && "), costVars)
	if elapsed := time.Since(start); elapsed > elapsedBound {
		t.Errorf("took %v", elapsed)
	}
	if err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Errorf("error = %v, want the cost limit", err)
	}
}

func TestDistinctFitsRealisticLists(t *testing.T) {
	for _, src := range []string{
		"lists.range(500).map(i, 'src/components/widgets/file_' + string(i) + '.go').distinct().size() == 500",
		"lists.range(500).map(i, 'src/components/widgets/file_' + string(i % 50) + '.go').distinct().size() == 50",
		"lists.range(9000).map(i, 'src/components/widgets/file_' + string(i % 30) + '.go').distinct().size() == 30",
		"lists.range(900).distinct().size() == 900",
		"[1, 1.0, 'a', 'a', [1], [1], {'a': 1}, {'a': 1}, optional.of(1), optional.of(1)].distinct().size() == 5",
	} {
		ok, err := Bool(src, nil)
		if err != nil || !ok {
			t.Errorf("%s: %v, %v", src, ok, err)
		}
	}
}

func pushEvent() map[string]any {
	repo := map[string]any{}
	for i := range 100 {
		repo[fmt.Sprintf("field_%03d", i)] = fmt.Sprintf("https://api.github.com/repos/acme/widgets/thing/%d", i)
	}
	commits := make([]any, 300)
	for i := range commits {
		files := make([]any, 30)
		for j := range files {
			files[j] = fmt.Sprintf("src/pkg%02d/file_%03d.go", j%7, j)
		}
		commits[i] = map[string]any{
			"id": fmt.Sprintf("%040d", i), "message": fmt.Sprintf("fix: commit %d message with some descriptive text here", i),
			"author":    map[string]any{"name": "Octo Cat", "email": "octo@example.com", "username": "octocat"},
			"added":     files[:10],
			"modified":  files[10:25],
			"removed":   files[25:],
			"url":       fmt.Sprintf("https://github.com/acme/widgets/commit/%040d", i),
			"distinct":  true,
			"timestamp": "2026-11-24T10:00:00Z",
		}
	}
	labels := make([]any, 20)
	for i := range labels {
		labels[i] = map[string]any{"name": fmt.Sprintf("label-%d", i), "color": "ff0000", "id": float64(i)}
	}
	return map[string]any{"ref": "refs/heads/main", "repository": repo, "commits": commits, "head_commit": commits[0], "labels": labels}
}

func TestRealisticPushPayloadFits(t *testing.T) {
	vars := map[string]any{"event": pushEvent()}
	for _, src := range []string{
		"json.encode(event).size() > 300000",
		"size(yaml.encode(event)) > 300000",
		"event.commits.filter(c, c.added.exists(f, f.startsWith('src/pkg01/'))).size() == 300",
		"event.commits.filter(c, c.author.name == 'Octo Cat').size() == 300",
		"event.commits.map(c, {'sha': c.id, 'msg': c.message, 'files': c.added + c.modified + c.removed}).size() == 300",
		"event.commits.map(c, c.added + c.modified + c.removed).flatten().distinct().size() == 30",
		"event.commits.all(c, c.author == event.head_commit.author)",
		"event.commits.exists(c, c == event.head_commit)",
		"event.commits.filter(c, c != event.head_commit).size() == 299",
		"event.commits.map(c, c.added).flatten().size() == 3000",
		"event.commits.sortBy(c, c.timestamp).map(c, c.id).size() == 300",
		"event.commits.filter(c, 'src/pkg01/file_001.go' in c.added).size() == 300",
		"event.commits.map(c, c.added.filter(f, f.endsWith('.go')).size()).sum() == 3000",
		"event.commits.all(c, c.added.all(f, !(f in event.head_commit.removed)))",
		"event.commits.filter(c, event.labels.exists(l, c.message.contains(l.name))).size() == 0",
		"json.encode(event.commits.map(c, {'id': c.id, 'files': c.added})).size() > 0",
	} {
		start := time.Now()
		ok, err := Bool(src, vars)
		if elapsed := time.Since(start); elapsed > envelopeBound {
			t.Errorf("%s: took %v", src, elapsed)
		}
		if err != nil || !ok {
			t.Errorf("%s: %v, %v", src, ok, err)
		}
	}
}

func TestSharedStructuresFailBeforeMaterializing(t *testing.T) {
	for _, then := range []string{"g", "json.encode(g).size()", "yaml.encode(g).size()", "'%s'.format([g]).size()", "g == g", "[g].flatten(10).size()"} {
		t.Run(then, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			_, err := Value("${{ "+tenfoldBinds(7, then)+" }}", nil)
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if err == nil || !strings.Contains(err.Error(), "cost limit") {
				t.Fatalf("error = %v, want the cost limit", err)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
				t.Errorf("allocated %d MB", allocated>>20)
			}
			if elapsed > elapsedBound {
				t.Errorf("took %v", elapsed)
			}
		})
	}
	if _, err := Value("${{ "+tenfoldBinds(5, "g.size()")+" }}", nil); err != nil {
		t.Errorf("five levels, 100,000 leaves, should fit: %v", err)
	}
}

func TestDeadlineStopsARunaway(t *testing.T) {
	src := "lists.range(20000).all(i, input.huge.startsWith('a'))"
	if _, err := Bool(src, costVars); err != nil {
		t.Fatalf("under the cost limit, the expression should pass: %v", err)
	}
	timeout := EvalTimeout
	EvalTimeout = time.Millisecond
	t.Cleanup(func() { EvalTimeout = timeout })
	start := time.Now()
	_, err := Bool(src, costVars)
	if elapsed := time.Since(start); elapsed > elapsedBound/10 {
		t.Errorf("took %v", elapsed)
	}
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "deadline") {
		t.Fatalf("error = %v, want the deadline", err)
	}
}

func TestCostLimitEnvelope(t *testing.T) {
	if raceEnabled {
		t.Skip("slow under the race detector, so CI runs it without -race")
	}
	timeout := EvalTimeout
	EvalTimeout = time.Minute
	t.Cleanup(func() { EvalTimeout = timeout })
	var slowest time.Duration
	for _, src := range []string{
		"input.huge.matches('(a|b)*c')",
		"input.huge.matches('a*b')",
		"lists.range(4).all(i, input.huge.reverse().size() > 0)",
		"json.encode(input.xs).size() > 0",
		"'%s'.format([input.xs]).size() > 0",
		"input.xs.sortBy(x, -x.n).size() > 0",
		"input.nums.slice(0, 20000).sortBy(x, -x).size() > 0",
		"input.nums.slice(0, 690).distinct().size() > 0",
		"sets.contains(input.nums.slice(0, 900), input.nums.slice(0, 900))",
		"input.nums.all(x, x >= 0.0)",
		"input.big.exists(k, k == 'k09999')",
		"json.encode(input.people).size() > 0",
		"yaml.encode(input.xs).size() > 0",
		"'%s'.format([input.people.slice(0, 20000)]).size() > 0",
		"input.people.filter(p, p.cost > 50.0).size() > 0",
		"input.people.map(p, p.name).size() > 0",
		"input.xs.slice(0, 9).all(x, input.nums == input.nums)",
		"lists.range(900).all(i, input.xs.slice(0, 1000).size() > 0)",
		"cel.bind(L, dyn(lists.range(20000)), lists.range(45).all(i, math.greatest(L) >= 0))",
		"lists.range(9).all(i, (input.nums + input.nums).size() > 0)",
		"lists.range(9).all(i, input.wide.substring(0, 1).size() > 0)",
		"lists.range(4).all(i, input.wide.reverse().size() > 0)",
		"${{ lists.range(330000) }}",
		"${{ input.people.slice(0, 40000) }}",
		"${{ input.nums.map(n, n + 1.0) }}",
	} {
		start := time.Now()
		var err error
		if strings.HasPrefix(src, "${{") {
			_, err = Value(src, costVars)
		} else {
			_, err = Bool(src, costVars)
		}
		elapsed := time.Since(start)
		if err != nil {
			t.Errorf("%s: %v", src, err)
		}
		t.Logf("%8.1f ms  %s", float64(elapsed.Microseconds())/1000, src)
		slowest = max(slowest, elapsed)
	}
	if slowest > envelopeBound {
		t.Errorf("slowest admitted expression took %v, the deadline is %v", slowest, timeout)
	}
}
