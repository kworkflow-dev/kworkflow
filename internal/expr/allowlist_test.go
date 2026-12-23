package expr

import (
	"bufio"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestEveryOverloadIsAllowedOrExcluded(t *testing.T) {
	for id := range overloadSignatures {
		_, isAllowed := allowed[id]
		_, isExcluded := excluded[id]
		switch {
		case isAllowed && isExcluded:
			t.Errorf("%s is both allowed and excluded", id)
		case !isAllowed && !isExcluded:
			t.Errorf("%s (%s) is neither allowed nor excluded: a cel-go upgrade added it, or an entry is missing", id, overloadSignatures[id])
		}
	}
	for _, table := range []map[string]string{excluded, linearIn, preChargedBy} {
		for id := range table {
			if _, ok := overloadSignatures[id]; !ok {
				t.Errorf("%s names no overload the environment declares", id)
			}
		}
	}
	for _, id := range constantTime {
		if _, ok := overloadSignatures[id]; !ok {
			t.Errorf("%s names no overload the environment declares", id)
		}
	}
}

func TestChargeClassesNameRealCharges(t *testing.T) {
	for id, name := range preChargedBy {
		g, ok := guards[name]
		if !ok {
			if _, ok := unmodeled[name]; !ok {
				t.Errorf("%s is pre-charged by %q, which is neither a guard nor a charged function", id, name)
			}
			continue
		}
		if !slices.Contains(g.ids, id) {
			t.Errorf("guard %q does not replace cel-go's charge for %s", name, id)
		}
	}
	inTable := map[string]int{}
	for _, id := range constantTime {
		inTable[id]++
	}
	for id := range linearIn {
		inTable[id]++
	}
	for id := range preChargedBy {
		inTable[id]++
	}
	for id, n := range inTable {
		if n > 1 {
			t.Errorf("%s is in more than one of constantTime, linearIn and preChargedBy, so a guard may replace the charge of a function it doesn't wrap", id)
		}
	}
}

func TestDisallowedFunctionsFailAtCheck(t *testing.T) {
	for _, tt := range []struct{ src, want string }{
		{"timestamp(event.data.t).getHours('America/New_York') > 0", "getHours(string) is not an allowed function, it loads the time zone database"},
		{"event.data.t.getHours(event.data.tz) > 0", "getHours(string) is not an allowed function"},
		{"timestamp(event.data.t).getSeconds('UTC') > 0", "getSeconds(string) is not an allowed function"},
		{"optional.unwrap(event.data.xs).size() > 0", "optional.unwrap(list(optional_type(<V>))) is not an allowed function, it copies the list"},
		{"event.data.xs.unwrapOpt().size() > 0", "unwrapOpt() is not an allowed function"},
		{"base64.encodeUrl(b'x') == 'eA'", "base64.encodeUrl(bytes) is not an allowed function, it is not measured"},
		{"json.parse(event.data.s, map).hasValue()", "json.parse(string, type(<T>)) is not an allowed function"},
		{"yaml.parse(event.data.s, list).hasValue()", "yaml.parse(string, type(<T>)) is not an allowed function"},
	} {
		err := Check(tt.src, TriggerScope)
		if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "docs/cel-functions.md") {
			t.Errorf("Check(%s) = %v, want an error containing %q and the doc path", tt.src, err, tt.want)
		}
	}
	for _, src := range []string{
		"timestamp(event.data.t).getHours() > 0",
		"duration('3h').getHours() == 3",
		"timestamp(event.data.t).getDayOfWeek() >= 0",
		"math.greatest(1, 2, 3, 4) == 4",
		"base64.encode(b'x') == 'eA=='",
		"json.parse(event.data.s).hasValue()",
		"yaml.parse(event.data.s).hasValue()",
	} {
		if err := Check(src, TriggerScope); err != nil {
			t.Errorf("Check(%s) = %v, want it allowed", src, err)
		}
	}
}

var (
	holeRE  = regexp.MustCompile(`\$\{\{\s*(.*?)\s*\}\}`)
	fieldRE = regexp.MustCompile(`^\s*-?\s*(?:if|filter):\s*(.+?)\s*$`)
)

func TestRepositoryExpressionsAreAllowed(t *testing.T) {
	var files []string
	for _, dir := range []string{"../../examples", "../../docs", "../../skills", "../../internal", "../../README.md", "../../charts"} {
		_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			switch filepath.Ext(path) {
			case ".yaml", ".yml", ".md", ".go":
				files = append(files, path)
			}
			return nil
		})
	}
	if len(files) < 20 {
		t.Fatalf("found only %d files", len(files))
	}
	seen := map[string]bool{}
	for _, path := range files {
		for _, src := range expressionsIn(t, path) {
			if seen[src] {
				continue
			}
			seen[src] = true
			if _, err := compile(src); err != nil && strings.Contains(err.Error(), "allowed function") {
				t.Errorf("%s: %s: %v", path, src, err)
			}
		}
	}
	t.Logf("%d distinct expressions", len(seen))
}

func expressionsIn(t *testing.T, path string) []string {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		for _, m := range holeRE.FindAllStringSubmatch(line, -1) {
			out = append(out, m[1])
		}
		if strings.HasSuffix(path, ".go") {
			continue
		}
		if m := fieldRE.FindStringSubmatch(line); m != nil {
			if v := unquoteYAML(m[1]); v != "" && !strings.Contains(v, "${{") {
				out = append(out, v)
			}
		}
	}
	return out
}

func unquoteYAML(v string) string {
	v = strings.TrimSpace(v)
	if v == "|" || v == ">" || strings.HasPrefix(v, "#") || strings.HasPrefix(v, "<") {
		return ""
	}
	if len(v) >= 2 && (v[0] == '"' || v[0] == '\'') && v[len(v)-1] == v[0] {
		inner := v[1 : len(v)-1]
		if v[0] == '"' {
			inner = strings.ReplaceAll(inner, `\"`, `"`)
		} else {
			inner = strings.ReplaceAll(inner, `''`, `'`)
		}
		return inner
	}
	return v
}
