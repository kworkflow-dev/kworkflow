package metrics

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Every kw_ metric the chart's dashboards and alerts query is one the code names.
func TestChartQueriesOnlyMetricsTheCodeEmits(t *testing.T) {
	emitted := map[string]bool{}
	literal := regexp.MustCompile(`"(kw_[a-z_]+)"`)
	for _, dir := range []string{"../../internal", "../../cmd"} {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			src, err := os.ReadFile(path)
			for _, m := range literal.FindAllSubmatch(src, -1) {
				emitted[string(m[1])] = true
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	files, err := filepath.Glob("../../charts/kagent-workflows/dashboards/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards found: %v", err)
	}
	files = append(files, "../../charts/kagent-workflows/files/alerts.yaml")
	queried := regexp.MustCompile(`kw_[a-z_]+`)
	series := regexp.MustCompile(`_(bucket|count|sum)$`)
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range queried.FindAllString(string(src), -1) {
			if base := series.ReplaceAllString(name, ""); !emitted[base] {
				t.Errorf("%s queries %s, which no code emits", filepath.Base(f), name)
			}
		}
	}
}
