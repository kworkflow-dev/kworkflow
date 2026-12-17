package docnames

import (
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// notInCI lists, with the reason, the end-to-end tests that CI doesn't run.
var notInCI = map[string]string{
	"TestEventToAgentToHuman": "needs a real kagent",
}

var (
	e2eRun  = regexp.MustCompile(`(?s)-tags e2e \./test/e2e\b[^']*?-run '?(Test[\w|]+)`)
	e2eFunc = regexp.MustCompile(`(?m)^func (Test\w+)\(`)
	comment = regexp.MustCompile(`(?m)^\s*#.*$`)
)

// TestCIRunsEveryE2ETest fails when a -run list in the CI workflow names a test that
// doesn't exist, or when a test is in no list. go test passes when -run matches nothing.
func TestCIRunsEveryE2ETest(t *testing.T) {
	ci, err := fs.ReadFile(repo, ".github/workflows/ci.yaml")
	if err != nil {
		t.Fatal(err)
	}
	files, err := fs.Glob(repo, "test/e2e/*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var tests []string
	for _, f := range files {
		src, err := fs.ReadFile(repo, f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(src), "//go:build e2e\n") {
			t.Errorf("%s doesn't start with //go:build e2e, so CI may not compile its tests", f)
		}
		for _, m := range e2eFunc.FindAllSubmatch(src, -1) {
			tests = append(tests, string(m[1]))
		}
	}
	for _, e := range e2eRunGaps(ci, tests) {
		t.Error(e)
	}
}

func e2eRunGaps(ci []byte, tests []string) []string {
	var listed, gaps []string
	ci = comment.ReplaceAll(ci, nil)
	if strings.Contains(string(ci), "-skip") {
		gaps = append(gaps, "ci.yaml uses -skip, which can drop an e2e test. Narrow the -run list instead")
	}
	for _, m := range e2eRun.FindAllSubmatch(ci, -1) {
		listed = append(listed, strings.Split(string(m[1]), "|")...)
	}
	for _, n := range listed {
		if !slices.Contains(tests, n) {
			gaps = append(gaps, "ci.yaml runs "+n+", which isn't a test in test/e2e")
		}
	}
	for _, n := range tests {
		if _, skip := notInCI[n]; !skip && !slices.Contains(listed, n) {
			gaps = append(gaps, n+" is in no -run list in ci.yaml. Add it to the step whose setup it needs, or to notInCI with the reason")
		}
	}
	return gaps
}

func TestE2ERunGapsCatchesARename(t *testing.T) {
	ci := []byte("go test -tags e2e ./test/e2e -race \\\n  -run 'TestA|TestOld' -skip TestA\n  # go test -tags e2e ./test/e2e -run 'TestNew'\n")
	got := e2eRunGaps(ci, []string{"TestA", "TestNew"})
	want := []string{
		"ci.yaml uses -skip, which can drop an e2e test. Narrow the -run list instead",
		"ci.yaml runs TestOld, which isn't a test in test/e2e",
		"TestNew is in no -run list in ci.yaml. Add it to the step whose setup it needs, or to notInCI with the reason",
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}
