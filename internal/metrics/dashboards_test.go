package metrics

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// alertFiles are the chart's rule files. files/alerts-scim.yaml is in the PrometheusRule only with SCIM on.
var alertFiles = []string{"../../charts/kworkflow/files/alerts.yaml", "../../charts/kworkflow/files/alerts-scim.yaml"}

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

	files, err := filepath.Glob("../../charts/kworkflow/dashboards/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards found: %v", err)
	}
	files = append(files, alertFiles...)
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

// The promtool file tests the panel expressions for the counters the drop alerts watch, and
// the ones for failure types. They are the ones the dashboards query, with all Workflows for
// the $workflow variable.
func TestPanelsMatchTheirPromtoolCases(t *testing.T) {
	var promtool struct {
		Tests []struct {
			PromQLExprTest []struct {
				Expr string `json:"expr"`
			} `json:"promql_expr_test"`
		} `json:"tests"`
	}
	src, err := os.ReadFile("../../charts/kworkflow/tests/alerts.promtool.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(src, &promtool); err != nil {
		t.Fatal(err)
	}
	var tested []string
	for _, c := range promtool.Tests {
		for _, e := range c.PromQLExprTest {
			if !strings.Contains(e.Expr, "(ALERTS{") {
				tested = append(tested, e.Expr)
			}
		}
	}
	files, err := filepath.Glob("../../charts/kworkflow/dashboards/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards found: %v", err)
	}
	var panels []string
	for _, f := range files {
		var dashboard struct {
			Panels []struct {
				Targets []struct {
					Expr string `json:"expr"`
				} `json:"targets"`
			} `json:"panels"`
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(src, &dashboard); err != nil {
			t.Fatal(err)
		}
		for _, p := range dashboard.Panels {
			for _, target := range p.Targets {
				if strings.Contains(target.Expr, "kw_dispatch_dropped_total") || strings.Contains(target.Expr, "kw_lane_events_total") || strings.Contains(target.Expr, "failure_type") {
					panels = append(panels, strings.ReplaceAll(target.Expr, "$workflow", ".*"))
				}
			}
		}
	}
	for _, expr := range panels {
		if !slices.Contains(tested, expr) {
			t.Errorf("no promtool case tests the panel expression %s", expr)
		}
	}
	for _, expr := range tested {
		if !slices.Contains(panels, expr) {
			t.Errorf("the promtool case expression %s is no panel's", expr)
		}
	}
}

// Each alert says what to do, names a section of docs/operations.md, has its own row in a table there, and
// has a promtool case in which it fires and one in which it stays quiet.
func TestEveryAlertIsDocumentedAndTested(t *testing.T) {
	read := func(file string, into any) string {
		src, err := os.ReadFile(file)
		if err == nil && into != nil {
			err = yaml.Unmarshal(src, into)
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(src)
	}
	type ruleFile struct {
		Groups []struct {
			Rules []struct {
				Alert       string `json:"alert"`
				Annotations struct {
					Description string `json:"description"`
				} `json:"annotations"`
			} `json:"rules"`
		} `json:"groups"`
	}
	var rules ruleFile
	for _, file := range alertFiles {
		var one ruleFile
		read(file, &one)
		rules.Groups = append(rules.Groups, one.Groups...)
	}
	var promtool struct {
		Tests []struct {
			AlertRuleTest []struct {
				Alertname string `json:"alertname"`
				ExpAlerts []any  `json:"exp_alerts"`
			} `json:"alert_rule_test"`
		} `json:"tests"`
	}
	read("../../charts/kworkflow/tests/alerts.promtool.yaml", &promtool)
	fires, quiet := map[string]bool{}, map[string]bool{}
	for _, c := range promtool.Tests {
		for _, a := range c.AlertRuleTest {
			if len(a.ExpAlerts) > 0 {
				fires[a.Alertname] = true
			} else {
				quiet[a.Alertname] = true
			}
		}
	}
	docs := read("../../docs/operations.md", nil)
	section := regexp.MustCompile(`"([^"]+)" in docs/operations\.md`)
	for _, g := range rules.Groups {
		for _, r := range g.Rules {
			if r.Alert == "" { // a recording rule
				continue
			}
			if m := section.FindStringSubmatch(r.Annotations.Description); m == nil || !regexp.MustCompile(`(?m)^#+ `+regexp.QuoteMeta(m[1])+`$`).MatchString(docs) {
				t.Errorf("the description of %s names no section of docs/operations.md", r.Alert)
			}
			if !strings.Contains(docs, "\n| `"+r.Alert+"`") {
				t.Errorf("no table in docs/operations.md has a row for %s", r.Alert)
			}
			if !fires[r.Alert] || !quiet[r.Alert] {
				t.Errorf("%s fires in a promtool case: %v, stays quiet in one: %v", r.Alert, fires[r.Alert], quiet[r.Alert])
			}
		}
	}
}
