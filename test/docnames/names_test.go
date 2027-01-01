// Package docnames checks that the names the docs give for metrics, alerts, error types,
// condition types and reasons, tests, flags and environment variables exist in the code or
// the chart, so a rename that leaves a doc behind fails.
package docnames

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

var repo = os.DirFS("../..")

var alertsFiles = []string{"charts/kworkflow/files/alerts.yaml", "charts/kworkflow/files/alerts-scim.yaml"}

// external lists, by owner, the names the docs give that neither the Go code nor the alert
// rules define.
var external = map[string][]string{
	"Home Assistant secret in examples/home-assistant-approvals": {"kw_notify_webhook_id"},
	"a CRD docs/other-engines.md proposes":                       {"WorkflowEngine"},
	"an interface docs/identity-and-auth.md proposes":            {"TokenStore"},

	"AWS SDK":                    {"AWS_", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "AWS_ENDPOINT_URL_S3"},
	"OpenTelemetry SDK":          {"OTEL_SERVICE_NAME", "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"},
	"Docker CLI":                 {"DOCKER_CONTEXT"},
	"Go crypto/x509":             {"SSL_CERT_FILE"},
	"Go MCP SDK":                 {"EnterpriseHandler", "AuthorizationCodeFetcher", "InputRequests"},
	"envtest":                    {"KUBEBUILDER_ASSETS", "UseExistingCluster", "USE_EXISTING_CLUSTER"},
	"Pocket ID":                  {"ALLOW_OWN_ACCOUNT_EDIT", "EMAIL_VERIFICATION"},
	"Temporal CLI":               {"--address", "--tls-", "MissedCatchupWindow"},
	"Temporal UI":                {"TEMPORAL_DISABLE_WRITE_ACTIONS"},
	"Temporal Go SDK":            {"NewWaitGroup", "SpanID", "NonDeterminismError", "ExternalStorageError"},
	"Temporal Worker Controller": {"AllAtOnce", "ManagerIdentity", "WorkerDeployment"},
	"Temporal API": {
		"WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE", "CreateWorkflowExecution", "GetWorkflowExecution",
		"UpdateWorkflowExecution", "PollActivityTaskQueue", "PollWorkflowTaskQueue",
		"RespondWorkflowTaskCompleted", "StartWorkflow", "PayloadsTooLarge", "ActivityType",
		"ScheduleToClose", "StartToClose", "RespondActivityTaskCompletedById", "WorkflowService", "AdminService",
	},
	"hack/coverage.sh and the CI workflow": {"COVERAGE_FLOOR"},
	"hack/check.sh":                        {"--allow-missing"},
	"test/e2e/send-github-*.sh":            {"GITHUB_WEBHOOK_SECRET"},
	"GitHub Actions and release.yaml":      {"GITHUB_TOKEN", "RELEASE_APP_CLIENT_ID"},
	"Helm":                                 {"--set-file", "--devel", "--reset-then-reuse-values"},
	"gRPC status codes":                    {"ResourceExhausted", "PermissionDenied"},
	"NATS JetStream stream config":         {"MaxMsgs", "MaxBytes", "MaxMsgsPerSubject"},
	"kubectl":                              {"--force-conflicts"},
	"Kubernetes":                           {"ConfigMap", "PodLifecycleSleepAction", "RoleBinding", "ValidatingAdmissionPolicy", "KUBERNETES_SERVICE_HOST", "KUBERNETES_SERVICE_PORT"},
	"k3s":                                  {"--disable-network-policy"},
	"kagent":                               {"AgentIdentityService", "RevertSession", "EgressPolicy", "ParseOrigin", "Accepted", "DiscoveryFailed", "DiscoveryDisabled"},
	"Playwright MCP":                       {"--blocked-origins", "--idle-timeout"},
	"Chrome":                               {"ERR_BLOCKED_BY_ADMINISTRATOR"},
	"Substrate":                            {"HttpsRule", "ReplaceHeaders", "GoldenActorCrashed"},
	"git":                                  {"GIT_CONFIG_", "GIT_SSL_CAINFO"},
	"curl":                                 {"CURL_CA_BUNDLE"},
	"cert-manager":                         {"ClusterIssuer", "CertificateRequest"},
	"oauth2-proxy":                         {"--extra-jwt-issuers", "--set-authorization-header", "--cookie-refresh", "--cookie-samesite", "--oidc-email-claim", "--cookie-name", "--cookie-domain", "--http-address", "--code-challenge-method", "--redirect-url", "--whitelist-domain", "--skip-auth-route", "--skip-auth-strip-headers", "--skip-provider-button", "--cookie-csrf-per-request", "--cookie-csrf-per-request-limit", "--upstream", "--pass-authorization-header", "--trusted-proxy-ip", "--reverse-proxy", "OAUTH2_PROXY_CLIENT_SECRET", "OAUTH2_PROXY_COOKIE_SECRET"},
	"External Secrets Operator":            {"GithubAccessToken"},
	"River":                                {"JobSnooze"},
}

// kind is one sort of name. find returns the submatch indexes of each name in a doc, with
// the name in the first group, and defined reports whether the code or the chart defines it.
type kind struct {
	name    string
	find    func(src []byte) [][]int
	defined func(file, name string) bool
}

func TestDocNamesExistInCode(t *testing.T) {
	code, tests, conditions := goNames(t)
	alerts := alertNames(t)
	owner := map[string]string{}
	for o, names := range external {
		for _, n := range names {
			owner[n] = o
		}
	}
	isFlag := func(_, n string) bool { return has(code, strings.TrimPrefix(n, "--")) }
	kinds := []kind{
		{"metric", all(`\b(kw_[a-z0-9_]*[a-z0-9])`), func(_, n string) bool {
			for _, s := range []string{"_bucket", "_sum", "_count"} {
				n = strings.TrimSuffix(n, s)
			}
			return code[n]
		}},
		{"alert", all(`\b(Kworkflow[A-Z][A-Za-z]*)`), func(_, n string) bool { return alerts[n] }},
		// Such as `Fired=False` and the `Ready` condition.
		{"condition type", all("`([A-Z][A-Za-z]+)(?:=(?:True|False|Unknown)`|`\\s+conditions?\\b)"), func(_, n string) bool { return conditions[n] }},
		// Error types, condition reasons, workflow types such as `HumanTask_v1`, tests, and
		// other Go names.
		{"name", all("`([A-Z][a-z0-9]+(?:[A-Z][a-z0-9]*)+(?:_v[0-9]+)?)`"), func(_, n string) bool {
			return code[n] || alerts[n] || (strings.HasPrefix(n, "Test") || strings.HasPrefix(n, "Fuzz")) && tests[n]
		}},
		// One-word condition reasons, such as reason `Missed`.
		{"reason", all("reason\\s+`([A-Z][A-Za-z]+)`"), func(_, n string) bool { return code[n] }},
		{"flag", all("`(--[a-z][a-z0-9-]*)"), isFlag},
		{"flag", fencedFlags, isFlag},
		{"environment variable", all("`([A-Z][A-Z0-9]*_[A-Z0-9_]*)"), func(file, n string) bool {
			return has(code, n) || describesTests(file) && has(tests, n)
		}},
	}

	unused := maps.Clone(owner)
	for _, file := range docFiles(t) {
		src, err := fs.ReadFile(repo, file)
		if err != nil {
			t.Fatal(err)
		}
		reported := map[int]bool{}
		for _, k := range kinds {
			for _, m := range k.find(src) {
				n := string(src[m[2]:m[3]])
				if _, ok := owner[n]; ok || k.defined(file, n) || reported[m[2]] {
					delete(unused, n)
					continue
				}
				reported[m[2]] = true
				line := strings.Count(string(src[:m[2]]), "\n") + 1
				t.Errorf("%s:%d: %s %q is not defined in the code. Fix the doc. If another project defines it, add it to external in test/docnames/names_test.go under that project's name", file, line, k.name, n)
			}
		}
	}
	for n := range unused {
		t.Errorf("external lists %q under %s, but no doc names it. Remove it", n, owner[n])
	}
}

func all(pattern string) func([]byte) [][]int {
	re := regexp.MustCompile(pattern)
	return func(src []byte) [][]int { return re.FindAllSubmatchIndex(src, -1) }
}

// describesTests reports whether a doc describes the settings of the load and e2e tests,
// which read environment variables the binary doesn't.
func describesTests(file string) bool {
	return file == "docs/load.md" || strings.HasPrefix(file, "test/")
}

var (
	fence = regexp.MustCompile("(?m)^[ \t]*```.*\n((?s:.*?))^[ \t]*```")
	// command is one shell command, with the lines a trailing backslash continues.
	command   = regexp.MustCompile(`(?m)^(?:.*\\\n)*.*`)
	ourBinary = regexp.MustCompile(`^[ \t]*(?:\$[ \t]+)?(?:go run )?(?:\S*/)?kworkflow(?:\s|$)`)
	flagToken = regexp.MustCompile(`(?:^|\s)(--[a-z][a-z0-9-]*)`)
)

// fencedFlags finds the flags of each command in a fenced code block that runs the
// kworkflow binary. Other commands' flags belong to other tools.
func fencedFlags(src []byte) [][]int {
	var flags [][]int
	for _, f := range fence.FindAllSubmatchIndex(src, -1) {
		for _, c := range command.FindAllIndex(src[f[2]:f[3]], -1) {
			start, end := f[2]+c[0], f[2]+c[1]
			if !ourBinary.Match(src[start:end]) {
				continue
			}
			for _, m := range flagToken.FindAllSubmatchIndex(src[start:end], -1) {
				flags = append(flags, []int{start + m[0], start + m[1], start + m[2], start + m[3]})
			}
		}
	}
	return flags
}

// has reports whether names holds n. A name that ends in _ or -, as in `TEMPORAL_TLS_*`,
// is a prefix.
func has(names map[string]bool, n string) bool {
	if !strings.HasSuffix(n, "_") && !strings.HasSuffix(n, "-") {
		return names[n]
	}
	for name := range names {
		if strings.HasPrefix(name, n) {
			return true
		}
	}
	return false
}

// docFiles returns the files that count as docs: every top-level Markdown file but
// CHANGELOG.md, which keeps old names on purpose, the pull request template, every page
// under docs/ and skills/, every README under examples/, test/ and charts/, and the chart's
// alert rules, whose expressions name metrics.
func docFiles(t *testing.T) []string {
	t.Helper()
	files, err := fs.Glob(repo, "*.md")
	if err != nil {
		t.Fatal(err)
	}
	files = slices.DeleteFunc(files, func(f string) bool { return f == "CHANGELOG.md" })
	files = append(files, ".github/pull_request_template.md")
	files = append(files, alertsFiles...)
	for _, dir := range []string{"docs", "skills", "examples", "test", "charts"} {
		err := fs.WalkDir(repo, dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			if d.Name() == "README.md" || (dir == "docs" || dir == "skills") && path.Ext(p) == ".md" {
				files = append(files, p)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return files
}

// goNames returns every identifier and string literal in the module's Go code, the same for
// its tests, and the condition types the code sets or reads. A condition type is a string,
// literal or named, that the code passes to a function whose name contains "condition", such
// as meta.FindStatusCondition. Hidden directories, such as worktrees under .claude, are
// skipped.
func goNames(t *testing.T) (code, tests, conditions map[string]bool) {
	t.Helper()
	code, tests, conditions = map[string]bool{}, map[string]bool{}, map[string]bool{}
	consts := map[string]string{}
	var args []ast.Expr
	fset := token.NewFileSet()
	err := fs.WalkDir(repo, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != "." && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		if path.Ext(p) != ".go" {
			return nil
		}
		src, err := fs.ReadFile(repo, p)
		if err != nil {
			return err
		}
		f, err := parser.ParseFile(fset, p, src, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		test := strings.HasSuffix(p, "_test.go")
		names := code
		if test {
			names = tests
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.Ident:
				names[n.Name] = true
			case *ast.BasicLit:
				if n.Kind == token.STRING {
					names[unquote(n)] = true
				}
			case *ast.ValueSpec:
				for i, v := range n.Values {
					if lit, ok := v.(*ast.BasicLit); ok && lit.Kind == token.STRING && !test {
						consts[n.Names[i].Name] = unquote(lit)
					}
				}
			case *ast.CallExpr:
				if !test && strings.Contains(strings.ToLower(callee(n.Fun)), "condition") {
					args = append(args, n.Args...)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range args {
		switch a := a.(type) {
		case *ast.BasicLit:
			if a.Kind == token.STRING {
				conditions[unquote(a)] = true
			}
		case *ast.Ident, *ast.SelectorExpr:
			if v, ok := consts[callee(a)]; ok {
				conditions[v] = true
			}
		}
	}
	return code, tests, conditions
}

// callee returns the name an identifier or a selector such as meta.FindStatusCondition ends in.
func callee(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return e.Sel.Name
	}
	return ""
}

func unquote(lit *ast.BasicLit) string {
	s, err := strconv.Unquote(lit.Value)
	if err != nil {
		panic(err)
	}
	return s
}

// alertNames returns the alerts in the chart's PrometheusRule.
func alertNames(t *testing.T) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	for _, file := range alertsFiles {
		src, err := fs.ReadFile(repo, file)
		if err != nil {
			t.Fatal(err)
		}
		var rules struct {
			Groups []struct {
				Rules []struct {
					Alert string `json:"alert"`
				} `json:"rules"`
			} `json:"groups"`
		}
		if err := yaml.Unmarshal(src, &rules); err != nil {
			t.Fatal(err)
		}
		for _, g := range rules.Groups {
			for _, r := range g.Rules {
				names[r.Alert] = true
			}
		}
	}
	return names
}
