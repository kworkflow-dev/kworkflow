package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// With KW_TEST_MAIN_ARGS set, the test binary runs as kworkflow with those arguments.
func TestMain(m *testing.M) {
	if args, ok := os.LookupEnv("KW_TEST_MAIN_ARGS"); ok {
		os.Args = append([]string{"kworkflow"}, strings.Fields(args)...)
		main()
		return
	}
	// Set the logger before any test runs, as main does. See controller-runtime's eventuallyFulfillRoot.
	previous, writer, flags := slog.Default(), log.Writer(), log.Flags()
	newLogger(&testLog)
	slog.SetDefault(previous)
	log.SetOutput(writer)
	log.SetFlags(flags)
	os.Exit(m.Run())
}

// controller-runtime drops every line until it has a logger, which hid reconcile errors.
func TestReconcileErrorsReachTheLog(t *testing.T) {
	name := "failing-" + strconv.FormatInt(time.Now().UnixNano(), 36)

	// A manager gives its controllers ctrl.Log, which SetLogger fills.
	c, err := controller.NewTypedUnmanaged(name, controller.TypedOptions[reconcile.Request]{
		Logger:             ctrl.Log,
		SkipNameValidation: new(true),
		Reconciler: reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{}, errors.New("boom")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Watch(enqueueOnce{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go func() { _ = c.Start(ctx) }()

	var reconcileError, eventSource string
	waitFor := time.Now().Add(10 * time.Second)
	for reconcileError == "" && time.Now().Before(waitFor) {
		time.Sleep(50 * time.Millisecond)
		for line := range strings.Lines(testLog.String()) {
			var l struct{ Msg, Controller string }
			if json.Unmarshal([]byte(line), &l) != nil {
				t.Fatalf("not a JSON line: %s", line)
			}
			if l.Controller != name {
				continue
			}
			switch l.Msg {
			case "Reconciler error":
				reconcileError = line
			case "Starting EventSource":
				eventSource = line
			}
		}
	}
	// The error under our key, with the controller that failed.
	if !strings.Contains(reconcileError, `"error":"boom"`) {
		t.Fatalf("want a Reconciler error line with the error, got %q", reconcileError)
	}
	// controller-runtime's own source, beside slog's, would repeat a key.
	if strings.Count(eventSource, `"source":`) != 1 || !strings.Contains(eventSource, `"event_source":`) {
		t.Fatalf("want one source and an event_source on %q", eventSource)
	}
}

var testLog lockedBuffer

type enqueueOnce struct{}

func (enqueueOnce) Start(_ context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	q.Add(reconcile.Request{Namespace: "ns", Name: "x"})
	return nil
}

func (enqueueOnce) String() string { return "enqueue once" }

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Each refusal names what to set, and comes before the process connects to anything.
func TestStartupRefusesAnIncompleteConfiguration(t *testing.T) {
	for _, name := range []string{"INBOX_TOKENS_FILE", "OIDC_ISSUER", "AUTHORING_NAMESPACE", "APPROVERS", "AGENT_TOKENS_FILE",
		"ACTOR_JWT_ISSUER", "EVENT_NAMESPACES", "OIDC_ACCOUNT_CLAIMS", "TENANCY", "GITHUB_REPO", "GITHUB_TOKEN_FILE", "PAYLOAD_KEYS_DIR", "EXTERNAL_STORAGE_BUCKET",
		"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"} {
		t.Setenv(name, "")
	}
	// Nothing answers here, so a refusal that came too late fails to connect instead.
	t.Setenv("TEMPORAL_ADDRESS", "127.0.0.1:1")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "no-cluster"))
	dir := t.TempDir()
	agentTokens := filepath.Join(dir, "agent-tokens.json")
	githubToken := filepath.Join(dir, "github-token")
	for file, content := range map[string]string{agentTokens: `{"t": "assistant"}`, githubToken: "ghp"} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	noKeys := filepath.Join(dir, "no-keys")
	signingKey, publicKeys := inboxkey.Files(t)
	t.Setenv("RESPONSE_SIGNING_KEY_FILE", signingKey)
	t.Setenv("RESPONSE_KEYS_DIR", publicKeys)
	local := []string{"--listen", "127.0.0.1:0", "--metrics-addr", "127.0.0.1:0"}
	direct := append([]string{"--namespace", "ns", "--approvers", "users=alice", "--agent-tokens", agentTokens}, local...)
	gitops := append([]string{"--namespace", "ns", "--github-repo", "o/r", "--github-token-file", githubToken, "--agent-tokens", agentTokens}, local...)
	without := func(args []string, flag string) []string {
		i := slices.Index(args, flag)
		return slices.Delete(slices.Clone(args), i, i+2)
	}
	with := func(args []string, extra ...string) []string { return append(slices.Clone(args), extra...) }

	for _, tt := range []struct {
		name, component string
		args            []string
		want            string
	}{
		{"unknown component", "scheduler", nil, `"scheduler"`},
		{"server without a way to sign in", "server", nil, "--inbox-tokens or --oidc-issuer"},
		{"tenancy without namespaces", "server", []string{"--inbox-tokens", agentTokens, "--tenancy"}, "--tenancy needs --event-namespaces"},
		{"tenancy with blank namespaces", "server", []string{"--inbox-tokens", agentTokens, "--tenancy", "--event-namespaces", " , "}, "--tenancy needs --event-namespaces"},
		{"namespace that isn't a label", "server", []string{"--inbox-tokens", agentTokens, "--event-namespaces", "team-a,x' OR '1'='1"}, `--event-namespaces: "x' OR '1'='1"`},
		{"issuer with a fragment", "server", []string{"--oidc-issuer", "https://idp.example#a", "--oidc-client-id", "inbox"}, "--oidc-issuer can't contain # or ?"},
		{"issuer with a query", "server", []string{"--oidc-issuer", "https://idp.example?tenant=a", "--oidc-client-id", "inbox"}, "--oidc-issuer can't contain # or ?"},
		{"account claims without an issuer", "server", []string{"--inbox-tokens", agentTokens, "--oidc-account-claims", "github=login"}, "--oidc-account-claims needs --oidc-issuer"},
		{"account claim without a claim", "server", []string{"--inbox-tokens", agentTokens, "--oidc-account-claims", "github=login,gitlab"}, `--oidc-account-claims: "gitlab" is not key=value`},
		{"inbox tokens for the events audience", "server", []string{"--inbox-tokens", agentTokens, "--inbox-token-audience", "kworkflow"}, "--inbox-token-audience must differ"},
		{"scim without a username claim of sub", "server", []string{"--inbox-tokens", agentTokens, "--scim-tokens", agentTokens, "--oidc-issuer", "https://id.example.com"}, "--scim-tokens needs --oidc-issuer and --oidc-username-claim sub"},
		{"connect by email without scim", "server", []string{"--inbox-tokens", agentTokens, "--connect-by-email"}, "--connect-by-email needs --scim-tokens"},
		{"connect link without a sign-in", "server", []string{"--inbox-tokens", agentTokens, "--connect-link-url", "https://inbox.example.com"}, "--connect-link-url needs --oidc-issuer"},
		{"connect link without a host", "server", []string{"--inbox-tokens", agentTokens, "--oidc-issuer", "https://idp.example", "--oidc-client-id", "inbox", "--connect-link-url", "inbox.example.com"}, "--connect-link-url must be an http or https address with a host"},
		{"scim with a source the CRD refuses", "server", []string{"--inbox-tokens", agentTokens, "--scim-tokens", agentTokens, "--oidc-issuer", "https://id.example.com", "--oidc-username-claim", "sub", "--scim-source", "system"}, `--scim-source "system"`},
		{"server without a signing key", "server", []string{"--inbox-tokens", agentTokens, "--response-signing-key", ""}, "--response-signing-key is required"},
		{"server without a namespace for people", "server", []string{"--inbox-tokens", agentTokens}, "--people-namespace is required"},
		{"controller without a namespace for people", "controller", nil, "--people-namespace is required"},
		{"server with a public key to sign with", "server", []string{"--inbox-tokens", agentTokens, "--response-signing-key", filepath.Join(publicKeys, "inbox.pem")}, "no PEM PRIVATE KEY"},
		{"unreadable key ring", "worker", []string{"--payload-keys-dir", noKeys}, noKeys},
		{"worker without response keys", "worker", []string{"--response-keys-dir", ""}, "--response-keys-dir is required"},
		{"worker with no response key", "worker", []string{"--response-keys-dir", t.TempDir()}, "no PEM PUBLIC KEY"},
		{"worker with a file that isn't a key", "worker", []string{"--response-keys-dir", dir}, "agent-tokens.json: holds text that isn't a PEM block"},
		{"negative sticky cache", "worker", []string{"--sticky-cache-size", "-1"}, "--sticky-cache-size"},
		{"a bridge without a service", "worker", []string{"--chat-bridges", "http://kworkflow-slack:8080"}, "is not key=value"},
		{"bridges without a token", "worker", []string{"--chat-bridges", "slack=http://kworkflow-slack:8080"}, "--chat-bridges needs --chat-token-file"},
		{"authoring without a namespace", "authoring", without(direct, "--namespace"), "--namespace"},
		{"authoring without approvers", "authoring", without(direct, "--approvers"), "--approvers"},
		{"authoring without an identity", "authoring", without(direct, "--agent-tokens"), "exactly one of --agent-tokens and --actor-jwt-issuer"},
		{"authoring with two identities", "authoring", with(direct, "--actor-jwt-issuer", "https://idp.example"), "exactly one of --agent-tokens and --actor-jwt-issuer"},
		{"gitops without a namespace", "authoring-gitops", without(gitops, "--namespace"), "--namespace"},
		{"gitops repository without an owner", "authoring-gitops", with(gitops, "--github-repo", "gitops"), "--github-repo owner/name"},
		{"gitops without a token", "authoring-gitops", without(gitops, "--github-token-file"), "--github-token-file"},
		{"gitops without an identity", "authoring-gitops", without(gitops, "--agent-tokens"), "exactly one of --agent-tokens and --actor-jwt-issuer"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// A process that got past its checks serves until this ends.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := run(ctx, slog.New(slog.DiscardHandler), tt.component, tt.args)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want one naming %s", err, tt.want)
			}
		})
	}
}

// A typed setting from the environment is refused when it does not parse, as the same value
// given as a flag is, instead of falling back to the default.
func TestStartupRefusesAnEnvironmentValueThatDoesNotParse(t *testing.T) {
	t.Setenv("TEMPORAL_ADDRESS", "127.0.0.1:1")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "no-cluster"))
	for component, setting := range map[string]string{
		"authoring": "APPROVAL_DEADLINE=3d",
		"worker":    "MAX_CONCURRENT_ACTIVITIES=ten",
		"server":    "TENANCY=yes",
	} {
		t.Run(setting, func(t *testing.T) {
			name, value, _ := strings.Cut(setting, "=")
			t.Setenv(name, value)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := run(ctx, slog.New(slog.DiscardHandler), component, []string{"--metrics-addr", "127.0.0.1:0"})
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("err = %v, want one naming %s", err, name)
			}
		})
	}
}

// The chart configures each process by environment variables. Each one it sets, other than
// those the AWS SDK and OpenTelemetry read for themselves and the Temporal API key, must become the default of one of
// that process's flags; a name that drifts on either side would leave the setting ignored.
// The values differ from the flags' own defaults, so each one changes the usage.
func TestChartEnvironmentReachesTheFlags(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	const temporalValues = "temporal.namespace=kw-test,temporal.tls.enabled=true,temporal.tls.serverName=temporal.example,temporal.tls.caSecret=ca,temporal.tls.clientSecret=client,temporal.apiKey.secret=api-key"
	engineAndDirect := []string{
		"kagent.sessionIdleBudget=2h",
		"kagent.url=http://kagent.example:8083,kagent.tokenAudience=kagent-test,kagent.grpcAddress=kagent.example:9000",
		"externalStorage.bucket=payloads,externalStorage.threshold=1000,externalStorage.pathStyle=true,externalStorage.credentials.secret=s3",
		"payloadEncryption.keysSecret=keys,otlpEndpoint=http://tempo:4317",
		"responseSigning.secret=inbox-key,responseSigning.publicKeys={k}",
		"tenancy.invokerServiceAccount=invoker,server.namespaces={team-a,team-b}",
		"worker.notifySecret=notify,worker.inboxURL=https://inbox.example",
		"server.oidc.issuer=https://idp.example,server.oidc.clientID=inbox,server.oidc.usernameClaim=sub,server.oidc.usernamePrefix=-,server.oidc.groupsClaim=roles,server.oidc.groupsPrefix=oidc:,server.oidc.accountClaims.github=github_login",
		"server.codecCORSOrigin=https://temporal.example,server.codecAccess.users={alice},server.eventTokenAudience=senders",
		"authoring.enabled=true,authoring.approvers.groups={sre},authoring.approvalDeadline=24h,authoring.policy.toolHosts={mcp.example.com}",
		"authoring.autoApprove=true,authoring.policy.enabled=true,authoring.maxTriggersPerAgent=7,authoring.minScheduleInterval=10m",
		"authoring.identity.actorJwt.issuer=https://idp.example",
		temporalValues,
	}
	gitopsAlone := []string{
		temporalValues,
		"controller.enabled=false,worker.enabled=false,server.enabled=false",
		"kagent.sessionIdleBudget=2h,authoring.policy.toolHosts={mcp.example.com},authoring.identity.agentTokensSecret=agent-tokens",
		"authoring.gitops.enabled=true,authoring.gitops.repository=o/r,authoring.gitops.tokenSecret=gh",
		"authoring.gitops.branch=release,authoring.gitops.directory=watches,authoring.gitops.apiURL=https://ghe.example/api/v3/",
	}
	// Helm decodes the numbers in a values file as floats, which print as 1e+06 unless the
	// chart converts them; --set keeps them integers.
	numbers := filepath.Join(t.TempDir(), "numbers.yaml")
	if err := os.WriteFile(numbers, []byte("worker: {maxConcurrentActivities: 2000000, stickyCacheSize: 1000000}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	containers := chartContainers(t, numbers, engineAndDirect)
	containers = append(containers, chartContainers(t, "", gitopsAlone)...)
	for _, component := range []string{"controller", "worker", "server", "authoring", "authoring-gitops"} {
		if !slices.ContainsFunc(containers, func(c corev1.Container) bool { return c.Args[0] == component }) {
			t.Errorf("the chart rendered no %s", component)
		}
	}
	for _, c := range containers {
		component := c.Args[0]
		t.Run(component, func(t *testing.T) {
			t.Parallel()
			var env []string
			for _, e := range c.Env {
				if strings.HasPrefix(e.Name, "AWS_") || strings.HasPrefix(e.Name, "OTEL_") || e.Name == "TEMPORAL_API_KEY" {
					continue
				}
				if e.ValueFrom != nil {
					e.Value = "from-secret"
				}
				env = append(env, e.Name+"="+e.Value)
			}
			bare, configured := defaults(t, component, nil), defaults(t, component, env)
			changed := map[string]string{}
			for flag, value := range configured {
				if bare[flag] != value {
					changed[flag] = value
				}
			}
			// Each variable accounts for a flag of its own, so two with one value can't share it.
			for _, e := range env {
				name, value, _ := strings.Cut(e, "=")
				flags := slices.Sorted(maps.Keys(changed))
				i := slices.IndexFunc(flags, func(flag string) bool { return isDefault(changed[flag], value) })
				if i < 0 {
					t.Errorf("%s=%s sets no flag", name, value)
					continue
				}
				delete(changed, flags[i])
			}
		})
	}
}

// The admission policy limits the authoring server and the worker to agent-authored objects,
// so the chart refuses direct mode without it.
func TestChartRefusesDirectModeWithoutThePolicy(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	out, err := exec.Command("helm", "template", "kw", filepath.Join("..", "..", "charts", "kworkflow"),
		"--set", "authoring.enabled=true,authoring.approvers.users={alice},authoring.identity.agentTokensSecret=agent-tokens", "--set", "responseSigning.publicKeys={k}").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "authoring.enabled needs authoring.policy.enabled") {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
}

// chartContainers renders the chart with valuesFile, if any, and values, and returns each
// Deployment's container.
func chartContainers(t *testing.T, valuesFile string, values []string) []corev1.Container {
	t.Helper()
	var containers []corev1.Container
	for _, d := range chartObjects[appsv1.Deployment](t, "Deployment", valuesFile, values) {
		containers = append(containers, d.Spec.Template.Spec.Containers...)
	}
	return containers
}

// chartObjects renders the chart with valuesFile, if any, and values, and returns each object
// of the kind.
func chartObjects[T any](t *testing.T, kind, valuesFile string, values []string) []T {
	t.Helper()
	args := []string{"template", "kw", filepath.Join("..", "..", "charts", "kworkflow")}
	if valuesFile != "" {
		args = append(args, "-f", valuesFile)
	}
	for _, v := range values {
		args = append(args, "--set", v)
	}
	out, err := exec.Command("helm", args...).Output()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		t.Fatal(string(exit.Stderr))
	}
	if err != nil {
		t.Fatal(err)
	}
	var objects []T
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var meta metav1.TypeMeta
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			t.Fatal(err)
		}
		if meta.Kind != kind {
			continue
		}
		var object T
		if err := yaml.Unmarshal([]byte(doc), &object); err != nil {
			t.Fatal(err)
		}
		objects = append(objects, object)
	}
	return objects
}

// defaults runs the process with -h and only env in its environment, and returns each
// flag's default as the usage prints it.
func defaults(t *testing.T, component string, env []string) map[string]string {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append([]string{"KW_TEST_MAIN_ARGS=" + component + " -h"}, env...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s -h: %v\n%s", component, err, out)
	}
	flags := map[string]string{}
	var flag string
	for line := range strings.Lines(string(out)) {
		if name, ok := strings.CutPrefix(line, "  -"); ok {
			flag = strings.Fields(name)[0]
		}
		if _, value, ok := strings.Cut(line, "(default "); ok {
			flags[flag] = strings.TrimSuffix(strings.TrimSpace(value), ")")
		}
	}
	return flags
}

// isDefault reports whether usage prints value, as an environment variable holds it, as shown.
func isDefault(shown, value string) bool {
	if d, err := time.ParseDuration(value); err == nil && shown == d.String() {
		return true
	}
	return shown == strconv.Quote(value) || shown == value
}
