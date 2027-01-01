// Command kworkflow runs one component of the workflow platform. They are separate
// processes as a security boundary: only worker holds the kagent credential, only
// tools holds those of the MCP servers that steps call, and only server is reachable from outside the cluster.
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-logr/logr" //nolint:depguard // controller-runtime takes a logr.Logger; this is its one adapter to slog
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/aws/s3driver"
	"go.temporal.io/sdk/contrib/aws/s3driver/awssdkv2"
	"go.temporal.io/sdk/contrib/envconfig"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/thread"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/controller"
	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/scim"
	"github.com/kworkflow-dev/kworkflow/internal/slackbridge"
	"github.com/kworkflow-dev/kworkflow/internal/tools"
	"github.com/kworkflow-dev/kworkflow/internal/tracing"
	"github.com/kworkflow-dev/kworkflow/internal/wiring"
)

func main() {
	if len(os.Args) < 2 {
		names := make([]string, len(components))
		for i, c := range components {
			names[i] = c.name
		}
		fmt.Fprintf(os.Stderr, "usage: kworkflow %s [flags]\n", strings.Join(names, "|"))
		os.Exit(2)
	}
	logs := os.Stdout
	if os.Args[1] == "compile" {
		logs = os.Stderr
	}
	logger := newLogger(logs)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // a second signal ends the process at once

	// GOMEMLIMIT becomes 90% of the container's memory limit, so the GC works harder as the
	// process nears the limit instead of the kernel killing it there. A GOMEMLIMIT already
	// set, or AUTOMEMLIMIT=off, takes precedence.
	limit, err := memlimit.Set()
	switch {
	case errors.Is(err, memlimit.ErrCgroupsNotSupported): // not Linux, so no container limit
	case err != nil:
		logger.WarnContext(ctx, "GOMEMLIMIT not set", "error", err)
	case limit < math.MaxInt64:
		logger.InfoContext(ctx, "GOMEMLIMIT set", "bytes", limit)
	}

	if err := run(ctx, logger, os.Args[1], os.Args[2:]); err != nil {
		logger.Error("exiting", "error", err)
		os.Exit(1)
	}
	logger.Info("stopped", "cause", context.Cause(ctx))
}

// newLogger writes JSON lines to w and makes them the default for slog and controller-runtime,
// which logs through logr and drops every line until it has a logger.
func newLogger(w io.Writer) *slog.Logger {
	logger := slog.New(tracing.LogHandler(slog.NewJSONHandler(w, &slog.HandlerOptions{AddSource: true, ReplaceAttr: logrAttrs})))
	slog.SetDefault(logger)
	ctrl.SetLogger(logr.FromSlogHandler(logger.Handler()))
	return logger
}

// logrAttrs names logr's attributes as ours: logr puts the error under "err", and
// controller-runtime logs its own "source" next to slog's.
func logrAttrs(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case "err":
		a.Key = "error"
	case slog.SourceKey:
		if _, ok := a.Value.Any().(*slog.Source); !ok {
			a.Key = "event_source"
		}
	}
	return a
}

func run(ctx context.Context, logger *slog.Logger, name string, args []string) error {
	i := slices.IndexFunc(components, func(c componentEntry) bool { return c.name == name })
	if i < 0 {
		return fmt.Errorf("unknown component %q", name)
	}
	c, _, err := components[i].parse(args)
	if err != nil {
		return err
	}
	if name == "compile" {
		return c.run(ctx, logger)
	}
	shutdown, err := tracing.Start(ctx, "kworkflow-"+name)
	if err != nil {
		return fmt.Errorf("start tracing: %w", err)
	}
	defer func() {
		// ctx is already done by now, and the last spans still need sending.
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdown(flush); err != nil {
			logger.WarnContext(flush, "flush traces", "error", err)
		}
	}()
	return c.run(ctx, logger)
}

// component is one process of the platform. It registers its flags, then runs with them.
type component interface {
	register(*flag.FlagSet)
	run(context.Context, *slog.Logger) error
}

type componentEntry struct {
	name string
	new  func() component
}

// parse returns a new component with its flags set from the environment and args, and the
// FlagSet they are on. TestFlagTable documents the flags it returns, and
// TestFlagsOnlyFromComponents fails when code makes another FlagSet.
func (e componentEntry) parse(args []string) (component, *flag.FlagSet, error) {
	c, fs := e.new(), flag.NewFlagSet(e.name, flag.ExitOnError)
	c.register(fs)
	return c, fs, parse(fs, args)
}

var components = []componentEntry{
	{"controller", func() component { return &controllerFlags{} }},
	{"worker", func() component { return &workerFlags{} }},
	{"server", func() component { return &serverFlags{} }},
	{"authoring", func() component { return &authoringFlags{} }},
	{"authoring-gitops", func() component { return &gitOpsFlags{} }},
	{"compile", func() component { return &compileFlags{in: os.Stdin, out: os.Stdout} }},
	{"slack", func() component { return &slackFlags{} }},
	{"tools", func() component { return &toolsFlags{} }},
}

// flagEnv names the environment variable of every flag. parse reads each the way the flag
// itself would, so a value that does not parse is refused.
var flagEnv = map[string]string{
	"actor-jwt-ca":                "ACTOR_JWT_CA_FILE",
	"actor-jwt-issuer":            "ACTOR_JWT_ISSUER",
	"agent-tokens":                "AGENT_TOKENS_FILE",
	"approval-deadline":           "APPROVAL_DEADLINE",
	"approvers":                   "APPROVERS",
	"auto-approve":                "AUTO_APPROVE",
	"codec-access":                "CODEC_ACCESS",
	"codec-cors-origin":           "CODEC_CORS_ORIGIN",
	"event-namespaces":            "EVENT_NAMESPACES",
	"caller":                      "CALLER",
	"chat-bridges":                "CHAT_BRIDGES",
	"chat-caller":                 "CHAT_CALLER",
	"chat-token-file":             "CHAT_TOKEN_FILE",
	"event-token-audience":        "EVENT_TOKEN_AUDIENCE",
	"external-storage-bucket":     "EXTERNAL_STORAGE_BUCKET",
	"external-storage-path-style": "EXTERNAL_STORAGE_PATH_STYLE",
	"external-storage-threshold":  "EXTERNAL_STORAGE_THRESHOLD",
	"f":                           "COMPILE_FILE",
	"github-api":                  "GITHUB_API_URL",
	"github-branch":               "GITHUB_BRANCH",
	"github-dir":                  "GITHUB_DIR",
	"github-repo":                 "GITHUB_REPO",
	"github-token-file":           "GITHUB_TOKEN_FILE",
	"inbox-token":                 "INBOX_TOKEN_FILE",
	"inbox-token-audience":        "INBOX_TOKEN_AUDIENCE",
	"inbox-tokens":                "INBOX_TOKENS_FILE",
	"inbox-url":                   "INBOX_URL",
	"invoker-service-account":     "INVOKER_SERVICE_ACCOUNT",
	"kagent-grpc":                 "KAGENT_GRPC_ADDR",
	"kagent-token-audience":       "KAGENT_TOKEN_AUDIENCE",
	"kagent-token-file":           "KAGENT_TOKEN_FILE",
	"kagent-url":                  "KAGENT_URL",
	"kagent-user-id":              "KAGENT_USER_ID",
	"leader-election-id":          "LEADER_ELECTION_ID",
	"leader-election-namespace":   "LEADER_ELECTION_NAMESPACE",
	"listen":                      "LISTEN",
	"mapped-systems":              "MAPPED_SYSTEMS",
	"max-concurrent-activities":   "MAX_CONCURRENT_ACTIVITIES",
	"max-triggers-per-agent":      "MAX_TRIGGERS_PER_AGENT",
	"metrics-addr":                "METRICS_ADDR",
	"min-schedule-interval":       "MIN_SCHEDULE_INTERVAL",
	"n":                           "COMPILE_NAMESPACE",
	"namespace":                   "AUTHORING_NAMESPACE",
	"notify-webhook":              "NOTIFY_WEBHOOK_URL",
	"oidc-account-claims":         "OIDC_ACCOUNT_CLAIMS",
	"oidc-ca-file":                "OIDC_CA_FILE",
	"oidc-client-id":              "OIDC_CLIENT_ID",
	"oidc-groups-claim":           "OIDC_GROUPS_CLAIM",
	"oidc-groups-prefix":          "OIDC_GROUPS_PREFIX",
	"oidc-issuer":                 "OIDC_ISSUER",
	"oidc-username-claim":         "OIDC_USERNAME_CLAIM",
	"oidc-username-prefix":        "OIDC_USERNAME_PREFIX",
	"payload-keys-dir":            "PAYLOAD_KEYS_DIR",
	"people-namespace":            "PEOPLE_NAMESPACE",
	"response-keys-dir":           "RESPONSE_KEYS_DIR",
	"scim-source":                 "SCIM_SOURCE",
	"scim-tokens":                 "SCIM_TOKENS_FILE",
	"connect-by-email":            "CONNECT_BY_EMAIL",
	"connect-link-url":            "CONNECT_LINK_URL",
	"response-signing-key":        "RESPONSE_SIGNING_KEY_FILE",
	"session-idle-budget":         "SESSION_IDLE_BUDGET",
	"slack-app-token":             "SLACK_APP_TOKEN_FILE",
	"slack-bot-token":             "SLACK_BOT_TOKEN_FILE",
	"slack-config":                "SLACK_CONFIG_FILE",
	"slack-requests-listen":       "SLACK_REQUESTS_LISTEN",
	"slack-signing-secret":        "SLACK_SIGNING_SECRET_FILE",
	"sticky-cache-size":           "STICKY_CACHE_SIZE",
	"temporal-address":            "TEMPORAL_ADDRESS",
	"temporal-namespace":          "TEMPORAL_NAMESPACE",
	"temporal-tls":                "TEMPORAL_TLS",
	"temporal-tls-ca-path":        "TEMPORAL_TLS_SERVER_CA_CERT_PATH",
	"temporal-tls-cert-path":      "TEMPORAL_TLS_CLIENT_CERT_PATH",
	"temporal-tls-key-path":       "TEMPORAL_TLS_CLIENT_KEY_PATH",
	"temporal-tls-server-name":    "TEMPORAL_TLS_SERVER_NAME",
	"tenancy":                     "TENANCY",
	"tool-hosts":                  "TOOL_HOSTS",
	"tool-servers":                "TOOL_SERVERS_FILE",
}

// parse sets flags from their environment variables, then parses the command line, which
// takes precedence.
func parse(fs *flag.FlagSet, args []string) error {
	for name, variable := range flagEnv {
		f, value := fs.Lookup(name), os.Getenv(variable)
		if f == nil || value == "" {
			continue
		}
		if err := f.Value.Set(value); err != nil {
			return fmt.Errorf("invalid value %q for %s: %w", value, variable, err)
		}
		f.DefValue = f.Value.String()
	}
	return fs.Parse(args)
}

// commonFlags are the flags of every component that connects to Temporal. Each reads
// payloads, so each needs the same external storage and encryption settings.
type commonFlags struct {
	address, namespace, metricsAddr string
	tlsOn                           bool
	tls                             envconfig.ClientConfigTLS
	bucket                          string
	threshold                       int
	pathStyle                       bool
	payloadKeys                     string
	// codec is the key ring temporal loaded from payloadKeys, or nil without one.
	codec *encryption.Codec
}

func (c *commonFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&c.address, "temporal-address", "localhost:7233", "Temporal frontend address")
	fs.StringVar(&c.namespace, "temporal-namespace", "kworkflow", "Temporal namespace")
	fs.BoolVar(&c.tlsOn, "temporal-tls", false, "Connect to Temporal over TLS, trusting the system roots. Any other --temporal-tls-* flag, or TEMPORAL_API_KEY, turns TLS on as well")
	fs.StringVar(&c.tls.ServerCACertPath, "temporal-tls-ca-path", "", "PEM file of the CA that signed Temporal's certificate, trusted in place of the system roots")
	fs.StringVar(&c.tls.ClientCertPath, "temporal-tls-cert-path", "", "PEM client certificate for mutual TLS. It and the key are read again at each new connection, so a rotated pair takes effect without a restart")
	fs.StringVar(&c.tls.ClientKeyPath, "temporal-tls-key-path", "", "PEM private key of --temporal-tls-cert-path")
	fs.StringVar(&c.tls.ServerName, "temporal-tls-server-name", "", "Name to verify Temporal's certificate against. Empty means the host in --temporal-address")
	fs.StringVar(&c.metricsAddr, "metrics-addr", ":9090", "Address for /metrics, /healthz and /readyz")
	fs.StringVar(&c.bucket, "external-storage-bucket", "", "S3 bucket for payloads too large for workflow history. Unset keeps every payload in history. The AWS SDK reads the endpoint, region and credentials from AWS_* variables")
	fs.IntVar(&c.threshold, "external-storage-threshold", 256*1024, "Size in bytes from which a payload goes to the bucket. At most 262144")
	fs.BoolVar(&c.pathStyle, "external-storage-path-style", false, "Address the bucket by path, as self-hosted stores such as MinIO need")
	fs.StringVar(&c.payloadKeys, "payload-keys-dir", "", "Directory holding the payload encryption key ring, such as a mounted Secret. Empty leaves payloads unencrypted")
}

func (c *commonFlags) temporal(ctx context.Context, logger *slog.Logger) (client.Options, error) {
	// It fails only for options it can't apply, and it is given none.
	tracer, _ := engine.NewTracingInterceptor(nil)
	opts := client.Options{
		HostPort:  c.address,
		Namespace: c.namespace,
		Logger:    sdklog.NewStructuredLogger(logger),
		MetricsHandler: opentelemetry.NewMetricsHandler(opentelemetry.MetricsHandlerOptions{
			Meter:                metrics.Provider().Meter("go.temporal.io/sdk"),
			UseMonotonicCounters: true,
		}),
		Interceptors:  []interceptor.ClientInterceptor{tracer},
		DataConverter: engine.DataConverter(),
	}
	profile := envconfig.ClientConfigProfile{APIKey: os.Getenv("TEMPORAL_API_KEY")}
	if c.tlsOn || c.tls.ServerCACertPath != "" || c.tls.ClientCertPath != "" || c.tls.ClientKeyPath != "" || c.tls.ServerName != "" {
		profile.TLS = &c.tls
	}
	conn, err := profile.ToClientOptions(envconfig.ToClientOptionsRequest{})
	if err != nil {
		return opts, fmt.Errorf("temporal connection: %w", err)
	}
	opts.ConnectionOptions, opts.Credentials = conn.ConnectionOptions, conn.Credentials
	opts.ConnectionOptions.DialOptions = append(opts.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(metrics.HoldUntilAccepted))
	if cert, key := c.tls.ClientCertPath, c.tls.ClientKeyPath; cert != "" {
		opts.ConnectionOptions.TLS.Certificates = nil
		opts.ConnectionOptions.TLS.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			pair, err := tls.LoadX509KeyPair(cert, key)
			return &pair, err
		}
	}
	logger.InfoContext(ctx, "temporal connection", "address", c.address, "tls", opts.ConnectionOptions.TLS != nil,
		"client_certificate", c.tls.ClientCertPath != "", "api_key", profile.APIKey != "")
	if c.payloadKeys != "" {
		if c.codec, err = encryption.Load(c.payloadKeys, logger); err != nil {
			return opts, err
		}
		logger.InfoContext(ctx, "payload key ring loaded", "encrypting_with", cmp.Or(c.codec.Current(), "none, decrypt only"))
		opts.DataConverter = engine.DataConverter(c.codec)
	}
	if c.bucket == "" {
		return opts, nil
	}
	if c.threshold > engine.MaxReplyBytes {
		return opts, fmt.Errorf("--external-storage-threshold is %d, more than %d: a payload under it would stay in history, where the engine no longer checks its size", c.threshold, engine.MaxReplyBytes)
	}
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return opts, fmt.Errorf("load AWS config: %w", err)
	}
	s3c := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = c.pathStyle })
	// It fails only without a client or a bucket, and it is given both.
	driver, _ := s3driver.NewDriver(s3driver.Options{Client: awssdkv2.NewClient(s3c), Bucket: s3driver.StaticBucket(c.bucket)})
	opts.ExternalStorage = converter.ExternalStorage{Drivers: []converter.StorageDriver{driver}, PayloadSizeThreshold: c.threshold}
	return opts, nil
}

// dial connects to Temporal before the process serves /healthz. The SDK's limit of 5 seconds is too short for a busy
// Temporal (TestADialWaitsForASlowTemporal), and the chart's liveness probe can stop the process after 20 seconds.
func dial(opts client.Options) (client.Client, error) {
	opts.ConnectionOptions.GetSystemInfoTimeout = 15 * time.Second
	tc, err := client.Dial(opts)
	if err != nil {
		return nil, fmt.Errorf("dial temporal: %w", err)
	}
	return tc, nil
}

// idleBudgetFlag registers the engine's session idle budget, which every process that
// compiles a Workflow needs, so that each compiles it the same way.
func idleBudgetFlag(fs *flag.FlagSet, budget *time.Duration) {
	fs.DurationVar(budget, "session-idle-budget", 0, "Longest an agent step waits for a person. Keep it under kagent's sessions.idleTtl. 0 means 144h, under kagent's 7-day default")
}

// peopleNamespaceFlag is the namespace of the Person records, which the server and the controller read.
func peopleNamespaceFlag(fs *flag.FlagSet, namespace *string) {
	fs.StringVar(namespace, "people-namespace", "", "Namespace of the Person records. The chart sets the release namespace. The process stops when the API server doesn't serve the Person kind")
}

func checkPeopleNamespace(namespace string) error {
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return fmt.Errorf("--people-namespace is required, the namespace of the Person records: %q: %s", namespace, errs[0])
	}
	return nil
}

// runUntilDone runs a Temporal worker until ctx ends.
func runUntilDone(ctx context.Context, logger *slog.Logger, w worker.Worker) error {
	if err := w.Start(); err != nil {
		return err
	}
	<-ctx.Done()
	logger.InfoContext(ctx, "stopping: waiting for the calls that are out; a second signal ends the process at once", "at_most", engine.WorkerStopTimeout.String())
	w.Stop()
	return nil
}

// connected reports whether Temporal answers, for /readyz.
func connected(tc client.Client) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := tc.CheckHealth(ctx, nil)
		return err
	}
}

type controllerFlags struct {
	commonFlags
	idleBudget      time.Duration
	mappedSystems   string
	peopleNamespace string
	leaseID         string
	leaseNS         string
}

func (f *controllerFlags) register(fs *flag.FlagSet) {
	f.commonFlags.register(fs)
	idleBudgetFlag(fs, &f.idleBudget)
	fs.StringVar(&f.mappedSystems, "mapped-systems", "", "Comma-separated systems the inbox knows people's accounts in without a Person record, such as github. githubID counts as github. A trigger whose source names initiators in a system that neither this nor a Person record names reports SeparationOfDutiesUnenforced")
	peopleNamespaceFlag(fs, &f.peopleNamespace)
	fs.StringVar(&f.leaseID, "leader-election-id", "kworkflow-controller", "Name of the Lease that lets one controller reconcile at a time. Give each release in a namespace its own")
	fs.StringVar(&f.leaseNS, "leader-election-namespace", "", "Namespace of the Lease that lets one controller reconcile at a time. Empty uses the pod's namespace, so a controller outside a cluster must set it")
}

func (f *controllerFlags) run(ctx context.Context, logger *slog.Logger) error {
	if err := checkPeopleNamespace(f.peopleNamespace); err != nil {
		return err
	}
	// Connect on first use: only triggers with schedule sources need Temporal.
	opts, err := f.temporal(ctx, logger)
	if err != nil {
		return err
	}
	tc, err := client.NewLazyClient(opts)
	if err != nil {
		return fmt.Errorf("create temporal client: %w", err)
	}
	defer tc.Close()

	cfg := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(cfg, controllerOptions(f.leaseID, f.leaseNS))
	if err != nil {
		return err
	}
	if err := (&controller.WorkflowReconciler{Client: mgr.GetClient(), SessionIdleBudget: f.idleBudget}).SetupWithManager(mgr); err != nil {
		return err
	}
	g, ctx := errgroup.WithContext(ctx)
	// Not the manager's cache, which holds back every reconcile while it can't list a kind
	// (TestTheControllerCountsRecords).
	persons, err := people.Watch(ctx, g, cfg, f.peopleNamespace, logger, people.WithoutGroups())
	if err != nil {
		return err
	}
	if err := (&controller.WorkflowTriggerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Schedules: controller.TemporalSchedules{ScheduleClient: tc.ScheduleClient()}, SessionIdleBudget: f.idleBudget, MappedSystems: commaList(f.mappedSystems), People: persons}).SetupWithManager(mgr); err != nil {
		return err
	}
	g.Go(func() error { return metrics.Serve(ctx, logger, f.metricsAddr, persons.Listed) })
	g.Go(func() error { return mgr.Start(ctx) })
	return g.Wait()
}

// controllerOptions elects one controller to reconcile, so two never write a trigger's
// schedules at once. A stopping leader releases the Lease once its reconciles return, so
// the next one takes over in seconds, not after the 15-second lease runs out
// (TestOneControllerReconcilesAtATime). The manager's own metrics server stays off: its
// registry is served by metrics.Serve.
func controllerOptions(leaseID, leaseNamespace string) ctrl.Options {
	return ctrl.Options{
		Scheme:                        v1alpha1.Scheme,
		Metrics:                       metricsserver.Options{BindAddress: "0"},
		LeaderElection:                true,
		LeaderElectionID:              leaseID,
		LeaderElectionNamespace:       leaseNamespace,
		LeaderElectionReleaseOnCancel: true,
	}
}

type workerFlags struct {
	commonFlags
	kagentURL          string
	tokenFile          string
	userID             string
	invoker            string
	audience           string
	notifyURL          string
	inboxURL           string
	maxActivities      int
	stickyCache        int
	keysDir            string
	authoringNamespace string
	chatBridges        string
	chatTokenFile      string
}

func (f *workerFlags) register(fs *flag.FlagSet) {
	f.commonFlags.register(fs)
	fs.StringVar(&f.kagentURL, "kagent-url", "http://kagent-controller.kagent.svc:8083", "kagent gateway URL")
	fs.StringVar(&f.tokenFile, "kagent-token-file", "", "File holding the kagent bearer token. With a token, the worker reads each agent from the Kubernetes API before it calls it")
	fs.StringVar(&f.userID, "kagent-user-id", "", "X-User-Id to send. Only insecure-mode kagent trusts it; development only")
	fs.StringVar(&f.invoker, "invoker-service-account", "", "ServiceAccount in each run's namespace to call kagent as, through the TokenRequest API. Empty calls every namespace's agents as the worker")
	fs.StringVar(&f.audience, "kagent-token-audience", "kagent-invocation", "Audience of the tokens minted for the invoker ServiceAccount")
	fs.StringVar(&f.notifyURL, "notify-webhook", "", "Slack-compatible webhook for new human tasks")
	fs.StringVar(&f.inboxURL, "inbox-url", "", "Inbox link for notifications")
	fs.IntVar(&f.maxActivities, "max-concurrent-activities", 0, "Activities each worker pod runs at once, which bounds calls to kagent in flight across runs, not open sessions. 0 keeps the Temporal SDK's default")
	fs.IntVar(&f.stickyCache, "sticky-cache-size", 0, "Open workflows the worker keeps in memory between their workflow tasks. Each open human task is two: the task and the run or approval that waits on it. A workflow not kept replays its history at its next task. The SDK keeps one fewer than the size, so 1 keeps none. 0 keeps the Temporal SDK's default of 10000")
	fs.StringVar(&f.keysDir, "response-keys-dir", "", "Directory of PEM Ed25519 public keys, such as a mounted ConfigMap. A human task accepts only responses the inbox signed with one of them. Read at start")
	fs.StringVar(&f.authoringNamespace, "namespace", "", "Namespace every authored object lands in. Set it when direct-mode authoring is on. The worker then runs the approvals, and only those for this namespace. Without it, the worker fails every approval, and none reaches the inbox")
	fs.StringVar(&f.chatBridges, "chat-bridges", "", "Comma-separated service=URL pairs of the chat bridges that the worker calls, such as slack=http://kworkflow-slack:8080. Empty runs no chat threads")
	fs.StringVar(&f.chatTokenFile, "chat-token-file", "", "File holding the worker's bearer token for the bridges, such as a projected ServiceAccount token. Read on every call")
}

// deadlockTimeout is how long a workflow may go without yielding. A mailbox encodes every event that waits for it in one
// workflow task. On a slow CPU, a backlog of 45 events of 870 KB took longer than the SDK's default of one second.
const deadlockTimeout = 5 * time.Second

func (f *workerFlags) run(ctx context.Context, logger *slog.Logger) error {
	if f.stickyCache < 0 {
		return fmt.Errorf("--sticky-cache-size must not be negative, got %d", f.stickyCache)
	}
	bridges, err := pairs(f.chatBridges)
	if err != nil {
		return fmt.Errorf("--chat-bridges: %w", err)
	}
	if len(bridges) > 0 && f.chatTokenFile == "" {
		return errors.New("--chat-bridges needs --chat-token-file, which signs the worker in to them")
	}
	if f.keysDir == "" {
		return errors.New("--response-keys-dir is required: human tasks accept only responses the inbox signed")
	}
	keys, err := engine.LoadResponseKeys(f.keysDir)
	if err != nil {
		return fmt.Errorf("--response-keys-dir: %w", err)
	}
	// The SDK reads the size when the first worker starts, and a size of 0 would turn
	// sticky execution off.
	if f.stickyCache > 0 {
		worker.SetStickyWorkflowCacheSize(f.stickyCache)
	}

	var kube ctrlclient.Client
	if f.tokenFile != "" || f.invoker != "" || f.authoringNamespace != "" {
		option := "--namespace"
		switch {
		case f.tokenFile != "":
			option = "--kagent-token-file"
		case f.invoker != "":
			option = "--invoker-service-account"
		}
		cfg, err := ctrl.GetConfig()
		if err != nil {
			return fmt.Errorf("with %s the worker uses the Kubernetes API, and has no Kubernetes config: %w", option, err)
		}
		if kube, err = ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme}); err != nil {
			return fmt.Errorf("kubernetes client: %w", err)
		}
	}

	opts, err := f.temporal(ctx, logger)
	if err != nil {
		return err
	}
	tc, err := dial(opts)
	if err != nil {
		return err
	}
	defer tc.Close()

	regCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := engine.RegisterSearchAttributes(regCtx, tc.OperatorService(), f.namespace); err != nil {
		return err
	}

	httpClient := &http.Client{Timeout: 2 * time.Minute, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	activities := &engine.Activities{
		Kagent:          &kagent.Client{BaseURL: f.kagentURL, UserID: f.userID, HTTP: httpClient},
		Temporal:        tc,
		NotifyURL:       f.notifyURL,
		InboxURL:        f.inboxURL,
		ExternalStorage: f.bucket != "",
	}
	if kube != nil {
		activities.LoadWorkflow = func(ctx context.Context, ns, name string, idleBudget time.Duration) (*ir.Definition, error) {
			return compiler.Load(ctx, kube, ns, name, idleBudget)
		}
	}
	if f.tokenFile != "" {
		activities.Kagent.Tokens, activities.Kagent.Kube = kagent.TokenFile(f.tokenFile), kube
	} else {
		logger.WarnContext(ctx, "the worker has no --kagent-token-file, so it sends one text part to each agent it calls as itself, and an agent on a kagent Harness searches its memory with the step's data too")
	}
	if f.invoker != "" {
		activities.TenantKagent = &kagent.Client{BaseURL: f.kagentURL, HTTP: httpClient, Kube: kube,
			Tokens: &kagent.InvokerTokens{Kube: kube, ServiceAccount: f.invoker, Audience: f.audience}}
	}
	// The Temporal Worker Controller sets both variables. See "Upgrading" in docs/operations.md.
	deployment, build := os.Getenv("TEMPORAL_DEPLOYMENT_NAME"), os.Getenv("TEMPORAL_WORKER_BUILD_ID")
	versioning := engine.Versioning(deployment, build)
	switch {
	case versioning.UseVersioning:
		logger.InfoContext(ctx, "worker versioned", "deployment", deployment, "build", build)
	case deployment != "" || build != "":
		logger.WarnContext(ctx, "worker unversioned: TEMPORAL_DEPLOYMENT_NAME and TEMPORAL_WORKER_BUILD_ID must both be set", "deployment", deployment, "build", build)
	default:
		logger.InfoContext(ctx, "worker unversioned")
	}
	w := worker.New(tc, engine.TaskQueue, worker.Options{ //nolint:forbidigo // testutil.Worker is for tests.
		MaxConcurrentActivityExecutionSize: f.maxActivities,
		DeploymentOptions:                  versioning,
		DeadlockDetectionTimeout:           deadlockTimeout,
		WorkerStopTimeout:                  engine.WorkerStopTimeout,
	})
	var threads *thread.Activities
	if len(bridges) > 0 {
		if threads, err = chatThreads(ctx, logger, tc, f.namespace, bridges, f.chatTokenFile); err != nil {
			return err
		}
		threads.Tasks = func(ctx context.Context, run string) (engine.AgentWork, error) {
			return engine.ReadAgentTasks(ctx, tc, run)
		}
		threads.ReadTask = activities.ReadTask
		logger.InfoContext(ctx, "running chat threads", "bridges", f.chatBridges)
	}
	wiring.Register(w, activities, keys, threads)
	if f.authoringNamespace != "" {
		authoring.Register(w, &authoring.Activities{Kube: kube, Temporal: tc, Logger: logger, Namespace: f.authoringNamespace})
		logger.InfoContext(ctx, "settling direct-mode approvals", "namespace", f.authoringNamespace)
	}
	g, ctx := errgroup.WithContext(ctx)
	// A stopping worker answers its probes and scrapes until its activities are over
	// (TestAStoppingWorkerEndsItsCall).
	serving, stopServing := context.WithCancel(context.WithoutCancel(ctx))
	g.Go(func() error { return metrics.Serve(serving, logger, f.metricsAddr, connected(tc)) })
	g.Go(func() error {
		defer stopServing()
		return runUntilDone(ctx, logger, w)
	})
	return g.Wait()
}

// chatThreads run the threads of bridges, the URL of each chat service's bridge.
func chatThreads(ctx context.Context, logger *slog.Logger, tc client.Client, namespace string, bridges map[string]string, tokenFile string) (*thread.Activities, error) {
	ns, err := tc.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
	if err != nil {
		return nil, fmt.Errorf("read the retention of temporal namespace %q: %w", namespace, err)
	}
	clients := map[string]*chat.Client{}
	for service, url := range bridges {
		clients[service] = chat.NewClient(url, tokenFile, time.Minute, logger)
	}
	return &thread.Activities{Bridges: clients, Threads: thread.Threads{Client: tc, Queue: engine.TaskQueue},
		Retention: ns.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration()}, nil
}

type serverFlags struct {
	commonFlags
	listen          string
	tokensFile      string
	eventNamespaces string
	peopleNamespace string
	oidcIssuer      string
	oidcClientIDs   string
	oidcCA          string
	userClaim       string
	userPrefix      string
	groupsClaim     string
	groupsPrefix    string
	accountClaims   string
	codecOrigin     string
	codecAccess     string
	scimTokens      string
	scimSource      string
	connectByEmail  bool
	connectLinkURL  string
	tenancy         bool
	eventAudience   string
	inboxAudience   string
	signingKey      string
	idleBudget      time.Duration
}

func (f *serverFlags) register(fs *flag.FlagSet) {
	f.commonFlags.register(fs)
	fs.StringVar(&f.listen, "listen", ":8080", "Listen address")
	fs.StringVar(&f.tokensFile, "inbox-tokens", "", "JSON file mapping inbox tokens to identities")
	fs.StringVar(&f.eventNamespaces, "event-namespaces", "", "Comma-separated namespaces whose nats and kafka EventSources the server consumes, and whose EventSources, WorkflowTriggers and Workflows it watches. Empty watches every namespace, which needs list and watch on all three across the cluster")
	peopleNamespaceFlag(fs, &f.peopleNamespace)
	fs.StringVar(&f.oidcIssuer, "oidc-issuer", "", "OIDC issuer whose ID tokens the inbox accepts. Empty accepts only --inbox-tokens")
	fs.StringVar(&f.oidcClientIDs, "oidc-client-id", "", "Comma-separated clients of the issuer. The inbox accepts an ID token whose audience is one of them")
	fs.StringVar(&f.oidcCA, "oidc-ca-file", "", "CA bundle the issuer's certificate chains to. Empty uses the system roots")
	fs.StringVar(&f.userClaim, "oidc-username-claim", "email", "ID token claim that names the person")
	fs.StringVar(&f.userPrefix, "oidc-username-prefix", "", "Prefix added to the username, as the Kubernetes API server's --oidc-username-prefix. Empty adds the issuer and # unless the claim is email, and - adds none")
	fs.StringVar(&f.groupsClaim, "oidc-groups-claim", "groups", "ID token claim that lists the person's groups")
	fs.StringVar(&f.groupsPrefix, "oidc-groups-prefix", "", "Prefix added to each group, as the Kubernetes API server's --oidc-groups-prefix. Empty adds oidc:, and - adds none")
	fs.StringVar(&f.accountClaims, "oidc-account-claims", "", "Comma-separated system=claim pairs naming the ID token claim that holds a person's account in each system, such as github=github_login,githubID=github_id. githubID is the numeric GitHub user ID, which stays when a person renames their login. separationOfDuties: excludeInitiator needs the system a run's initiator is in")
	fs.StringVar(&f.codecOrigin, "codec-cors-origin", "", "Origin of the Temporal UI that may call the codec endpoint from a browser, such as https://temporal.example.com")
	fs.StringVar(&f.codecAccess, "codec-access", "", "Who may decrypt payloads at /codec/, as users=alice,bob,groups=sre. Empty allows no one")
	fs.StringVar(&f.scimTokens, "scim-tokens", "", "File of bearer tokens, one a line, that an identity provider pushes people to /scim/v2/ with. Needs --oidc-issuer and --oidc-username-claim sub. Empty serves no SCIM")
	fs.StringVar(&f.scimSource, "scim-source", "scim", "Name of the identity provider that pushes, the scim.source of each Person it writes")
	fs.BoolVar(&f.connectByEmail, "connect-by-email", false, "Let the Slack bridge connect a Slack account that no Person lists to the pushed Person whose address Slack confirms for it. Needs --scim-tokens")
	fs.StringVar(&f.connectLinkURL, "connect-link-url", "", "Let the Slack bridge give a person a link that adds their Slack account to the Person that their sign-in finds. The link opens the inbox at this address, such as https://inbox.example.com. Needs --oidc-issuer. Empty gives no link")
	fs.BoolVar(&f.tenancy, "tenancy", false, "Treat the namespaces in --event-namespaces as tenants: the runs list shows only namespaces whose Workflows the caller may get")
	fs.StringVar(&f.eventAudience, "event-token-audience", "kworkflow", "Audience a Kubernetes token must carry to send to a direct or alertmanager source")
	fs.StringVar(&f.inboxAudience, "inbox-token-audience", "", "Audience a Kubernetes ServiceAccount token must carry for the inbox to accept it, such as kworkflow-inbox. A ServiceAccount may only act for a person it may impersonate. Empty accepts no ServiceAccount token")
	fs.StringVar(&f.signingKey, "response-signing-key", "", "PEM PKCS #8 Ed25519 private key the inbox signs each response with, such as a mounted Secret. Read at start")
	idleBudgetFlag(fs, &f.idleBudget)
}

func (f *serverFlags) run(ctx context.Context, logger *slog.Logger) error {
	if f.tokensFile == "" && f.oidcIssuer == "" {
		return errors.New("--inbox-tokens or --oidc-issuer is required")
	}
	if f.signingKey == "" {
		return errors.New("--response-signing-key is required: human tasks accept only responses the inbox signed")
	}
	if f.inboxAudience != "" && f.inboxAudience == f.eventAudience {
		return errors.New("--inbox-token-audience must differ from --event-token-audience, or a token minted to send events also signs in to the inbox")
	}
	key, err := engine.LoadSigningKey(f.signingKey)
	if err != nil {
		return fmt.Errorf("--response-signing-key: %w", err)
	}
	if f.tenancy && len(commaList(f.eventNamespaces)) == 0 {
		return errors.New("--tenancy needs --event-namespaces, the namespaces whose runs the inbox lists")
	}
	for _, ns := range commaList(f.eventNamespaces) {
		if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
			return fmt.Errorf("--event-namespaces: %q: %s", ns, errs[0])
		}
	}
	claims, err := pairs(f.accountClaims)
	if err != nil {
		return fmt.Errorf("--oidc-account-claims: %w", err)
	}
	if strings.ContainsAny(f.oidcIssuer, "#?") {
		return errors.New("--oidc-issuer can't contain # or ?, because a Person lists a sign-in as <issuer>#<subject>")
	}
	if len(claims) > 0 && f.oidcIssuer == "" {
		return errors.New("--oidc-account-claims needs --oidc-issuer, whose ID tokens carry the claims")
	}
	if err := f.checkPeople(); err != nil {
		return err
	}
	if err := checkPeopleNamespace(f.peopleNamespace); err != nil {
		return err
	}
	// Connect on first use, so a Temporal outage gives senders a retryable 503 instead of
	// crashing the server that should be returning it. For the same reason /readyz does
	// not check Temporal.
	opts, err := f.temporal(ctx, logger)
	if err != nil {
		return err
	}
	tc, err := client.NewLazyClient(opts)
	if err != nil {
		return fmt.Errorf("create temporal client: %w", err)
	}
	defer tc.Close()

	cfg := ctrl.GetConfigOrDie()
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		return err
	}
	g, ctx := errgroup.WithContext(ctx)
	triggers, triggersListed, err := gateway.WatchTriggers(ctx, g, cfg, commaList(f.eventNamespaces))
	if err != nil {
		return err
	}

	keys, err := gateway.NewServiceAccountKeys(cfg, logger)
	if err != nil {
		return err
	}
	g.Go(func() error { keys.Run(ctx); return nil })

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	server := wiring.NewServer(tc, engine.TaskQueue, kube, key, logger)
	gw, ib := server.Gateway, server.Inbox
	gw.Cache, gw.Callers = triggers, &gateway.Callers{Kube: kube, Audience: f.eventAudience, Keys: keys}
	gw.SessionIdleBudget, ib.SessionIdleBudget = f.idleBudget, f.idleBudget
	ib.DataConverter = opts.DataConverter
	consumers := &gateway.Consumers{Gateway: gw, Status: kube.Status(), Namespaces: commaList(f.eventNamespaces), Interval: 15 * time.Second}
	if f.tokensFile != "" {
		if ib.Tokens, err = inbox.WatchTokens(ctx, f.tokensFile, logger); err != nil {
			return err
		}
	}
	if f.oidcIssuer != "" {
		if ib.OIDC, err = f.oidc(ctx, claims, logger); err != nil {
			return err
		}
	}
	if f.inboxAudience != "" {
		ib.TokenReview = &gateway.Callers{Kube: kube, Audience: f.inboxAudience, Keys: keys}
	}
	persons, err := people.Watch(ctx, g, cfg, f.peopleNamespace, logger)
	if err != nil {
		return err
	}
	g.Go(func() error { persons.WriteConditions(ctx, kube.Status()); return nil })
	g.Go(func() error { persons.Confirm(ctx, kube); return nil })
	ib.People = persons
	if f.tenancy {
		ib.Access = &inbox.Access{Kube: kube, Namespaces: consumers.Namespaces}
	}
	server.Routes(mux)
	if f.scimTokens != "" {
		pushes := &scim.Handler{Kube: kube, Namespace: f.peopleNamespace, Source: f.scimSource, Issuer: f.oidcIssuer, TokensFile: f.scimTokens, Logger: logger,
			UserPrefix: inbox.UsernamePrefix(f.userPrefix, f.userClaim, f.oidcIssuer)}
		pushes.Routes(mux)
		if f.connectByEmail {
			ib.Connector = pushes
		}
	}
	if f.connectLinkURL != "" {
		ib.Links = &inbox.Links{URL: f.connectLinkURL, Kube: kube, Namespace: f.peopleNamespace}
	}
	if f.codec != nil {
		var allow ir.Policy
		if f.codecAccess != "" {
			if allow, err = authoring.ParseApprovers(f.codecAccess, 0); err != nil {
				return fmt.Errorf("--codec-access: %w", err)
			}
		}
		authorize := func(r *http.Request) (string, error) { return ib.Authorize(r, allow) }
		mux.Handle("/codec/", encryption.Handler(f.codec, authorize, f.codecOrigin, logger))
	}
	metrics.Registry.MustRegister(ib.Waiting())

	ready := func(ctx context.Context) error { return cmp.Or(triggersListed(ctx), persons.Listed(ctx)) }
	g.Go(func() error { return metrics.Serve(ctx, logger, f.metricsAddr, ready) })
	g.Go(func() error {
		return httpx.Serve(ctx, logger.With("listener", "http"), f.listen, otelhttp.NewHandler(mux, "server"))
	})
	g.Go(func() error { return once(ctx, logger, 10*time.Second, persons.Listed, consumers.Run) })
	return g.Wait()
}

func (f *serverFlags) oidc(ctx context.Context, accountClaims map[string]string, logger *slog.Logger) (*inbox.OIDC, error) {
	o, err := inbox.NewOIDC(ctx, f.oidcIssuer, commaList(f.oidcClientIDs), f.oidcCA, logger)
	if err != nil {
		return nil, err
	}
	o.UserClaim, o.UserPrefix = f.userClaim, inbox.UsernamePrefix(f.userPrefix, f.userClaim, f.oidcIssuer)
	o.GroupsClaim, o.GroupsPrefix = f.groupsClaim, inbox.GroupsPrefix(f.groupsPrefix)
	o.AccountClaims = accountClaims
	return o, nil
}

// checkPeople refuses a link without a sign-in, and a push that the admission policy would hold to another user name than the sign-in gives.
func (f *serverFlags) checkPeople() error {
	switch {
	case f.connectLinkURL != "" && f.oidcIssuer == "":
		return errors.New("--connect-link-url needs --oidc-issuer: the person signs in with it")
	case f.connectLinkURL != "" && !hasSchemeAndHost(f.connectLinkURL):
		return errors.New("--connect-link-url must be an http or https address with a host, such as https://inbox.example.com")
	case f.scimTokens == "" && f.connectByEmail:
		return errors.New("--connect-by-email needs --scim-tokens: only a pushed person connects by address")
	case f.scimTokens == "":
		return nil
	case f.oidcIssuer == "" || f.userClaim != "sub":
		return errors.New("--scim-tokens needs --oidc-issuer and --oidc-username-claim sub: a pushed person's sign-in is the issuer and the subject")
	case len(validation.IsDNS1123Label(f.scimSource)) > 0 || slices.Contains(people.ReservedSources, f.scimSource):
		return fmt.Errorf("--scim-source %q must be a short lower case name other than %s", f.scimSource, people.ReservedSourcesText)
	case inbox.GroupsPrefix(f.groupsPrefix) == f.scimSource+":":
		return fmt.Errorf("--oidc-groups-prefix %q is the prefix of the groups that --scim-source %q pushes, so a group of a token would be taken for a pushed one. Use another prefix", inbox.GroupsPrefix(f.groupsPrefix), f.scimSource)
	}
	return nil
}

func hasSchemeAndHost(address string) bool {
	u, err := url.Parse(address)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

// toolHostsFlag is the hosts an agent-authored RemoteMCPServer may reach. The chart sets it
// from the same list as the admission policy.
func toolHostsFlag(fs *flag.FlagSet, hosts *string) {
	fs.StringVar(hosts, "tool-hosts", "", "Comma-separated hosts an authored RemoteMCPServer may reach")
}

func commaList(s string) []string {
	var list []string
	for item := range strings.SplitSeq(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			list = append(list, item)
		}
	}
	return list
}

// pairs reads a comma-separated list of key=value pairs.
func pairs(s string) (map[string]string, error) {
	m := map[string]string{}
	for _, item := range commaList(s) {
		k, v, ok := strings.Cut(item, "=")
		if k, v = strings.TrimSpace(k), strings.TrimSpace(v); !ok || k == "" || v == "" {
			return nil, fmt.Errorf("%q is not key=value", item)
		}
		m[k] = v
	}
	return m, nil
}

// identityFlags decide how an authoring server learns which agent called.
type identityFlags struct {
	tokensFile, issuer, caFile, kagentAddr string
}

func (f *identityFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.tokensFile, "agent-tokens", "", "JSON file mapping bearer tokens to agent names. Development only")
	fs.StringVar(&f.issuer, "actor-jwt-issuer", "", "OIDC issuer of the actor JWT kagent's gateway sends, such as https://idp.ate-system.svc")
	fs.StringVar(&f.caFile, "actor-jwt-ca", "", "CA bundle the issuer's certificate chains to")
	fs.StringVar(&f.kagentAddr, "kagent-grpc", "kagent-controller.kagent.svc:8083", "kagent gRPC address that resolves an actor JWT to its Agent")
}

// verifier returns the token verifier and a func that releases it. Only agents in
// namespace are accepted.
func (f *identityFlags) verifier(ctx context.Context, namespace string) (auth.TokenVerifier, func(), error) {
	switch {
	case f.tokensFile != "" && f.issuer == "":
		tokens, err := authoring.LoadTokens(f.tokensFile)
		if err != nil {
			return nil, nil, err
		}
		return tokens.Verify, func() {}, nil
	case f.tokensFile == "" && f.issuer != "":
		jwt, err := authoring.NewActorJWT(ctx, f.issuer, f.caFile, f.kagentAddr, namespace)
		if err != nil {
			return nil, nil, err
		}
		return jwt.Verify, func() { _ = jwt.Close() }, nil
	}
	return nil, nil, errors.New("set exactly one of --agent-tokens and --actor-jwt-issuer")
}

func authoringHandler(srv *authoring.Server, verify auth.TokenVerifier) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("/mcp", srv.Handler(verify))
	return otelhttp.NewHandler(mux, "authoring")
}

type authoringFlags struct {
	commonFlags
	identityFlags
	listen             string
	authoringNamespace string
	approvers          string
	toolHosts          string
	deadline           time.Duration
	autoApprove        bool
	maxTriggers        int
	minInterval        time.Duration
	idleBudget         time.Duration
}

func (f *authoringFlags) register(fs *flag.FlagSet) {
	f.commonFlags.register(fs)
	f.identityFlags.register(fs)
	fs.StringVar(&f.listen, "listen", ":8080", "Listen address")
	fs.StringVar(&f.authoringNamespace, "namespace", "", "Namespace every authored object lands in")
	fs.StringVar(&f.approvers, "approvers", "", "Who sets triggers live and adds tools, as users=alice,bob,groups=sre")
	toolHostsFlag(fs, &f.toolHosts)
	fs.DurationVar(&f.deadline, "approval-deadline", 72*time.Hour, "Time the approvers have before a trigger stays suspended")
	fs.BoolVar(&f.autoApprove, "auto-approve", false, "Land a workflow change with its trigger live and no approval. Only with the chart's admission policy, whose lists of agents and event sources approve in advance. The server refuses every change when that policy is missing or doesn't enforce")
	fs.IntVar(&f.maxTriggers, "max-triggers-per-agent", 20, "With --auto-approve, the most live triggers one agent may author")
	fs.DurationVar(&f.minInterval, "min-schedule-interval", 5*time.Minute, "With --auto-approve, the shortest time between two fires of an authored trigger, with all its schedules measured together")
	idleBudgetFlag(fs, &f.idleBudget)
}

// run serves the direct-mode authoring tools. The worker settles their approvals.
func (f *authoringFlags) run(ctx context.Context, logger *slog.Logger) error {
	if f.authoringNamespace == "" {
		return errors.New("--namespace is required")
	}
	var auto *authoring.AutoApprove
	if f.autoApprove {
		auto = &authoring.AutoApprove{MaxTriggers: f.maxTriggers, MinInterval: f.minInterval}
	}
	policy, err := authoring.ParseApprovers(f.approvers, f.deadline)
	if err != nil {
		return fmt.Errorf("--approvers: %w", err)
	}
	verify, release, err := f.verifier(ctx, f.authoringNamespace)
	if err != nil {
		return err
	}
	defer release()

	opts, err := f.temporal(ctx, logger)
	if err != nil {
		return err
	}
	tc, err := dial(opts)
	if err != nil {
		return err
	}
	defer tc.Close()
	kube, err := ctrlclient.New(ctrl.GetConfigOrDie(), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		return err
	}
	srv := authoring.NewDirect(kube, tc, f.authoringNamespace, policy, auto, commaList(f.toolHosts), f.idleBudget, logger)
	srv.DataConverter = opts.DataConverter

	logger.InfoContext(ctx, "starting", "namespace", f.authoringNamespace)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return metrics.Serve(ctx, logger, f.metricsAddr, connected(tc)) })
	g.Go(func() error {
		return httpx.Serve(ctx, logger.With("listener", "http"), f.listen, authoringHandler(srv, verify))
	})
	return g.Wait()
}

type gitOpsFlags struct {
	commonFlags
	identityFlags
	listen             string
	authoringNamespace string
	repo               authoring.GitHub
	fullName           string
	toolHosts          string
	idleBudget         time.Duration
}

func (f *gitOpsFlags) register(fs *flag.FlagSet) {
	f.commonFlags.register(fs)
	f.identityFlags.register(fs)
	fs.StringVar(&f.listen, "listen", ":8080", "Listen address")
	fs.StringVar(&f.authoringNamespace, "namespace", "", "Namespace every authored object lands in")
	fs.StringVar(&f.repo.API, "github-api", "https://api.github.com/", "GitHub REST API base URL")
	fs.StringVar(&f.repo.TokenFile, "github-token-file", "", "File holding the GitHub token, read on every request")
	fs.StringVar(&f.fullName, "github-repo", "", "Repository the pull requests go to, as owner/name")
	fs.StringVar(&f.repo.Branch, "github-branch", "main", "Branch the pull requests target")
	fs.StringVar(&f.repo.Dir, "github-dir", "", "Directory in the repository that holds one file per watch, and tools/ under it one per tool")
	toolHostsFlag(fs, &f.toolHosts)
	idleBudgetFlag(fs, &f.idleBudget)
}

// run serves the GitOps-mode authoring tools. It holds the GitHub token, a
// Temporal client it only reads runs through, and no Kubernetes client.
func (f *gitOpsFlags) run(ctx context.Context, logger *slog.Logger) error {
	if f.authoringNamespace == "" {
		return errors.New("--namespace is required")
	}
	var ok bool
	if f.repo.Owner, f.repo.Repo, ok = strings.Cut(f.fullName, "/"); !ok || f.repo.TokenFile == "" {
		return errors.New("--github-repo owner/name and --github-token-file are required")
	}
	verify, release, err := f.verifier(ctx, f.authoringNamespace)
	if err != nil {
		return err
	}
	defer release()
	// Connect on first use: only listRuns needs Temporal.
	opts, err := f.temporal(ctx, logger)
	if err != nil {
		return err
	}
	tc, err := client.NewLazyClient(opts)
	if err != nil {
		return fmt.Errorf("create temporal client: %w", err)
	}
	defer tc.Close()
	srv, err := authoring.NewGitOps(f.repo, tc, f.authoringNamespace, commaList(f.toolHosts), f.idleBudget, logger)
	if err != nil {
		return err
	}

	logger.InfoContext(ctx, "starting", "namespace", f.authoringNamespace, "repository", f.fullName, "branch", f.repo.Branch, "directory", f.repo.Dir)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return metrics.Serve(ctx, logger, f.metricsAddr, nil) })
	g.Go(func() error {
		return httpx.Serve(ctx, logger.With("listener", "http"), f.listen, authoringHandler(srv, verify))
	})
	return g.Wait()
}

// slackFlags run the Slack bridge, which takes what people do in Slack over Socket Mode or as Slack's HTTP
// requests, and reaches the inbox over HTTP, so it takes no Temporal flags.
type slackFlags struct {
	metricsAddr, inboxURL, inboxToken, config, botToken, appToken, signingSecret, listen, requestsListen, chatCaller string
}

func (f *slackFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.metricsAddr, "metrics-addr", ":9090", "Address for /metrics, /healthz and /readyz")
	fs.StringVar(&f.inboxURL, "inbox-url", "", "Base URL of the inbox API the bridge calls, such as http://kworkflow-server:8080")
	fs.StringVar(&f.inboxToken, "inbox-token", "", "File holding the bridge's inbox bearer token, such as a projected ServiceAccount token. Read on every call")
	fs.StringVar(&f.config, "slack-config", "", "JSON file mapping runs to channels and channels to agents")
	fs.StringVar(&f.botToken, "slack-bot-token", "", "File holding the Slack app's bot token, xoxb-")
	fs.StringVar(&f.appToken, "slack-app-token", "", "File holding the Slack app's app-level token with connections:write, xapp-. Set it for Socket Mode, and leave out --slack-signing-secret")
	fs.StringVar(&f.signingSecret, "slack-signing-secret", "", "File holding the Slack app's signing secret. Set it for webhook mode, and leave out --slack-app-token. Read on every request")
	fs.StringVar(&f.requestsListen, "slack-requests-listen", ":8081", "Listen address for Slack's requests in webhook mode, which Slack sends to the path "+slackbridge.RequestsPath)
	fs.StringVar(&f.listen, "listen", ":8080", "Listen address for the worker's calls")
	fs.StringVar(&f.chatCaller, "chat-caller", "", "Username of the only ServiceAccount that may call the bridge, the worker's, such as system:serviceaccount:kworkflow:kworkflow-worker")
}

func (f *slackFlags) run(ctx context.Context, logger *slog.Logger) error {
	if f.inboxURL == "" || f.inboxToken == "" || f.config == "" || f.botToken == "" || f.chatCaller == "" {
		return errors.New("--inbox-url, --inbox-token, --slack-config, --slack-bot-token and --chat-caller are required")
	}
	if (f.appToken == "") == (f.signingSecret == "") {
		return errors.New("set --slack-app-token for Socket Mode or --slack-signing-secret for webhook mode, and not both")
	}
	if f.signingSecret != "" {
		// A bridge without the secret would be ready and refuse all of Slack's requests, so a rollout stops here.
		secret, err := os.ReadFile(f.signingSecret)
		if err == nil && strings.TrimSpace(string(secret)) == "" {
			err = errors.New("the file is empty")
		}
		if err != nil {
			return fmt.Errorf("no signing secret in %s, so set signingSecret in the Secret that slack.tokensSecret names: %w", f.signingSecret, err)
		}
	}
	config, err := slackbridge.LoadConfig(f.config)
	if err != nil {
		return err
	}
	var tokens [2]string
	for i, path := range []string{f.botToken, f.appToken} {
		if path == "" {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tokens[i] = strings.TrimSpace(string(data))
	}
	api := slack.New(tokens[0], slack.OptionAppLevelToken(tokens[1]), slack.OptionHTTPClient(slackbridge.SlackClient(30*time.Second)), slack.OptionRetry(1))
	ib := &slackbridge.Inbox{URL: f.inboxURL, TokenFile: f.inboxToken, HTTP: slackbridge.HTTPClient(30 * time.Second)}
	bridge := slackbridge.New(api, ib, config, logger)
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("the bridge checks the worker's tokens with the Kubernetes API, and has no Kubernetes config: %w", err)
	}
	g, ctx := errgroup.WithContext(ctx)
	h, err := chatHandler(ctx, cfg, logger, f.chatCaller, bridge.Chat())
	if err != nil {
		return err
	}
	g.Go(func() error { return metrics.Serve(ctx, logger, f.metricsAddr, nil) })
	g.Go(func() error { return httpx.Serve(ctx, logger.With("listener", "http"), f.listen, h) })
	var socket *socketmode.Client
	if f.signingSecret == "" {
		socket = socketmode.New(api)
	} else {
		mux := http.NewServeMux()
		mux.Handle(slackbridge.RequestsPath, bridge.Requests(f.signingSecret))
		g.Go(func() error {
			return httpx.ServeAtMost(ctx, logger.With("listener", "slack"), f.requestsListen, slackbridge.RequestConnections, mux)
		})
	}
	g.Go(func() error { return bridge.Run(ctx, socket) })
	return g.Wait()
}

// chatAudience is the audience of the token that the worker calls a bridge with.
const chatAudience = "kworkflow-chat"

// chatHandler serves bridge to caller alone. It reads the cluster's signing keys until ctx is over.
func chatHandler(ctx context.Context, cfg *rest.Config, logger *slog.Logger, caller string, bridge chat.Bridge) (http.Handler, error) {
	callers, err := callersFor(ctx, cfg, logger, chatAudience)
	if err != nil {
		return nil, err
	}
	return (&chat.Handler{Bridge: bridge, Tokens: callers, Worker: caller, Logger: logger}).Routes(), nil
}

// callersFor checks tokens for audience. It reads the cluster's signing keys until ctx is over.
func callersFor(ctx context.Context, cfg *rest.Config, logger *slog.Logger, audience string) (*gateway.Callers, error) {
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{})
	if err != nil {
		return nil, fmt.Errorf("kubernetes client: %w", err)
	}
	keys, err := gateway.NewServiceAccountKeys(cfg, logger)
	if err != nil {
		return nil, err
	}
	go keys.Run(ctx)
	return &gateway.Callers{Kube: kube, Audience: audience, Keys: keys}, nil
}

// toolsFlags run the process that calls MCP tools for the worker. It takes no Temporal flags, because it
// holds the credentials of other systems and no run needs it to reach Temporal.
type toolsFlags struct {
	metricsAddr, listen, caller, servers string
}

func (f *toolsFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.metricsAddr, "metrics-addr", ":9090", "Address for /metrics, /healthz and /readyz")
	fs.StringVar(&f.listen, "listen", ":8080", "Listen address")
	fs.StringVar(&f.caller, "caller", "", "Username of the only ServiceAccount that may have tools called, the worker's, such as system:serviceaccount:kworkflow:kworkflow-worker")
	fs.StringVar(&f.servers, "tool-servers", "", "JSON file that lists the RemoteMCPServers open to steps, each with its URL, its tools and the Secrets of its headers. Read on every call")
}

func (f *toolsFlags) run(ctx context.Context, logger *slog.Logger) error {
	if f.caller == "" || f.servers == "" {
		return errors.New("--caller and --tool-servers are required")
	}
	list, err := tools.Load(f.servers)
	if err != nil {
		return fmt.Errorf("--tool-servers: %w", err)
	}
	for _, o := range list {
		if o.Broken != nil {
			logger.ErrorContext(ctx, "a server in --tool-servers is closed", "namespace", o.Namespace, "server", o.Server, "error", o.Broken)
		}
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("the process checks tokens and reads RemoteMCPServers with the Kubernetes API, and has no Kubernetes config: %w", err)
	}
	h, err := toolsHandler(ctx, cfg, logger, f.caller, f.servers)
	if err != nil {
		return err
	}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return metrics.Serve(ctx, logger, f.metricsAddr, nil) })
	g.Go(func() error { return httpx.Serve(ctx, logger.With("listener", "http"), f.listen, h) })
	return g.Wait()
}

// toolsHandler calls tools for caller alone.
func toolsHandler(ctx context.Context, cfg *rest.Config, logger *slog.Logger, caller, servers string) (http.Handler, error) {
	callers, err := callersFor(ctx, cfg, logger, tools.Audience)
	if err != nil {
		return nil, err
	}
	return (&tools.Handler{Kube: callers.Kube, Tokens: callers, Worker: caller, Openings: servers, Logger: logger}).Routes(), nil
}

// once calls run when ready first returns nil, or returns when ctx ends before that. An event that a
// consumer takes before the Person records are listed would start a run whose starter nobody can
// compare. After patience it says once what it waits for (TestConsumersWaitForThePeople).
func once(ctx context.Context, logger *slog.Logger, patience time.Duration, ready, run func(context.Context) error) error {
	since, said := time.Now(), false
	for err := ready(ctx); err != nil; err = ready(ctx) {
		if !said && time.Since(since) > patience {
			said = true
			logger.WarnContext(ctx, "the event consumers wait for the Person records, and take no events until the server has listed them. "+
				"Check that the server's ServiceAccount may list and watch people in kworkflow.dev, and that the Person CRD is applied",
				"waited", time.Since(since).Round(time.Second).String(), "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	return run(ctx)
}
