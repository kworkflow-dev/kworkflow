//go:build e2e

// Package e2e runs the platform against real Temporal, real CRDs and optionally real
// kagent. See test/e2e/README.md for the environment it needs.
package e2e

import (
	"bufio"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const (
	webhookKey     = "e2e-webhook-key"
	aliceToken     = "e2e-alice"
	bobToken       = "e2e-bob"
	malToken       = "e2e-mallory"
	assistantToken = "e2e-assistant"
	kagentUser     = "kw-e2e@example.com"
	testNS         = "kagent"
	testTimeout    = 8 * time.Minute
)

func env(name, fallback string) string { return cmp.Or(os.Getenv(name), fallback) }

var (
	temporalAddr = env("TEMPORAL_ADDRESS", "localhost:7233")
	// temporalNS is this package's own, because withFake runs a worker on the product's task
	// queue, which a worker from another package would also poll in a shared namespace.
	temporalNS = env("TEMPORAL_NAMESPACE", "kworkflow-test-e2e")
	kagentURL  = env("KAGENT_URL", "http://localhost:18083")
	agentName  = env("KW_E2E_AGENT", "kw-e2e")
)

func dial(t *testing.T) client.Client {
	t.Helper()
	return testutil.Temporal(t, client.Options{HostPort: temporalAddr, Namespace: temporalNS})
}

// temporalNamespace gives one test its own Temporal namespace, registered by
// testutil.Temporal, and deletes the namespace when the test ends. A test that runs the
// binaries needs one, because their task queue has a fixed name.
func temporalNamespace(t *testing.T, prefix string) (string, client.Client) {
	t.Helper()
	ns := fmt.Sprint(prefix, time.Now().UnixNano())
	tc := testutil.Temporal(t, client.Options{HostPort: temporalAddr, Namespace: ns})
	t.Cleanup(func() {
		_, _ = tc.OperatorService().DeleteNamespace(context.Background(), &operatorservice.DeleteNamespaceRequest{Namespace: ns})
	})
	return ns, tc
}

func waitFor(t *testing.T, limit time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// process is a platform component started from the built binary.
type process struct {
	t    *testing.T
	bin  string
	name string
	args []string
	// env is added to the environment and wins over it. Without KUBECONFIG in env the
	// process gets noCluster, not the KUBECONFIG the test inherits
	// (TestABinaryNeverInheritsKUBECONFIG).
	env []string
	log string
	cmd *exec.Cmd
	// exited is closed when the process started last ends, after err is set.
	exited chan struct{}
	err    error
	// logStart is the size of the log when the process started last.
	logStart int64
	// tailLogged is set once the test logs the end of the log when it ends. go test shows
	// that only for a failed test, or with -v.
	tailLogged bool
}

func (p *process) start() {
	p.t.Helper()
	f, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		p.t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		p.t.Fatal(err)
	}
	p.logStart = info.Size()
	cmd := exec.Command(p.bin, append([]string{p.name}, p.args...)...)
	cmd.Stdout, cmd.Stderr = f, f
	// Port 0 lets the kernel pick each port as the process binds it, so no other process
	// can take it first; addr reads it back. Every server signs with the one test key, and
	// every worker trusts it.
	signingKey, keys := inboxkey.Files(p.t)
	cmd.Env = append(append(os.Environ(), "TEMPORAL_ADDRESS="+temporalAddr, "TEMPORAL_NAMESPACE="+temporalNS,
		"LISTEN=127.0.0.1:0", "METRICS_ADDR=127.0.0.1:0", "KUBECONFIG="+noCluster(p.t), "PEOPLE_NAMESPACE="+testNS,
		"RESPONSE_SIGNING_KEY_FILE="+signingKey, "RESPONSE_KEYS_DIR="+keys), p.env...)
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		p.err = cmd.Wait()
		close(exited)
	}()
	p.cmd, p.exited = cmd, exited
	if !p.tailLogged {
		p.tailLogged = true
		p.t.Cleanup(func() { p.t.Logf("end of the %s log:\n%s", p.name, p.logTail()) })
	}
}

// waitFor waits as the function waitFor does, and fails the test as soon as the process
// exits, even if ok already holds.
func (p *process) waitFor(limit time.Duration, what string, ok func() bool) {
	p.t.Helper()
	deadline := time.After(limit)
	for {
		select {
		case <-p.exited:
			p.t.Fatalf("%s exited (%v) while waiting for %s", p.name, p.err, what)
		default:
		}
		if ok() {
			return
		}
		select {
		case <-deadline:
			p.t.Fatalf("timed out waiting for %s", what)
		case <-p.exited:
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// addr waits until the process listens for listener, "http" or "metrics", and returns
// the address its log reports.
func (p *process) addr(listener string) string {
	p.t.Helper()
	var addr string
	p.waitFor(30*time.Second, p.name+" to listen for "+listener, func() bool {
		f, err := os.Open(p.log)
		if err != nil {
			p.t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Seek(p.logStart, io.SeekStart); err != nil {
			p.t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(nil, 16<<20)
		for sc.Scan() {
			var line struct{ Msg, Listener, Address string }
			if json.Unmarshal(sc.Bytes(), &line) == nil && line.Msg == "listening" && line.Listener == listener {
				addr = line.Address
				return true
			}
		}
		return false
	})
	// A Service sends a server no request until it is ready. Until the server has listed the
	// Person records, the inbox answers 503, so a server with a cluster is waited for here.
	if p.name == "server" && listener == "http" && slices.ContainsFunc(p.env, func(e string) bool { return strings.HasPrefix(e, "KUBECONFIG=") }) {
		ready := "http://" + p.addr("metrics") + "/readyz"
		p.waitFor(30*time.Second, "server to be ready", func() bool {
			resp, err := http.Get(ready)
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		})
	}
	return addr
}

func (p *process) logTail() string {
	data, err := os.ReadFile(p.log)
	if err != nil {
		return err.Error()
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	return strings.Join(lines[max(0, len(lines)-40):], "\n")
}

// crash kills the process with no chance to clean up.
func (p *process) crash() {
	if p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	<-p.exited
	p.cmd = nil
}

func buildBinary(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "kworkflow")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/kworkflow").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

type procSpec struct{ env, args []string }

// startPair starts a worker and a server from bin, with logs in the artifact directory named
// prefix-worker.log and prefix-server.log, and crashes both when the test ends.
func startPair(t *testing.T, bin, prefix string, worker, server procSpec) (*process, *process) {
	t.Helper()
	logs := t.ArtifactDir()
	w := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, prefix+"-worker.log"), env: worker.env, args: worker.args}
	s := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, prefix+"-server.log"), env: server.env, args: server.args}
	for _, p := range []*process{w, s} {
		p.start()
		t.Cleanup(p.crash)
	}
	return w, s
}

type platform struct {
	worker, server, controller, authoring *process
	// baseURL is the server's, and authoringURL the authoring server's MCP endpoint.
	baseURL, authoringURL string
}

// startPlatform builds the binary, starts the worker, server, controller and authoring
// server with kubeconfig, and returns once each is listening.
func startPlatform(t *testing.T, kubeconfig string) *platform {
	t.Helper()
	// The binaries use temporalNS, and dial registers it when the server lacks it.
	dial(t)
	dir := t.TempDir()
	tokens, _ := json.Marshal(map[string]any{
		aliceToken: map[string]any{"user": "alice", "accounts": map[string]string{"github": "alice-gh"}},
		bobToken:   map[string]any{"user": "bob", "accounts": map[string]string{"github": "octobob"}},
		malToken:   map[string]any{"user": "mallory"},
	})
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, tokens, 0o600); err != nil {
		t.Fatal(err)
	}
	agentTokensFile := filepath.Join(dir, "agent-tokens.json")
	if err := os.WriteFile(agentTokensFile, []byte(`{"`+assistantToken+`": "assistant"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := buildBinary(t, dir)
	// go test -artifacts keeps the logs; without it they go with the test.
	logs := t.ArtifactDir()
	p := &platform{}
	p.worker = &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "worker.log"), args: []string{
		"--kagent-url", kagentURL, "--kagent-user-id", kagentUser, "--namespace", testNS,
	}}
	p.server = &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "server.log"), args: []string{
		"--inbox-tokens", tokensFile, "--event-namespaces", testNS,
	}}
	p.controller = &process{t: t, bin: bin, name: "controller", log: filepath.Join(logs, "controller.log"), args: []string{"--leader-election-namespace", testNS}}
	p.authoring = &process{t: t, bin: bin, name: "authoring", log: filepath.Join(logs, "authoring.log"), args: []string{
		"--namespace", testNS, "--approvers", "users=alice", "--tool-hosts", "mcp.example.com", "--agent-tokens", agentTokensFile,
	}}
	for _, proc := range []*process{p.worker, p.server, p.controller, p.authoring} {
		proc.env = append(proc.env, "KUBECONFIG="+kubeconfig)
		proc.start()
		t.Cleanup(proc.crash)
	}
	for _, proc := range []*process{p.worker, p.server, p.controller, p.authoring} {
		proc.addr("metrics")
	}
	p.baseURL = "http://" + p.server.addr("http")
	p.authoringURL = "http://" + p.authoring.addr("http") + "/mcp"
	return p
}

// metric sums the samples on the /metrics at addr of a series whose labels include every
// pair in labels. A restart resets it, so compare values from after the last restart.
func metric(t *testing.T, addr, name string, labels map[string]string) float64 {
	t.Helper()
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var sum float64
	for sc := bufio.NewScanner(resp.Body); sc.Scan(); {
		series, value, _ := strings.Cut(sc.Text(), "} ")
		if !strings.HasPrefix(series, name+"{") || !hasLabels(series, labels) {
			continue
		}
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Fatalf("%s: %v", series, err)
		}
		sum += v
	}
	return sum
}

// waiting is what a gauge of ib.Waiting says now.
func waiting(t *testing.T, ib *inbox.Inbox, name string) float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(ib.Waiting())
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == name {
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("no gauge %s", name)
	return 0
}

func hasLabels(series string, labels map[string]string) bool {
	for k, v := range labels {
		if !strings.Contains(series, k+`="`+v+`"`) {
			return false
		}
	}
	return true
}

// disposableCluster returns a client for the cluster KUBECONFIG names, and a kubeconfig file
// to start the binaries with, once disposableKubeconfig accepts it. Call it before starting
// any binary that reads Kubernetes.
func disposableCluster(t *testing.T) (ctrlclient.Client, string) {
	t.Helper()
	kubeconfig, err := disposableKubeconfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	c, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	return c, kubeconfig
}

// disposableKubeconfig refuses any cluster but a disposable one: KUBECONFIG must be set, so
// neither ~/.kube/config nor a pod's own cluster is used, and its current context must carry
// the name kind or vcluster gives the clusters they create. It writes that one context to a
// file in dir, so the test and the binaries use the context it checked.
func disposableKubeconfig(dir string) (string, error) {
	if os.Getenv("KUBECONFIG") == "" {
		return "", errors.New("KUBECONFIG must name the kubeconfig of a disposable kind cluster or vcluster")
	}
	raw, err := clientcmd.NewDefaultClientConfigLoadingRules().Load()
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(raw.CurrentContext, "kind-") && !strings.HasPrefix(raw.CurrentContext, "vcluster_") {
		return "", fmt.Errorf("the current context of KUBECONFIG must be a kind cluster (kind-...) or a vcluster (vcluster_...), got %q", raw.CurrentContext)
	}
	if err := clientcmdapi.MinifyConfig(raw); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "kubeconfig")
	return path, clientcmd.WriteToFile(*raw, path)
}

// testCluster starts a throwaway Kubernetes API server from envtest with the CRDs, for a
// test that runs the binaries with no kind cluster or vcluster. It returns a client and a
// kubeconfig file for the binaries.
func testCluster(t *testing.T) (ctrlclient.Client, string) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("start envtest: KUBEBUILDER_ASSETS is not set")
	}
	env := testutil.Envtest(t, envtest.Environment{
		CRDDirectoryPaths:     []string{"../../deploy/crds"},
		ErrorIfCRDPathMissing: true,
	})
	cfg := env.Config
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, env.KubeConfig, 0o600); err != nil {
		t.Fatal(err)
	}
	return kube, kubeconfig
}

// noInbox is an inbox tokens file with no users. The server refuses to start without
// --inbox-tokens or --oidc-issuer, and most tests don't use the inbox.
func noInbox(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(path, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// noCluster is a kubeconfig whose cluster refuses every connection, for a binary that must not reach one.
func noCluster(t *testing.T) string {
	t.Helper()
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte(`{"apiVersion":"v1","kind":"Config","clusters":[{"name":"x","cluster":{"server":"http://127.0.0.1:1"}}],"contexts":[{"name":"x","context":{"cluster":"x","user":"x"}}],"current-context":"x","users":[{"name":"x","user":{}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return kubeconfig
}

func apply(t *testing.T, ctx context.Context, kube ctrlclient.Client, objects ...ctrlclient.Object) {
	t.Helper()
	for _, obj := range objects {
		_ = kube.Delete(ctx, obj)
		obj.SetResourceVersion("")
		waitFor(t, 20*time.Second, "create "+obj.GetName(), func() bool {
			err := kube.Create(ctx, obj)
			if err != nil {
				t.Logf("create %T %s: %v", obj, obj.GetName(), err)
			}
			return err == nil
		})
		t.Cleanup(func() { _ = kube.Delete(context.Background(), obj) })
	}
}

func webhook(t *testing.T, base, source, delivery, body string) (int, string) {
	t.Helper()
	return do(t, signedWebhook(t, base+"/hooks/"+testNS+"/"+source, delivery, body))
}

func signedWebhook(t *testing.T, url, delivery, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(webhookKey))
	mac.Write([]byte(body))
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("X-GitHub-Delivery", delivery)
	req.Header.Set("X-GitHub-Event", "pull_request")
	return req
}

func do(t *testing.T, req *http.Request) (int, string) {
	t.Helper()
	// An answer to a task waits for as long as no worker runs.
	resp, err := (&http.Client{Timeout: testutil.Scale(2 * time.Minute)}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", req.Method, req.URL, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}

func recordHistory(t *testing.T, ctx context.Context, c client.Client, workflowID, name string) {
	t.Helper()
	dir := os.Getenv("KW_E2E_RECORD_DIR")
	if dir == "" {
		return
	}
	iter := c.GetWorkflowHistory(ctx, workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var h history.History
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		h.Events = append(h.Events, event)
	}
	data, err := protojson.MarshalOptions{Indent: "  "}.Marshal(&h)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	// Child workflow IDs derive from this one, so replay needs the original.
	if err := os.WriteFile(filepath.Join(dir, name+".workflowid"), []byte(workflowID), 0o644); err != nil {
		t.Fatal(err)
	}
}

// runInput is the input a run started with. It fails the test if the execution isn't a run.
func runInput(t *testing.T, ctx context.Context, tc client.Client, id string) engine.RunInput {
	t.Helper()
	first, err := tc.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
	if err != nil {
		t.Fatal(err)
	}
	started := first.GetWorkflowExecutionStartedEventAttributes()
	if name := started.GetWorkflowType().GetName(); name != engine.RunWorkflowName {
		t.Fatalf("%s is a %q, want a run", id, name)
	}
	var in engine.RunInput
	if err := converter.GetDefaultDataConverter().FromPayloads(started.GetInput(), &in); err != nil {
		t.Fatal(err)
	}
	return in
}

// queueWorker runs the engine on a task queue of its own, named from prefix, away from
// other workers on the Temporal server, and returns the queue.
func queueWorker(t *testing.T, ctx context.Context, tc client.Client, prefix string, activities *engine.Activities) string {
	t.Helper()
	if err := engine.RegisterSearchAttributes(ctx, tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	queue := prefix + uuid.NewString()
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, activities, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return queue
}
