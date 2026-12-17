//go:build load

package load

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
	"github.com/jayaras/kagent-workflows/test/inboxkey"
)

const (
	directToken = "load-direct-token"
	inboxToken  = "load-approver-token"
	// Every event goes through one of two sources, each with one trigger that matches it.
	agentSource    = "agent"
	approvalSource = "approval"
)

// platform is the server and worker binaries with what they talk to: Temporal, a fake
// kagent, and a throwaway Kubernetes API server from envtest.
type platform struct {
	tc        client.Client
	namespace string
	kube      ctrlclient.Client
	fake      *fakea2a.Server
	baseURL   string
	// ns is the Kubernetes namespace, unique to this run. Workflow IDs start with
	// evt/<ns>/ or run/<ns>/, so queries and cleanup touch only this run's workflows.
	ns string
	// approver is the one user every approval is assigned to, unique to this run.
	approver string
	// procs maps server and worker to their PIDs, and metrics to their metrics addresses.
	procs   map[string]int
	metrics map[string]string
	// seq numbers events, so every event of the run has its own ID.
	seq atomic.Uint64
	// bin, env and tokensFile start the binaries.
	bin        string
	env        []string
	tokensFile string
	drainLimit time.Duration
}

func startPlatform(t *testing.T, cfg config) *platform {
	t.Helper()
	p := newPlatform(t, cfg)
	p.startProcesses(t, cfg)
	return p
}

// newPlatform starts envtest and the fake kagent, creates the load objects and builds the
// binary, but starts neither binary, so a test can add objects for the server to find.
func newPlatform(t *testing.T, cfg config) *platform {
	t.Helper()
	ctx := t.Context()
	tag := fmt.Sprintf("load-%d", time.Now().Unix())
	p := &platform{ns: tag, approver: tag + "-approver", procs: map[string]int{}, metrics: map[string]string{}, drainLimit: cfg.DrainLimit.d()}

	tc, err := client.Dial(client.Options{HostPort: cfg.TemporalAddress, Namespace: cfg.Namespace})
	if err != nil {
		t.Fatalf("dial temporal: %v", err)
	}
	t.Cleanup(tc.Close)
	p.tc, p.namespace = tc, cfg.Namespace

	// An explicit false overrides USE_EXISTING_CLUSTER=true, which points envtest at a real cluster.
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "deploy", "crds")},
		ErrorIfCRDPathMissing: true,
		UseExistingCluster:    new(false),
	}
	restCfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest (is KUBEBUILDER_ASSETS set?): %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	if p.kube, err = ctrlclient.New(restCfg, ctrlclient.Options{Scheme: v1alpha1.Scheme}); err != nil {
		t.Fatal(err)
	}
	createObjects(t, ctx, p.kube, p.ns, p.approver)

	p.fake = fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{
			{State: "TASK_STATE_WORKING", For: cfg.ReplyDelay.d()},
			{State: "TASK_STATE_COMPLETED", Text: "done"},
		}
	})
	t.Cleanup(p.fake.Close)

	dir := t.TempDir()
	kubeconfig := filepath.Join(dir, "kubeconfig")
	tokens, _ := json.Marshal(map[string]any{inboxToken: map[string]any{"user": p.approver}})
	p.tokensFile = filepath.Join(dir, "tokens.json")
	for path, data := range map[string][]byte{kubeconfig: env.KubeConfig, p.tokensFile: tokens} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	p.bin = filepath.Join(dir, "kagent-workflows")
	if out, err := exec.Command("go", "build", "-o", p.bin, "../../cmd/kagent-workflows").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	signingKey, keys := inboxkey.Files(t)
	p.env = append(os.Environ(), "KUBECONFIG="+kubeconfig,
		"TEMPORAL_ADDRESS="+cfg.TemporalAddress, "TEMPORAL_NAMESPACE="+cfg.Namespace,
		"RESPONSE_SIGNING_KEY_FILE="+signingKey, "RESPONSE_KEYS_DIR="+keys)
	t.Cleanup(func() { p.terminateOpen(t) })
	return p
}

// startProcesses starts one worker and the server, with the chart's default flags and
// serverArgs, and waits until the server is ready.
func (p *platform) startProcesses(t *testing.T, cfg config, serverArgs ...string) {
	t.Helper()
	listen := freeAddr(t)
	p.metrics["server"] = freeAddr(t)
	p.baseURL = "http://" + listen
	p.startWorker(t, cfg, "worker")
	p.start(t, cfg.Out, "server", append([]string{"server", "--listen", listen, "--inbox-tokens", p.tokensFile, "--metrics-addr", p.metrics["server"]}, serverArgs...)...)
	waitOK(t, p.baseURL+"/healthz")
	waitOK(t, "http://"+p.metrics["server"]+"/readyz")
}

// startWorker starts a worker process named name, for its log file and its samples.
func (p *platform) startWorker(t *testing.T, cfg config, name string) {
	t.Helper()
	p.metrics[name] = freeAddr(t)
	p.start(t, cfg.Out, name, "worker", "--kagent-url", p.fake.URL, "--kagent-user-id", "load", "--metrics-addr", p.metrics[name])
	waitOK(t, "http://"+p.metrics[name]+"/readyz")
}

// createObjects makes the direct sources, the workflows and their triggers. The agent
// workflow is one agent step on the fake kagent. The approval workflow parks on one
// approval assigned to approver.
func createObjects(t *testing.T, ctx context.Context, kube ctrlclient.Client, ns, approver string) {
	t.Helper()
	direct := &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: "direct", Keys: []string{"token"}}}
	objects := []ctrlclient.Object{
		&corev1.Namespace{Name: ns},
		&corev1.Secret{Namespace: ns, Name: "direct", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: agentSource + " " + approvalSource}, StringData: map[string]string{"token": directToken}},
		&v1alpha1.EventSource{Namespace: ns, Name: agentSource, Spec: v1alpha1.EventSourceSpec{Direct: direct}},
		&v1alpha1.EventSource{Namespace: ns, Name: approvalSource, Spec: v1alpha1.EventSourceSpec{Direct: direct}},
		&v1alpha1.Workflow{Namespace: ns, Name: agentSource, Spec: v1alpha1.WorkflowSpec{
			Steps: []v1alpha1.Step{{Name: "reply", Agent: &v1alpha1.AgentStep{
				AgentRef: v1alpha1.LocalRef{Name: "load"}, Message: "event ${{ input.n }}",
			}}},
		}},
		&v1alpha1.Workflow{Namespace: ns, Name: approvalSource, Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"load": {
				Users: []string{approver}, Deadline: metav1.Duration{Duration: 24 * time.Hour},
			}},
			Steps: []v1alpha1.Step{{Name: "approve", Approval: &v1alpha1.ApprovalStep{
				Policy: "load", Title: "Approve event ${{ input.n }}?",
			}}},
		}},
	}
	for _, name := range []string{agentSource, approvalSource} {
		objects = append(objects, &v1alpha1.WorkflowTrigger{Namespace: ns, Name: name, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Input:       map[string]string{"n": "${{ event.data.n }}"},
		}})
	}
	for _, obj := range objects {
		if err := kube.Create(ctx, obj); err != nil {
			t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
		}
	}
}

func (p *platform) start(t *testing.T, logDir, name string, args ...string) {
	t.Helper()
	f, err := os.Create(filepath.Join(logDir, name+".log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(p.bin, args...)
	cmd.Stdout, cmd.Stderr, cmd.Env = f, f, p.env
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.procs[name] = cmd.Process.Pid
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		f.Close()
	})
}

// terminateOpen ends any of this run's workflows still open, so an aborted run leaves
// nothing behind in a shared Temporal namespace.
func (p *platform) terminateOpen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	ids, err := p.list(ctx, p.running(""))
	if err != nil {
		t.Errorf("list open workflows to terminate: %v", err)
	}
	for _, id := range ids {
		if err := p.tc.TerminateWorkflow(ctx, id, "", "load run over"); err != nil {
			t.Logf("terminate %s: %v", id, err)
		}
	}
}

// running is the visibility query for this run's open workflows, narrowed by extra.
func (p *platform) running(extra string) string {
	q := fmt.Sprintf("ExecutionStatus = 'Running' AND (WorkflowId STARTS_WITH 'evt/%[1]s/' OR WorkflowId STARTS_WITH 'run/%[1]s/')", p.ns)
	if extra != "" {
		q += " AND " + extra
	}
	return q
}

func (p *platform) count(ctx context.Context, query string) (int64, error) {
	resp, err := p.tc.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: query})
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}

func (p *platform) list(ctx context.Context, query string) ([]string, error) {
	var ids []string
	req := &workflowservice.ListWorkflowExecutionsRequest{Query: query, PageSize: 1000}
	for {
		resp, err := p.tc.ListWorkflow(ctx, req)
		if err != nil {
			return ids, err
		}
		for _, e := range resp.Executions {
			ids = append(ids, e.Execution.WorkflowId)
		}
		if req.NextPageToken = resp.NextPageToken; len(req.NextPageToken) == 0 {
			return ids, nil
		}
	}
}

// waitCount polls query until it counts want, and returns how long that took.
func (p *platform) waitCount(ctx context.Context, query string, want int64, limit time.Duration) (time.Duration, error) {
	start := time.Now()
	var last int64
	for time.Since(start) < limit {
		n, err := p.count(ctx, query)
		if err == nil && n == want {
			return time.Since(start), nil
		}
		last = n
		time.Sleep(250 * time.Millisecond)
	}
	return time.Since(start), fmt.Errorf("%s: %d after %s, want %d", query, last, limit, want)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func waitOK(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	var last string
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err != nil {
			last = err.Error()
		} else {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			last = fmt.Sprintf("%s %s", resp.Status, body)
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("%s did not answer 200 within a minute, and last answered: %s", url, last)
}

type usage struct {
	cpu time.Duration
	rss int64
}

// sample reads CPU time and RSS from ps for this process, its children (the server,
// worker, etcd and kube-apiserver), and Temporal when its PID is known. ps is on every
// machine the harness runs on, where per-process counters otherwise differ by OS.
func (p *platform) sample(t *testing.T, temporalPID int) map[string]usage {
	t.Helper()
	got, err := p.ps(temporalPID)
	if err != nil {
		t.Logf("a sample failed, so CPU and RSS may be missing: %v", err)
	}
	return got
}

func (p *platform) ps(temporalPID int) (map[string]usage, error) {
	out, err := exec.Command("ps", "-A", "-o", "pid=,ppid=,time=,rss=,comm=").Output()
	if err != nil {
		return nil, fmt.Errorf("ps: %w", err)
	}
	names := map[int]string{os.Getpid(): "harness"}
	for name, pid := range p.procs {
		names[pid] = name
	}
	if temporalPID != 0 {
		names[temporalPID] = "temporal"
	}
	got := map[string]usage{}
	for line := range strings.Lines(string(out)) {
		f := strings.Fields(line)
		if len(f) < 5 {
			continue
		}
		pid, _ := strconv.Atoi(f[0])
		ppid, _ := strconv.Atoi(f[1])
		name, ok := names[pid]
		if !ok && ppid == os.Getpid() {
			name = filepath.Base(strings.Join(f[4:], " "))
			ok = name != "ps"
		}
		if !ok {
			continue
		}
		rss, _ := strconv.ParseInt(f[3], 10, 64)
		got[name] = usage{cpu: parseCPUTime(f[2]), rss: rss * 1024}
	}
	return got, nil
}

// memory reads a binary's RSS from ps and its Go heap in use from its /metrics. macOS
// compresses and swaps the pages of an idle process under memory pressure, which makes RSS
// drop, so the heap is the figure that compares across machines.
func (p *platform) memory(t *testing.T, cfg config, name string) memory {
	t.Helper()
	heap, err := p.heap(name)
	if err != nil {
		t.Logf("%s metrics: %v", name, err)
	}
	return memory{RSSMB: mb(p.sample(t, cfg.TemporalPID)[name].rss), HeapMB: heap}
}

var metricsClient = &http.Client{Timeout: 5 * time.Second}

// heap is a binary's Go heap in use, from its /metrics.
func (p *platform) heap(name string) (float64, error) {
	resp, err := metricsClient.Get("http://" + p.metrics[name] + "/metrics")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("%s /metrics: %s", name, resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(body)) {
		if v, ok := strings.CutPrefix(line, "go_memstats_heap_inuse_bytes "); ok {
			bytes, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				return 0, fmt.Errorf("%s go_memstats_heap_inuse_bytes: %w", name, err)
			}
			return mb(int64(bytes)), nil
		}
	}
	return 0, fmt.Errorf("%s /metrics has no go_memstats_heap_inuse_bytes", name)
}

// parseCPUTime reads ps's time column: [DD-][HH:]MM:SS[.ss]. macOS prints hundredths,
// Linux whole seconds.
func parseCPUTime(s string) time.Duration {
	var total float64
	if days, rest, ok := strings.Cut(s, "-"); ok {
		d, _ := strconv.ParseFloat(days, 64)
		total, s = d*24*3600, rest
	}
	var part float64
	for field := range strings.SplitSeq(s, ":") {
		v, _ := strconv.ParseFloat(field, 64)
		part = part*60 + v
	}
	return time.Duration((total + part) * float64(time.Second))
}
