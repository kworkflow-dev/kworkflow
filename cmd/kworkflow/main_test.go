package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// testNamespace is this package's Temporal namespace. Its tests run workers on the product's
// task queue, which a worker from another package would also poll in a shared namespace.
var testNamespace = cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow-test-cmd")

func TestLargeOutputStaysOutOfHistory(t *testing.T) {
	reply := strings.Repeat("x", 1<<20)
	c, tc, run, _ := startRun(t, fakea2a.Stage{State: string(kagent.StateCompleted), Text: reply})
	var res engine.RunResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if text, _ := res.Output["text"].(string); text != reply {
		t.Fatalf("output is %d bytes, want the %d byte reply", len(text), len(reply))
	}

	// The run and its agent step's child workflow both carry the reply.
	parent := storedHistory(t, tc, c.namespace, &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
	var child *common.WorkflowExecution
	for _, e := range parent.Events {
		if started := e.GetChildWorkflowExecutionStartedEventAttributes(); started != nil {
			child = started.WorkflowExecution
		}
	}
	if child == nil {
		t.Fatal("the run started no agent step")
	}
	storedHistory(t, tc, c.namespace, child)
	result := parent.Events[len(parent.Events)-1].GetWorkflowExecutionCompletedEventAttributes().GetResult()
	t.Logf("the run's result is %d bytes in history", proto.Size(result))
	if proto.Size(result) > 1<<10 {
		t.Errorf("the run's result is %d bytes in history, want a reference", proto.Size(result))
	}
}

// With external storage, the bucket holds a reply too large for history, and the run goes on.
func TestAnOversizedReplyGoesToTheBucket(t *testing.T) {
	c, tc, run, _ := startRun(t, fakea2a.Stage{State: string(kagent.StateCompleted), Text: strings.Repeat("x", 3<<20)}, func(def *ir.Definition) {
		def.Output = map[string]string{"bytes": "${{ size(steps.a.output.text) }}"}
	})
	var res engine.RunResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if n := res.Output["bytes"]; n != float64(3<<20) {
		t.Errorf("the reply has %v bytes, want 3 MiB", n)
	}
	storedHistory(t, tc, c.namespace, &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
}

// The SDK sends no local activity's result over 2 MiB, even one that the bucket would hold, so
// without the engine's limit the run would never end.
func TestAValueOverTheLimitFailsTheRunWithExternalStorage(t *testing.T) {
	const reply = "${{ steps.a.output.text }}"
	for kind, edit := range map[string]func(*ir.Definition){
		engine.ErrResultTooLarge: func(def *ir.Definition) { def.Output = map[string]string{"text": reply} },
		engine.ErrInputTooLarge: func(def *ir.Definition) {
			next := def.Steps[0]
			next.Name, next.Agent = "b", &ir.AgentStep{Agent: "agent", Message: reply}
			def.Steps = append(def.Steps, next)
		},
	} {
		for size, want := range map[int]string{2<<20 - 17<<10: "", 2 << 20: kind} {
			t.Run(fmt.Sprintf("%s at %d bytes", kind, size), func(t *testing.T) {
				_, _, run, _ := startRun(t, fakea2a.Stage{State: string(kagent.StateCompleted), Text: strings.Repeat("x", size)}, edit)
				if err := run.Get(t.Context(), nil); engine.ErrorType(err) != want {
					t.Errorf("the run ended with %v, want type %q", err, want)
				}
			})
		}
	}
}

// The engine counts a stored message as 1 KiB when it bounds a request and the history.
func TestAStoredMessageIsAReferenceInHistory(t *testing.T) {
	c, tc, run, _ := startRun(t, fakea2a.Stage{State: string(kagent.StateCompleted), Text: "ok"}, func(def *ir.Definition) {
		def.Steps[0].Agent.Message = strings.Repeat("x", engine.MaxReplyBytes)
	})
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	h := storedHistory(t, tc, c.namespace, &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
	n := 0
	for _, e := range h.Events {
		if e.GetMarkerRecordedEventAttributes() == nil && e.GetStartChildWorkflowExecutionInitiatedEventAttributes() == nil {
			continue
		}
		n++
		if size := proto.Size(e); size > 1<<10 {
			t.Errorf("%s has %d bytes, want a reference", e.EventType, size)
		}
	}
	if n < 2 {
		t.Errorf("the history has %d renders and starts, want both", n)
	}
}

// The bucket holds no title of 100 KB, so 50 approvals send 15 MB.
func TestApprovalsBelowTheThresholdFitInARequest(t *testing.T) {
	const n = 50
	_, tc, run, _ := startRun(t, fakea2a.Stage{}, func(def *ir.Definition) {
		def.Output = nil
		def.Steps = []ir.Step{{Name: "each", Kind: ir.KindForEach, MaxAttempts: 1, Timeout: time.Hour, ForEach: &ir.ForEachStep{
			Items: "${{ [" + strings.Repeat("0,", n-1) + "0] }}", Concurrency: n,
			Steps: []ir.Step{{
				Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
				Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: strings.Repeat("x", 100<<10)},
			}},
		}}}
	})
	t.Cleanup(func() { terminateTree(tc, run.GetID()) })
	require.Eventually(t, func() bool {
		d, err := tc.DescribeWorkflow(t.Context(), run.GetID(), "")
		return err == nil && len(d.RawResponse.PendingChildren) == n
	}, testutil.Scale(30*time.Second), 100*time.Millisecond, "every approval waits")
}

// A threshold over the reply cap would keep a payload in history that the engine, with
// storage on, no longer checks.
func TestExternalStorageThresholdIsAtMostTheReplyCap(t *testing.T) {
	t.Setenv("EXTERNAL_STORAGE_BUCKET", "payloads")
	t.Setenv("AWS_REGION", "us-east-1")
	for threshold, want := range map[int]bool{engine.MaxReplyBytes: true, engine.MaxReplyBytes + 1: false} {
		t.Setenv("EXTERNAL_STORAGE_THRESHOLD", strconv.Itoa(threshold))
		var c commonFlags
		fs := flag.NewFlagSet("test", flag.PanicOnError)
		c.register(fs)
		if err := parse(fs, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := c.temporal(t.Context(), slog.New(slog.DiscardHandler)); (err == nil) != want {
			t.Errorf("threshold %d: error = %v, want accepted %t", threshold, err, want)
		}
	}
}

// A task's memo over the threshold is stored too, and the inbox still lists the task.
func TestLargeTaskStaysInTheInbox(t *testing.T) {
	question := strings.Repeat("?", 300<<10)
	_, tc, run, _ := startRun(t, fakea2a.Stage{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("r1", question, "yes")})
	t.Cleanup(func() { terminateTree(tc, run.GetID()) })

	mux := http.NewServeMux()
	(&inbox.Inbox{Temporal: tc, Tokens: inbox.Tokens{"alice": {User: "alice"}}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		req := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		req.Header.Set("Authorization", "Bearer alice")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var got struct{ Tasks []inbox.TaskItem }
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("%v: %s", err, rec.Body)
		}
		for _, task := range got.Tasks {
			if strings.HasPrefix(task.ID, run.GetID()) {
				if len(task.Questions) != 1 || task.Questions[0].Question != question {
					t.Errorf("listed questions %d, want the %d byte question", len(task.Questions), len(question))
				}
				return
			}
		}
	}
	t.Fatal("the task never reached the inbox")
}

// With a key ring, neither history nor the bucket holds the prompt or the reply, and the
// run still reads its own payloads.
func TestPayloadsAreEncrypted(t *testing.T) {
	keys := t.TempDir()
	for name, content := range map[string]string{"current": "k1", "k1": base64.StdEncoding.EncodeToString(make([]byte, 32))} {
		if err := os.WriteFile(filepath.Join(keys, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PAYLOAD_KEYS_DIR", keys)
	const marker = "the reply only the run may read"
	reply := strings.Repeat(marker+" ", 300<<10/len(marker))
	c, tc, run, bucket := startRun(t, fakea2a.Stage{State: string(kagent.StateCompleted), Text: reply})
	var res engine.RunResult
	if err := run.Get(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
	if text, _ := res.Output["text"].(string); text != reply {
		t.Fatalf("output is %d bytes, want the %d byte reply", len(text), len(reply))
	}

	parent := storedHistory(t, tc, c.namespace, &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
	stored := [][]byte{}
	for _, e := range parent.Events {
		if started := e.GetChildWorkflowExecutionStartedEventAttributes(); started != nil {
			stored = append(stored, mustMarshal(t, storedHistory(t, tc, c.namespace, started.WorkflowExecution)))
		}
	}
	stored = append(stored, mustMarshal(t, parent))
	objects, err := bucket.ListBucket("payloads", nil, gofakes3.ListBucketPage{})
	if err != nil || len(objects.Contents) == 0 {
		t.Fatalf("the bucket holds %v, %v; want the stored reply", objects, err)
	}
	for _, o := range objects.Contents {
		obj, err := bucket.GetObject("payloads", o.Key, nil)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(obj.Contents)
		if err != nil {
			t.Fatal(err)
		}
		stored = append(stored, data)
	}
	for i, data := range stored {
		for _, plain := range []string{prompt, marker} {
			if bytes.Contains(data, []byte(plain)) {
				t.Errorf("stored item %d of %d holds %q in plaintext", i, len(stored), plain)
			}
		}
	}
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// terminateTree ends a run and its steps and human tasks. Closing the parent only asks
// them to cancel, which needs a worker, and none is left. An open human task would stay
// on the server and count as overdue to the next test that counts them.
func terminateTree(tc client.Client, id string) {
	ctx := context.Background()
	open, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: "ExecutionStatus = 'Running' AND WorkflowId STARTS_WITH '" + id + "'"})
	if err != nil {
		return
	}
	for _, e := range open.Executions {
		_ = tc.TerminateWorkflow(ctx, e.Execution.WorkflowId, "", "test over")
	}
}

func TestTheWorkersOfTestsGetTheProductsLimit(t *testing.T) {
	require.Equal(t, deadlockTimeout, testutil.DeadlockTimeout)
}

const prompt = "summarise the incident for the on-call channel"

// startRun runs one agent step whose agent reaches stage, on a client from bucketClient.
func startRun(t *testing.T, stage fakea2a.Stage, edits ...func(*ir.Definition)) (commonFlags, client.Client, client.WorkflowRun, *s3mem.Backend) {
	t.Helper()
	c, tc, bucket := bucketClient(t)

	fake := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{stage} })
	t.Cleanup(fake.Close)
	// Its own queue, so a worker sharing the server never takes these tasks.
	queue := "external-storage-" + uuid.NewString()
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}, ExternalStorage: c.bucket != ""}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "wf", Digest: "sha256:test", Output: map[string]string{"text": "${{ steps.a.output.text }}"}, Steps: []ir.Step{{
		Name: "a", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Minute,
		Agent: &ir.AgentStep{Agent: "agent", Message: prompt, Policy: &ir.Policy{Users: []string{"alice"}}},
	}}}
	for _, edit := range edits {
		edit(&def)
	}
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	if err != nil {
		t.Fatal(err)
	}
	return c, tc, run, bucket
}

// bucketClient is a Temporal client configured the way a deployment is, by environment, with an
// in-memory S3 as its external storage.
func bucketClient(t *testing.T) (commonFlags, client.Client, *s3mem.Backend) {
	t.Helper()
	if os.Getenv("TEMPORAL_ADDRESS") == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	bucket := s3mem.New()
	if err := bucket.CreateBucket("payloads"); err != nil {
		t.Fatal(err)
	}
	s3srv := httptest.NewServer(gofakes3.New(bucket).Server())
	t.Cleanup(s3srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_S3", s3srv.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("EXTERNAL_STORAGE_BUCKET", "payloads")
	t.Setenv("EXTERNAL_STORAGE_PATH_STYLE", "true")

	var c commonFlags
	fs := flag.NewFlagSet("test", flag.PanicOnError)
	c.register(fs)
	if err := parse(fs, nil); err != nil {
		t.Fatal(err)
	}
	opts, err := c.temporal(t.Context(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tc := testutil.Temporal(t, opts)
	if err := engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), c.namespace); err != nil {
		t.Fatal(err)
	}
	return c, tc, bucket
}

// storedHistory is an execution's history as the server stores it, without the client
// resolving stored payloads.
func storedHistory(t *testing.T, tc client.Client, namespace string, exec *common.WorkflowExecution) *history.History {
	t.Helper()
	resp, err := tc.WorkflowService().GetWorkflowExecutionHistory(t.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: exec})
	if err != nil {
		t.Fatal(err)
	}
	size := proto.Size(resp.History)
	t.Logf("%s history is %d bytes", exec.WorkflowId, size)
	if size > 64<<10 {
		t.Errorf("%s history is %d bytes, want the reply stored outside it", exec.WorkflowId, size)
	}
	return resp.History
}

// connected, the readiness check of the worker and authoring processes, passes only while
// Temporal answers.
func TestReadinessFollowsTemporal(t *testing.T) {
	check := func(address string) error {
		tc, err := client.NewLazyClient(client.Options{HostPort: address})
		if err != nil {
			t.Fatal(err)
		}
		defer tc.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		return connected(tc)(ctx)
	}
	if check("127.0.0.1:1") == nil {
		t.Error("ready with nothing answering at the Temporal address")
	}
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	if err := check(address); err != nil {
		t.Errorf("not ready with Temporal answering: %v", err)
	}
}

// The server starts and answers /healthz while the API server doesn't answer, and /readyz
// answers 503 at once until the gateway has listed the WorkflowTriggers and Workflows.
func TestServerIsReadyOnceItHasListedTheTriggers(t *testing.T) {
	tokens := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(tokens, []byte(`{"alice-token": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	signingKey, _ := inboxkey.Files(t)
	// A subprocess, because a process registers the server's metrics once.
	serve := func(t *testing.T, kubeconfig []byte) string {
		path := filepath.Join(t.TempDir(), "kubeconfig")
		if err := os.WriteFile(path, kubeconfig, 0o600); err != nil {
			t.Fatal(err)
		}
		metricsAddr := freeAddr(t)
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), "KUBECONFIG="+path, "TEMPORAL_ADDRESS=127.0.0.1:1", "OIDC_ISSUER=", "EVENT_NAMESPACES=",
			"KW_TEST_MAIN_ARGS=server --listen "+freeAddr(t)+" --metrics-addr "+metricsAddr+" --inbox-tokens "+tokens+" --response-signing-key "+signingKey+" --people-namespace kworkflow")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Signal(os.Interrupt)
			_ = cmd.Wait()
		})
		return "http://" + metricsAddr
	}
	client := &http.Client{Timeout: time.Second}
	probe := func(url string) (int, string) {
		resp, err := client.Get(url)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}

	t.Run("API server not answering", func(t *testing.T) {
		silent, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var conns []net.Conn
		accepted := make(chan struct{})
		go func() {
			defer close(accepted)
			for {
				conn, err := silent.Accept()
				if err != nil {
					return
				}
				conns = append(conns, conn)
			}
		}()
		t.Cleanup(func() {
			_ = silent.Close()
			<-accepted
			for _, conn := range conns {
				_ = conn.Close()
			}
		})
		url := serve(t, []byte(`{"apiVersion":"v1","kind":"Config","clusters":[{"name":"x","cluster":{"server":"http://`+silent.Addr().String()+`"}}],"contexts":[{"name":"x","context":{"cluster":"x","user":"x"}}],"current-context":"x","users":[{"name":"x","user":{}}]}`))
		deadline := time.Now().Add(10 * time.Second)
		for code, _ := probe(url + "/healthz"); code != http.StatusOK; code, _ = probe(url + "/healthz") {
			if time.Now().After(deadline) {
				t.Fatal("/healthz never answered 200")
			}
			time.Sleep(50 * time.Millisecond)
		}
		if code, body := probe(url + "/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "WorkflowTriggers") {
			t.Errorf("/readyz = %d %q, want 503 naming WorkflowTriggers", code, body)
		}
	})

	t.Run("API server up", func(t *testing.T) {
		env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
		url := serve(t, env.KubeConfig)
		deadline := time.Now().Add(20 * time.Second)
		for code, body := probe(url + "/readyz"); code != http.StatusOK; code, body = probe(url + "/readyz") {
			if time.Now().After(deadline) {
				t.Fatalf("/readyz = %d %q, want 200 once the triggers are listed", code, body)
			}
			time.Sleep(50 * time.Millisecond)
		}
	})
}

// freeAddr is a loopback address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// The worker posts each new human task to --notify-webhook, with the --inbox-url link.
func TestWorkerPostsNewTasksToTheNotifyWebhook(t *testing.T) {
	posts := make(chan map[string]string, 10)
	hook := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		posts <- body
	}))
	t.Cleanup(hook.Close)

	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace})
	id := "notify-" + uuid.NewString()
	t.Cleanup(func() { terminateTree(tc, id) })

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	_, keys := inboxkey.Files(t)
	go func() {
		stopped <- run(ctx, slog.New(slog.DiscardHandler), "worker",
			[]string{"--temporal-namespace", testNamespace, "--notify-webhook", hook.URL, "--inbox-url", "https://inbox.example/tasks", "--metrics-addr", "127.0.0.1:0", "--response-keys-dir", keys})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("worker: %v", err)
		}
	})

	def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "wf", Digest: "sha256:test", Steps: []ir.Step{{
		Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
		Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: "Ship?"},
	}}}
	if _, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def}); err != nil {
		t.Fatal(err)
	}
	// The worker polls the product's queue, so it can also post for a run another test in this
	// package left behind. Wait for this run's own post.
	timeout := time.After(testutil.Scale(30 * time.Second))
	for {
		select {
		case body := <-posts:
			if !strings.HasPrefix(body["task"], id) {
				continue
			}
			if !strings.Contains(body["text"], "https://inbox.example/tasks") || !strings.Contains(body["text"], "ns/wf step ok (approval)") ||
				body["kind"] != engine.KindApproval || body["namespace"] != "ns" || body["workflow"] != "wf" || body["step"] != "ok" {
				t.Errorf("notification = %v", body)
			}
			return
		case <-timeout:
			t.Fatal("the worker posted nothing for this run to the notify webhook")
		}
	}
}

// A worker that sends a token reads each agent from the Kubernetes API, and one that settles
// approvals writes through it, so with no Kubernetes config it returns an error that names
// the flag instead of exiting.
func TestWorkerWithATokenNeedsAKubernetesConfig(t *testing.T) {
	// Nothing answers here, so a check that came after the dial would fail to connect instead.
	t.Setenv("TEMPORAL_ADDRESS", "127.0.0.1:1")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "missing"))
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	_, keys := inboxkey.Files(t)
	for flag, value := range map[string]string{"--kagent-token-file": filepath.Join(t.TempDir(), "token"), "--namespace": "agents"} {
		err := run(t.Context(), slog.New(slog.DiscardHandler), "worker",
			[]string{flag, value, "--metrics-addr", "127.0.0.1:0", "--response-keys-dir", keys})
		if err == nil || !strings.Contains(err.Error(), flag) {
			t.Errorf("error = %v, want one that names %s", err, flag)
		}
	}
}

// STICKY_CACHE_SIZE reaches the SDK. The cache holds one fewer workflow than its size, so a
// size of 3 keeps two, and two parked approvals, each a run and its human task, make four.
// The SDK's default of 10000 would evict none of them.
func TestWorkerKeepsOnlyStickyCacheSizeWorkflows(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace})
	id := "sticky-" + uuid.NewString()
	t.Cleanup(func() { terminateTree(tc, id) })

	// A process of its own: the cache size is global to the process, read when its first
	// worker starts.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	metricsAddr := l.Addr().String()
	l.Close()
	cmd := exec.Command(os.Args[0])
	_, keys := inboxkey.Files(t)
	cmd.Env = append(os.Environ(), "KW_TEST_MAIN_ARGS=worker --temporal-namespace "+testNamespace+" --metrics-addr "+metricsAddr,
		"STICKY_CACHE_SIZE=3", "RESPONSE_KEYS_DIR="+keys)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		<-exited
	})

	def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "wf", Digest: "sha256:test", Steps: []ir.Step{{
		Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
		Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: "Ship?"},
	}}}
	for i := range 2 {
		opts := client.StartWorkflowOptions{ID: fmt.Sprintf("%s-%d", id, i), TaskQueue: engine.TaskQueue}
		if _, err := tc.ExecuteWorkflow(t.Context(), opts, engine.RunWorkflowName, engine.RunInput{Definition: def}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.After(testutil.Scale(30 * time.Second))
	for scrape("http://"+metricsAddr+"/metrics", "temporal_sticky_cache_forced_eviction_total") == 0 {
		select {
		case <-exited:
			t.Fatalf("the worker exited (%v):\n%s", exitErr, output.String())
		case <-deadline:
			t.Fatal("the worker evicted no open workflow from a sticky cache of 3")
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// scrape returns the sum of every sample of metric at url, or 0 when url doesn't answer.
func scrape(url, metric string) float64 {
	resp, err := http.Get(url)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var sum float64
	for line := range strings.Lines(string(body)) {
		if !strings.HasPrefix(line, metric) {
			continue
		}
		fields := strings.Fields(line)
		if v, err := strconv.ParseFloat(fields[len(fields)-1], 64); err == nil {
			sum += v
		}
	}
	return sum
}
