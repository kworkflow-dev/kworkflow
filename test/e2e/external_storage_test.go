//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/aws/s3driver"
	"go.temporal.io/sdk/contrib/aws/s3driver/awssdkv2"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"

	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/inbox"
	"github.com/jayaras/kagent-workflows/internal/ir"
	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

// TestLargePayloadsStayOutOfHistory runs the worker and the server as built binaries, with
// External Storage set by environment as in a deployment, against real Temporal and an
// S3-compatible MinIO. The test reads the history the way the server stores it. It runs in
// a namespace of its own, because the binaries' task queue has a fixed name.
func TestLargePayloadsStayOutOfHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	// The namespace's name is unique, so the bucket takes it too.
	ns, _ := temporalNamespace(t, ctx, "kw-e2e-storage-")
	bucket := ns

	// The test's own client and the binaries read the same variables.
	t.Setenv("AWS_ENDPOINT_URL_S3", env("KW_E2E_S3_ENDPOINT", "http://localhost:9000"))
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", env("KW_E2E_S3_USER", "minioadmin"))
	t.Setenv("AWS_SECRET_ACCESS_KEY", env("KW_E2E_S3_PASSWORD", "minioadmin"))
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s3c := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true })
	if _, err := s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &bucket}); err != nil {
		t.Fatalf("create bucket on %s: %v", os.Getenv("AWS_ENDPOINT_URL_S3"), err)
	}

	driver, err := s3driver.NewDriver(s3driver.Options{Client: awssdkv2.NewClient(s3c), Bucket: s3driver.StaticBucket(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	tc, err := client.Dial(client.Options{HostPort: temporalAddr, Namespace: ns,
		ExternalStorage: converter.ExternalStorage{Drivers: []converter.StorageDriver{driver}, PayloadSizeThreshold: 256 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tc.Close)

	reply := strings.Repeat("x", 1<<20)
	question := strings.Repeat("?", 300<<10)
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.Contains(text, "ask") {
			return []fakea2a.Stage{{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("r1", question, "yes")}}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: reply}}
	}

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := t.ArtifactDir()
	storage := []string{"TEMPORAL_NAMESPACE=" + ns, "EXTERNAL_STORAGE_BUCKET=" + bucket, "EXTERNAL_STORAGE_PATH_STYLE=true", "KUBECONFIG=" + noCluster(t)}
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "worker.log"), env: storage,
		args: []string{"--kagent-url", fake.URL}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "server.log"), env: storage,
		args: []string{"--inbox-tokens", tokensFile}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	// The worker is ready once it has registered the search attributes.
	worker.addr("metrics")
	serverURL := "http://" + server.addr("http")

	start := func(message string) client.WorkflowRun {
		t.Helper()
		def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "wf", Digest: "sha256:storage", Steps: []ir.Step{{
			Name: "a", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Minute,
			Agent: &ir.AgentStep{Agent: "agent", Message: message, Policy: &ir.Policy{Users: []string{"alice"}}},
		}}}
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: message, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}

	t.Run("a 1 MB reply is stored outside history", func(t *testing.T) {
		run := start("reply")
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		if text, _ := res.Steps["a"].Output["text"].(string); text != reply {
			t.Fatalf("output is %d bytes, want the %d byte reply", len(text), len(reply))
		}

		// The run and its agent step's child workflow both carry the reply.
		parent := storedHistory(t, ctx, tc, ns, &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
		var child *common.WorkflowExecution
		for _, e := range parent.Events {
			if started := e.GetChildWorkflowExecutionStartedEventAttributes(); started != nil {
				child = started.WorkflowExecution
			}
		}
		if child == nil {
			t.Fatal("the run started no agent step")
		}
		storedHistory(t, ctx, tc, ns, child)

		objects, err := s3c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket})
		if err != nil {
			t.Fatal(err)
		}
		var largest int64
		for _, o := range objects.Contents {
			largest = max(largest, *o.Size)
		}
		if largest < int64(len(reply)) {
			t.Errorf("the bucket's largest object is %d bytes, want the %d byte reply", largest, len(reply))
		}
	})

	t.Run("the server lists a task whose memo is stored", func(t *testing.T) {
		run := start("ask")
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
		var tasks []inbox.TaskItem
		waitFor(t, 30*time.Second, "the task to reach the inbox", func() bool {
			req, _ := http.NewRequest(http.MethodGet, serverURL+"/v1/tasks", nil)
			req.Header.Set("Authorization", "Bearer "+aliceToken)
			status, body := do(t, req)
			var got struct{ Tasks []inbox.TaskItem }
			if status != http.StatusOK || json.Unmarshal([]byte(body), &got) != nil {
				t.Fatalf("list tasks: %d %.200s", status, body)
			}
			tasks = nil
			for _, task := range got.Tasks {
				if strings.HasPrefix(task.ID, run.GetID()) {
					tasks = append(tasks, task)
				}
			}
			return len(tasks) == 1
		})
		if q := tasks[0].Questions; len(q) != 1 || q[0].Question != question {
			t.Errorf("listed questions %+v, want the %d byte question", q, len(question))
		}
	})
}

// storedHistory is an execution's history as the server stores it, without the client
// resolving stored payloads. No event may carry more than a reference.
func storedHistory(t *testing.T, ctx context.Context, tc client.Client, namespace string, exec *common.WorkflowExecution) *history.History {
	t.Helper()
	resp, err := tc.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: exec})
	if err != nil {
		t.Fatal(err)
	}
	var largest int
	for _, e := range resp.History.Events {
		largest = max(largest, proto.Size(e))
	}
	t.Logf("%s: %d events, the largest %d bytes", exec.WorkflowId, len(resp.History.Events), largest)
	if largest > 16<<10 {
		t.Errorf("%s has an event of %d bytes, want the reply stored outside history", exec.WorkflowId, largest)
	}
	return resp.History
}
