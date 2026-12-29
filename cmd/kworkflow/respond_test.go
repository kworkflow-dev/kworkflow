package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// Anyone Temporal accepts can send the respond update. The worker decides a task only on
// a response the server signed, so a forged one is refused and the inbox's still counts.
func TestOnlyTheServersSignedResponsesDecideATask(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace})
	id := "signed-" + uuid.NewString()
	t.Cleanup(func() { terminateTree(tc, id) })

	// The inbox lets nobody in until the server has listed the Person records.
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	dir := t.TempDir()
	tokens := filepath.Join(dir, "tokens.json")
	kubeconfig := filepath.Join(dir, "kubeconfig")
	for file, content := range map[string]string{
		tokens:     `{"alice-token": {"user": "alice"}}`,
		kubeconfig: string(env.KubeConfig),
	} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("KUBECONFIG", kubeconfig)
	signingKey, keys := inboxkey.Files(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := l.Addr().String()
	l.Close()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 2)
	go func() {
		stopped <- run(ctx, slog.New(slog.DiscardHandler), "worker", []string{"--temporal-namespace", testNamespace, "--metrics-addr", "127.0.0.1:0", "--response-keys-dir", keys})
	}()
	go func() {
		stopped <- run(ctx, slog.New(slog.DiscardHandler), "server",
			[]string{"--temporal-namespace", testNamespace, "--listen", listen, "--metrics-addr", "127.0.0.1:0", "--inbox-tokens", tokens, "--response-signing-key", signingKey, "--people-namespace", "kworkflow"})
	}()
	t.Cleanup(func() {
		cancel()
		for range 2 {
			if err := <-stopped; err != nil {
				t.Errorf("stopped: %v", err)
			}
		}
	})

	task, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.HumanTaskWorkflowName,
		engine.TaskInput{Namespace: "ns", Workflow: "wf", Step: "s", Kind: engine.KindApproval, Title: "Ship?", Policy: ir.Policy{Users: []string{"alice"}}})
	if err != nil {
		t.Fatal(err)
	}
	taskRun := workflow.Execution{ID: id, RunID: task.GetRunID()}
	other := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{9}, ed25519.SeedSize))
	alice := engine.Response{Responder: "alice", Approved: true, At: time.Now()}
	for name, forged := range map[string]engine.Response{
		"unsigned":              alice,
		"signed with a new key": engine.SignResponse(other, taskRun, alice),
	} {
		h, err := tc.UpdateWorkflow(t.Context(), client.UpdateWorkflowOptions{
			WorkflowID: id, UpdateName: engine.RespondUpdate, WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{forged},
		})
		if err == nil {
			err = h.Get(t.Context(), nil)
		}
		if app, ok := errors.AsType[*temporal.ApplicationError](err); !ok || app.Type() != engine.ErrUnsigned {
			t.Errorf("%s response: %v, want %s", name, err, engine.ErrUnsigned)
		}
	}

	var resp *http.Response
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+listen+"/v1/tasks/respond", bytes.NewReader([]byte(`{"id":"`+id+`","approved":true}`)))
		req.Header.Set("Authorization", "Bearer alice-token")
		resp, err = http.DefaultClient.Do(req)
		// The inbox answers 503 until the server has listed the Person records.
		if err == nil && resp.StatusCode != http.StatusServiceUnavailable || time.Now().After(deadline) {
			break
		}
		if err == nil {
			_ = resp.Body.Close()
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var d engine.Decision
	if err := json.NewDecoder(resp.Body).Decode(&d); err != nil || resp.StatusCode != http.StatusOK || d.Responder != "alice" || !d.Approved {
		t.Fatalf("inbox answered %d with %+v (%v), want alice's approval", resp.StatusCode, d, err)
	}
	if err := task.Get(t.Context(), &d); err != nil || d.Responder != "alice" {
		t.Errorf("task decided %+v (%v), want by alice through the inbox", d, err)
	}
}
