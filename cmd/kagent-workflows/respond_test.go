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

	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/ir"
	"github.com/jayaras/kagent-workflows/test/inboxkey"
)

// Anyone Temporal accepts can send the respond update. The worker decides a task only on
// a response the server signed, so a forged one is refused and the inbox's still counts.
func TestOnlyTheServersSignedResponsesDecideATask(t *testing.T) {
	address := os.Getenv("TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	tc, err := client.Dial(client.Options{HostPort: address, Namespace: "kagent-workflows"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tc.Close)
	id := "signed-" + uuid.NewString()
	t.Cleanup(func() { terminateTree(tc, id) })

	dir := t.TempDir()
	tokens := filepath.Join(dir, "tokens.json")
	kubeconfig := filepath.Join(dir, "kubeconfig")
	for file, content := range map[string]string{
		tokens:     `{"alice-token": {"user": "alice"}}`,
		kubeconfig: `{"apiVersion":"v1","kind":"Config","clusters":[{"name":"x","cluster":{"server":"http://127.0.0.1:1"}}],"contexts":[{"name":"x","context":{"cluster":"x","user":"x"}}],"current-context":"x","users":[{"name":"x","user":{}}]}`,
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
		stopped <- run(ctx, slog.New(slog.DiscardHandler), "worker", []string{"--metrics-addr", "127.0.0.1:0", "--response-keys-dir", keys})
	}()
	go func() {
		stopped <- run(ctx, slog.New(slog.DiscardHandler), "server",
			[]string{"--listen", listen, "--metrics-addr", "127.0.0.1:0", "--inbox-tokens", tokens, "--response-signing-key", signingKey})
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
		if resp, err = http.DefaultClient.Do(req); err == nil || time.Now().After(deadline) {
			break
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
