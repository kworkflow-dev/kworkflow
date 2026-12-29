//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestPayloadsAreEncryptedAcrossTheBinaries runs the worker and the server as built binaries
// that share one key ring, as the chart mounts it. Temporal holds only ciphertext, yet alice
// reads the agent's question in the inbox, her answer reaches the agent, and the codec
// endpoint decrypts a stored payload for the people --codec-access lists and no one else.
// It runs in a Temporal namespace of its own.
func TestPayloadsAreEncryptedAcrossTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	ns, stored := temporalNamespace(t, "kw-e2e-encryption-")

	keys, key := t.TempDir(), make([]byte, 32)
	rand.Read(key)
	for name, content := range map[string]string{"k1": base64.StdEncoding.EncodeToString(key), "current": "k1"} {
		if err := os.WriteFile(filepath.Join(keys, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	codec, err := encryption.Load(keys, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tc := testutil.Temporal(t, client.Options{HostPort: temporalAddr, Namespace: ns,
		DataConverter: converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)})

	const (
		prompt   = "the prompt only the run may read"
		question = "the question only alice may read"
		choice   = "the answer only the agent may read"
		reply    = "the reply only the run may read"
	)
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{
			{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("r1", question, choice)},
			{State: string(kagent.StateCompleted), Text: reply},
		}
	})
	t.Cleanup(fake.Close)
	issuer, sign := oidcIssuer(t)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}, "`+bobToken+`": {"user": "bob"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ring := []string{"TEMPORAL_NAMESPACE=" + ns, "PAYLOAD_KEYS_DIR=" + keys}
	// The inbox lets nobody in until the server has listed the Person records.
	_, kubeconfig := testCluster(t)
	worker, server := startPair(t, bin, "encryption",
		procSpec{ring, []string{"--kagent-url", fake.URL}},
		procSpec{append(ring, "KUBECONFIG="+kubeconfig),
			[]string{"--inbox-tokens", tokensFile, "--oidc-issuer", issuer, "--oidc-client-id", "inbox", "--codec-access", "users=alice,groups=oidc:sre"}})
	worker.addr("metrics")
	serverURL := "http://" + server.addr("http")

	def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "encrypted", Digest: "sha256:encrypted", Output: map[string]string{"text": "${{ steps.a.output.text }}"}, Result: &ir.Result{Text: "${{ steps.a.output.text }}"}, Steps: []ir.Step{{
		Name: "a", Report: "${{ steps.a.output.text }}", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Minute,
		Agent: &ir.AgentStep{Agent: "agent", Message: prompt, Policy: &ir.Policy{Users: []string{"alice"}}},
	}}}
	run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/ns/encrypted", TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	if err != nil {
		t.Fatal(err)
	}

	alice := inboxClient{t, serverURL, aliceToken}
	task := alice.WaitFor(engine.KindQuestion, def.Name)
	if len(task.Questions) != 1 || task.Questions[0].Question != question {
		t.Fatalf("the inbox shows questions %+v, want %q", task.Questions, question)
	}
	if status, body := alice.Respond(task.ID, map[string]any{"answers": [][]string{{choice}}}); status != http.StatusOK {
		t.Fatalf("answer: %d %s", status, body)
	}
	var res engine.RunResult
	if err := run.Get(ctx, &res); err != nil {
		t.Fatal(err)
	}
	if text, _ := res.Output["text"].(string); text != reply {
		t.Errorf("the run's output is %q, want the agent's reply", text)
	}
	if v, _ := alice.Run(run.GetID()); len(v.Steps) != 1 || v.Steps[0].Report != reply || v.Result == nil || v.Result.Text != reply {
		t.Errorf("the inbox shows the steps %+v and the result %+v, want both to say the reply", v.Steps, v.Result)
	}
	if answers := fake.Answers(); len(answers) != 1 || !strings.Contains(fmt.Sprint(answers[0].Payload["answers"]), choice) {
		t.Errorf("kagent got answers %+v, want alice's", answers)
	}

	t.Run("Temporal stores no plaintext", func(t *testing.T) {
		var list *workflowservice.ListWorkflowExecutionsResponse
		waitFor(t, 30*time.Second, "the run, its agent step and the question to be listed", func() bool {
			list, err = stored.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns})
			return err == nil && len(list.Executions) >= 3
		})
		for _, exec := range list.Executions {
			id := exec.Execution.WorkflowId
			iter := stored.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for iter.HasNext() {
				event, err := iter.Next()
				if err != nil {
					t.Fatal(err)
				}
				data, err := proto.Marshal(event)
				if err != nil {
					t.Fatal(err)
				}
				for _, plain := range []string{prompt, question, choice, reply} {
					if bytes.Contains(data, []byte(plain)) {
						t.Errorf("%s stores %q in plaintext in its %s event", id, plain, event.EventType)
					}
				}
			}
		}
	})

	t.Run("the codec endpoint decrypts only for the people it lists", func(t *testing.T) {
		first, err := stored.GetWorkflowHistory(ctx, run.GetID(), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
		if err != nil {
			t.Fatal(err)
		}
		body, err := protojson.Marshal(first.GetWorkflowExecutionStartedEventAttributes().GetInput())
		if err != nil {
			t.Fatal(err)
		}
		decode := func(headers ...string) (int, string) {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, serverURL+"/codec/decode", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			for i := 0; i < len(headers); i += 2 {
				req.Header.Set(headers[i], headers[i+1])
			}
			return do(t, req)
		}
		// Temporal's UI sends its access token in Authorization and the ID token in
		// Authorization-Extras.
		for who, headers := range map[string][]string{
			"alice, listed by name": {"Authorization", "Bearer " + aliceToken},
			"carol, in a listed group through OIDC": {"Authorization", "Bearer an-access-token",
				"Authorization-Extras", sign("carol@example.com", "sre", true)},
		} {
			status, resp := decode(headers...)
			var payloads common.Payloads
			if status != http.StatusOK || protojson.Unmarshal([]byte(resp), &payloads) != nil {
				t.Errorf("%s: %d %s", who, status, resp)
				continue
			}
			var in engine.RunInput
			if err := converter.GetDefaultDataConverter().FromPayloads(&payloads, &in); err != nil || in.Definition.Steps[0].Agent.Message != prompt {
				t.Errorf("%s decoded %+v (%v), want the run's input", who, in, err)
			}
		}
		if status, resp := decode("Authorization", "Bearer "+bobToken); status != http.StatusForbidden {
			t.Errorf("bob, who isn't listed: %d %s, want 403", status, resp)
		}
		if status, resp := decode(); status != http.StatusUnauthorized {
			t.Errorf("no one: %d %s, want 401", status, resp)
		}
	})
}
