package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// pushBody is a GitHub push event of about size bytes, in commits of 4 KiB. With small
// commits, decoding under the race detector can outlast the gateway's 8 seconds.
func pushBody(size int) string {
	commit := `{"id":"0123456789abcdef0123456789abcdef01234567","message":"` + strings.Repeat("x", 4<<10) + `"}`
	return `{"ref":"refs/heads/main","commits":[` + strings.Repeat(commit+",", size/(len(commit)+1)-1) + commit + `]}`
}

// A webhook event over Temporal's 2 MiB payload limit starts its run with external storage.
// Without it, the sender gets a 503.
func TestALargeEventStartsItsRunWithExternalStorage(t *testing.T) {
	for name, tc := range map[string]struct {
		stored bool
		want   int
	}{
		"with external storage": {true, http.StatusAccepted},
		"in history":            {false, http.StatusServiceUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			if os.Getenv("TEMPORAL_ADDRESS") == "" {
				t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
			}
			// The gateway starts on the product's task queue.
			namespace := testNamespace + "-large-event"
			t.Setenv("TEMPORAL_NAMESPACE", namespace)
			var temporal client.Client
			if tc.stored {
				_, temporal, _ = bucketClient(t)
			} else {
				temporal = testutil.Temporal(t, client.Options{Namespace: namespace, DataConverter: engine.DataConverter()})
			}
			agent := fakea2a.New(func(int) []fakea2a.Stage {
				return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "ok"}}
			})
			t.Cleanup(agent.Close)
			w := worker.New(temporal, engine.TaskQueue, worker.Options{DeadlockDetectionTimeout: 5 * time.Second})
			engine.Register(w, &engine.Activities{Temporal: temporal, Kagent: &kagent.Client{BaseURL: agent.URL}, ExternalStorage: tc.stored}, inboxkey.Keys)
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Stop)

			kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(
				&corev1.Secret{Namespace: "ns", Name: "hook", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "github"}, Data: map[string][]byte{"key": []byte("k")}},
				&v1alpha1.EventSource{Namespace: "ns", Name: "github", Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
					Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"key"}}, MaxBodyBytes: 25 << 20}}},
				&v1alpha1.Workflow{Namespace: "ns", Name: "wf", Spec: v1alpha1.WorkflowSpec{Output: map[string]string{"text": "${{ steps.a.output.text }}"}, Steps: []v1alpha1.Step{{
					Name: "a", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "agent"}, Message: "${{ event.data.ref }} got ${{ size(event.data.commits) }}"}}}}},
				&v1alpha1.WorkflowTrigger{Namespace: "ns", Name: "on-push", Spec: v1alpha1.WorkflowTriggerSpec{
					WorkflowRef: v1alpha1.LocalRef{Name: "wf"}, Sources: []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "github"}}},
					Filter: "event.data.ref == 'refs/heads/main'"}},
			).Build()
			mux := http.NewServeMux()
			(&gateway.Gateway{Kube: kube, Temporal: temporal, Logger: slog.New(slog.NewTextHandler(t.Output(), nil))}).Routes(mux)
			// A new event ID in each test run, which is the hash of the body.
			body := strings.Replace(pushBody(5<<20), "{", `{"at":"`+time.Now().String()+`",`, 1)
			mac := hmac.New(sha256.New, []byte("k"))
			mac.Write([]byte(body))
			r := httptest.NewRequest(http.MethodPost, "/hooks/ns/github", strings.NewReader(body))
			r.Header.Set("X-GitHub-Event", "push")
			r.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, r)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, body = %s, want %d", rec.Code, rec.Body, tc.want)
			}
			if tc.want != http.StatusAccepted {
				return
			}
			var accepted gateway.Result
			if err := json.Unmarshal(rec.Body.Bytes(), &accepted); err != nil {
				t.Fatal(err)
			}
			if err := temporal.GetWorkflow(t.Context(), "evt/ns/github/"+ids.Short(accepted.EventID), "").Get(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			run := temporal.GetWorkflow(t.Context(), accepted.Targets[0], "")
			var res engine.RunResult
			if err := run.Get(t.Context(), &res); err != nil {
				t.Fatal(err)
			}
			if res.Output["text"] != "ok" {
				t.Errorf("the run's result is %+v", res)
			}
			storedHistory(t, temporal, namespace, &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()})
		})
	}
}
