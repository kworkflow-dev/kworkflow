//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	enumspb "go.temporal.io/api/enums/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
)

// TestJetStreamMessageStartsARun publishes to an in-process JetStream server and expects
// the server binary to consume it through a real EventSource, start a run on real
// Temporal, and ack the message. A failed first dispatch is redelivered, so the ack may
// take more than one delivery.
func TestJetStreamMessageStartsARun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	srv := natstest.RunServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	t.Cleanup(srv.Shutdown)
	conn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "E2E", Subjects: []string{"e2e.>"}}); err != nil {
		t.Fatal(err)
	}

	kube, kubeconfig := disposableCluster(t)
	tc := dial(t)
	startPlatform(t, kubeconfig)
	name := fmt.Sprint("nats-", time.Now().UnixNano())
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	apply(t, ctx, kube,
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
			URL: srv.ClientURL(), Stream: "E2E", Consumer: "kw",
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"alice"}}},
			Steps:         []v1alpha1.Step{{Name: "ok", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "Order ${{ input.order }}?"}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'e2e.order.created'",
			Input:       map[string]string{"order": "${{ event.data.id }}"},
		}},
	)
	if _, err := js.Publish(ctx, "e2e.order.created", []byte(`{"id":"o-1"}`)); err != nil {
		t.Fatal(err)
	}

	runID := engine.EventRunID(testNS, name, name, "E2E-1")
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), runID, "", "test cleanup") })
	waitFor(t, time.Minute, "the run to start", func() bool {
		desc, err := tc.DescribeWorkflow(ctx, runID, "")
		return err == nil && desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	})
	waitFor(t, 30*time.Second, "the message to be acked", func() bool {
		c, err := js.Consumer(ctx, "E2E", "kw")
		if err != nil {
			return false
		}
		info, err := c.Info(ctx)
		return err == nil && info.AckFloor.Stream == 1 && info.NumAckPending == 0
	})
}
