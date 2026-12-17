//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	enumspb "go.temporal.io/api/enums/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
)

// TestKafkaMessageStartsARun produces to an in-process Kafka cluster and expects the
// server binary to consume it through a real EventSource, start a run on real Temporal,
// and commit the message's offset.
func TestKafkaMessageStartsARun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "e2e"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	kube, kubeconfig := disposableCluster(t)
	tc := dial(t)
	startPlatform(t, kubeconfig)
	name := fmt.Sprint("kafka-", time.Now().UnixNano())
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	apply(t, ctx, kube,
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{
			Brokers: cluster.ListenAddrs(), Topic: "e2e", Group: "kw",
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"alice"}}},
			Steps:         []v1alpha1.Step{{Name: "ok", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "Order ${{ input.order }}?"}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'e2e'",
			Input:       map[string]string{"order": "${{ event.data.id }}"},
		}},
	)
	if err := producer.ProduceSync(ctx, &kgo.Record{Topic: "e2e", Value: []byte(`{"id":"o-1"}`)}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	runID := engine.EventRunID(testNS, name, name, "e2e-0-0")
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), runID, "", "test cleanup") })
	waitFor(t, time.Minute, "the run to start", func() bool {
		desc, err := tc.DescribeWorkflow(ctx, runID, "")
		return err == nil && desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	})
	waitFor(t, 30*time.Second, "the offset to be committed", func() bool {
		info := cluster.GroupInfo("kw")
		return info != nil && info.Commits["e2e"][0].Offset == 1
	})
}
