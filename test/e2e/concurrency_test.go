//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

// keyedPlatform is the server and worker binaries with one keyed pull request trigger. The
// fake gateway's first task runs until released.
type keyedPlatform struct {
	t             *testing.T
	ctx           context.Context
	tc            client.Client
	fake          *fakea2a.Server
	released      atomic.Bool
	hook          string
	workerMetrics string
}

func startKeyedPlatform(t *testing.T, ctx context.Context, policy v1alpha1.ConcurrencyPolicy) *keyedPlatform {
	t.Helper()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, ctx, "kw-e2e-lane-")
	p := &keyedPlatform{t: t, ctx: ctx, tc: tc}
	p.fake = fakea2a.New(func(index int) []fakea2a.Stage {
		done := fakea2a.Stage{State: string(kagent.StateCompleted), Text: "reviewed"}
		if index == 0 {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: p.released.Load}, done}
		}
		return []fakea2a.Stage{done}
	})
	t.Cleanup(p.fake.Close)

	const name = "github"
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: sharedWith(meta, name), StringData: map[string]string{"current": webhookKey}},
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}},
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			Steps: []v1alpha1.Step{{Name: "review", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: "Review pull request ${{ input.pr }}."}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'pull_request.opened' || event.type == 'pull_request.synchronize'",
			Input:       map[string]string{"pr": "${{ event.data.number }}"},
			Concurrency: &v1alpha1.TriggerConcurrency{Key: "${{ string(event.data.number) }}", Group: "pr", Policy: policy},
		}},
	)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := noInbox(t)
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "lane-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", p.fake.URL}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "lane-server.log"), env: []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--inbox-tokens", tokensFile}}
	for _, proc := range []*process{worker, server} {
		proc.start()
		t.Cleanup(proc.crash)
	}
	p.workerMetrics = worker.addr("metrics")
	p.hook = "http://" + server.addr("http") + "/hooks/" + testNS + "/" + name
	return p
}

func (p *keyedPlatform) pr(delivery, action string, number int) string {
	p.t.Helper()
	body := fmt.Sprintf(`{"action":%q,"number":%d,"after":%q,"pull_request":{},"sender":{"login":"bob"}}`, action, number, delivery)
	return delivered(p.t, p.hook, delivery, body, http.StatusAccepted).Targets[0]
}

func (p *keyedPlatform) closed(id string) *workflowpb.WorkflowExecutionInfo {
	p.t.Helper()
	var desc *client.WorkflowExecutionDescription
	waitFor(p.t, 60*time.Second, id+" to close", func() bool {
		var err error
		desc, err = p.tc.DescribeWorkflow(p.ctx, id, "")
		return err == nil && desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	})
	return desc.RawResponse.GetWorkflowExecutionInfo()
}

// idle waits until the lane has been open with no workflow task or activity in flight for
// three seconds, longer than it pauses between its checks of a close.
func (p *keyedPlatform) idle(id string) {
	p.t.Helper()
	var quietSince time.Time
	waitFor(p.t, 60*time.Second, id+" to go idle", func() bool {
		desc, err := p.tc.DescribeWorkflow(p.ctx, id, "")
		if err != nil || desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING ||
			desc.RawResponse.GetPendingWorkflowTask() != nil || len(desc.RawResponse.GetPendingActivities()) > 0 {
			quietSince = time.Time{}
			return false
		}
		if quietSince.IsZero() {
			quietSince = time.Now()
		}
		return time.Since(quietSince) >= 3*time.Second
	})
}

func (p *keyedPlatform) laneEvents(outcome string) float64 {
	p.t.Helper()
	return metric(p.t, p.workerMetrics, "kw_lane_events_total", map[string]string{"namespace": testNS, "group": "pr", "outcome": outcome})
}

func TestKeyedEventsRunOneAtATime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	p := startKeyedPlatform(t, ctx, v1alpha1.ConcurrencyQueue)

	first := p.pr("opened-7", "opened", 7)
	waitFor(t, 30*time.Second, "the first run to reach the agent", func() bool { return len(p.fake.Opens()) == 1 })
	second := p.pr("push-7", "synchronize", 7)
	other := p.pr("opened-8", "opened", 8)
	if first == second || first == other {
		t.Fatalf("the deliveries share run IDs: %s, %s, %s", first, second, other)
	}

	if status := p.closed(other).GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the run for the other pull request ended %s, want completed", status)
	}
	lane := engine.LaneKey{Namespace: testNS, Group: "pr", Key: "7"}.ID()
	if _, err := p.tc.DescribeWorkflow(ctx, lane, ""); err != nil {
		t.Errorf("describing the lane %s: %v", lane, err)
	}
	if _, err := p.tc.DescribeWorkflow(ctx, second, ""); !errors.As(err, new(*serviceerror.NotFound)) {
		t.Fatalf("describing %s while %s runs: %v, want not found", second, first, err)
	}

	p.released.Store(true)
	firstInfo := p.closed(first)
	secondInfo := p.closed(second)
	for id, info := range map[string]*workflowpb.WorkflowExecutionInfo{first: firstInfo, second: secondInfo} {
		if status := info.GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			t.Errorf("%s ended %s, want completed", id, status)
		}
	}
	if start, end := secondInfo.GetStartTime().AsTime(), firstInfo.GetCloseTime().AsTime(); start.Before(end) {
		t.Errorf("the second run started at %s, before the first closed at %s", start, end)
	}
	if opens := p.fake.Opens(); len(opens) != 3 {
		t.Errorf("kagent was opened %d times, want 3", len(opens))
	}

	third := p.pr("push-7-again", "synchronize", 7)
	if status := p.closed(third).GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the run after the lane went idle ended %s, want completed", status)
	}
	p.idle(lane)
	recordHistory(t, ctx, p.tc, lane, "run_lane_v1")
	recordHistory(t, ctx, p.tc, first, "workflow_run_keyed_v1")
	// The group's counter covers both lanes.
	for outcome, want := range map[string]float64{"started": 4, "queued": 1} {
		if n := p.laneEvents(outcome); n != want {
			t.Errorf("kw_lane_events_total{outcome=%q} = %v, want %v", outcome, n, want)
		}
	}
}

func TestReplacedRunIsCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	p := startKeyedPlatform(t, ctx, v1alpha1.ConcurrencyReplace)

	first := p.pr("opened-7", "opened", 7)
	waitFor(t, 30*time.Second, "the first run to reach the agent", func() bool { return len(p.fake.Opens()) == 1 })
	second := p.pr("push-7", "synchronize", 7)

	firstInfo := p.closed(first)
	if status := firstInfo.GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
		t.Errorf("the replaced run ended %s, want canceled", status)
	}
	if cancels := p.fake.Cancels(); len(cancels) != 1 {
		t.Errorf("kagent tasks cancelled: %v, want the first run's", cancels)
	}
	secondInfo := p.closed(second)
	if status := secondInfo.GetStatus(); status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the replacing run ended %s, want completed", status)
	}
	if start, end := secondInfo.GetStartTime().AsTime(), firstInfo.GetCloseTime().AsTime(); start.Before(end) {
		t.Errorf("the second run started at %s, before the first closed at %s", start, end)
	}

	lane := engine.LaneKey{Namespace: testNS, Group: "pr", Key: "7"}.ID()
	p.idle(lane)
	recordHistory(t, ctx, p.tc, lane, "run_lane_replace_v1")
	for outcome, want := range map[string]float64{"started": 2, "replaced": 1} {
		if n := p.laneEvents(outcome); n != want {
			t.Errorf("kw_lane_events_total{outcome=%q} = %v, want %v", outcome, n, want)
		}
	}
}
