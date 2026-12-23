package engine_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// An event that matches many triggers starts every run, and its dispatch history stays
// under Temporal's limits. Without external storage, the start must fit in one payload,
// and any start that fits must dispatch, however its bytes split between the event, the
// Workflows, the inputs and the mailboxes. The largest history is a start just under the
// payload limit with the most batches. With external storage, the start can be any size.
func TestEventDispatchStartsEveryRunOnTheDevServer(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	devClient(t)
	for name, tc := range map[string]struct {
		in      func(id string) engine.DispatchInput
		storage converter.ExternalStorage
		// stub counts the run starts and deliveries instead of sending them, so a case
		// whose runs each carry an event near the payload limit tests only its dispatch.
		stub bool
		// slow skips a case under the race detector, which makes its history take minutes in CI.
		slow bool
	}{
		"1000 triggers of one Workflow":                       {in: func(id string) engine.DispatchInput { return fanOut(id, 1000, false) }},
		"449 triggers of one Workflow, with a 700 KB event":   {in: func(id string) engine.DispatchInput { return bigEvent(id, 449, 700<<10, 0) }},
		"449 triggers and 10 mailboxes, with a 700 KB event":  {in: func(id string) engine.DispatchInput { return bigEvent(id, 449, 700<<10, 10) }},
		"1000 triggers and 40 mailboxes, with a 950 KB event": {in: func(id string) engine.DispatchInput { return bigEvent(id, 1000, 950<<10, 40) }, stub: true, slow: true},
		"500 triggers and 60 mailboxes, with a 900 KB event":  {in: func(id string) engine.DispatchInput { return bigEvent(id, 500, 900<<10, 60) }, stub: true},
		"1025 triggers in 16 batches and 60 mailboxes, with a start just under the payload limit": {in: func(id string) engine.DispatchInput {
			in := bigEvent(id, 1025, 0, 60)
			in.Event["data"] = map[string]any{"body": strings.Repeat("x", blobLimit-startSize(in)-4<<10)}
			return in
		}, stub: true, slow: true},
		"512 triggers of 64 Workflows of 20 KB": {in: func(id string) engine.DispatchInput { return bigWorkflows(id, 512, 64) }},
		"2500 triggers of their own Workflows, with external storage": {in: func(id string) engine.DispatchInput { return fanOut(id, 2500, true) }, storage: converter.ExternalStorage{
			Drivers: []converter.StorageDriver{&memoryStorage{payloads: map[string]*commonpb.Payload{}}}, PayloadSizeThreshold: 256 * 1024,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.slow && raceEnabled {
				t.Skip("slow under the race detector")
			}
			c := testutil.Temporal(t, client.Options{Namespace: devNamespace, ExternalStorage: tc.storage, DataConverter: engine.DataConverter()})
			ns := fmt.Sprintf("dev-%d", time.Now().UnixNano())
			w := worker.New(c, ns, worker.Options{
				// The worker in cmd/kworkflow uses this timeout. The SDK's 1 s default tripped
				// while a mailbox encoded a 700 KB event under the race detector in CI.
				DeadlockDetectionTimeout: 5 * expr.EvalTimeout,
			})
			w.RegisterWorkflowWithOptions(func(workflow.Context, engine.RunInput) error { return nil }, workflow.RegisterOptions{Name: engine.RunWorkflowName})
			w.RegisterWorkflowWithOptions(engine.EventDispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
			w.RegisterWorkflowWithOptions(engine.EventMailbox, workflow.RegisterOptions{Name: engine.MailboxWorkflowName})
			in := tc.in(ns)
			var stub *stubClient
			if tc.stub {
				stub = newStubClient(c, in)
				w.RegisterActivity(&engine.Activities{Temporal: stub})
			} else {
				w.RegisterActivity(&engine.Activities{Temporal: c})
			}
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Stop)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()

			if size := startSize(in); tc.storage.Drivers == nil && size > blobLimit {
				t.Fatalf("the start is %d bytes, over the %d blob limit", size, blobLimit)
			}
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evt/" + ns, TaskQueue: ns}, engine.DispatchWorkflowName, in)
			if err != nil {
				t.Fatal(err)
			}
			var res engine.DispatchResult
			if err := run.Get(ctx, &res); err != nil {
				t.Fatal(err)
			}
			if len(res.Started) != len(in.Targets) || len(res.Delivered) != len(in.Mailboxes) || len(res.Failed) != 0 {
				t.Fatalf("started %d of %d, delivered %d of %d, failed %v", len(res.Started), len(in.Targets), len(res.Delivered), len(in.Mailboxes), res.Failed)
			}
			if stub != nil {
				stub.check(t)
			} else {
				for _, target := range in.Targets {
					if _, err := c.DescribeWorkflow(ctx, target.WorkflowID, ""); err != nil {
						t.Fatalf("%s: %v", target.WorkflowID, err)
					}
				}
			}

			var total, completion, largest int
			iter := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for iter.HasNext() {
				e, err := iter.Next()
				if err != nil {
					t.Fatal(err)
				}
				size := proto.Size(e)
				total += size
				if size > blobLimit {
					t.Errorf("event %d (%s) is %d bytes, over the %d blob limit", e.EventId, e.EventType, size, blobLimit)
				}
				// A workflow task's commands are among the events after the start and
				// before the next task completes, so their sum bounds what the completion
				// sent.
				switch e.EventType {
				case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
				case enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
					completion = 0
				default:
					completion += size
					largest = max(largest, completion)
				}
			}
			if total > historyLimit {
				t.Errorf("history is %d bytes, over the %d limit", total, historyLimit)
			}
			if bound := (engine.MaxBatches + 2) * startSize(in); tc.storage.Drivers == nil && total > bound {
				t.Errorf("history is %d bytes, over %d, maxBatches+2 times the start", total, bound)
			}
			if largest > grpcLimit {
				t.Errorf("the events of one workflow task total %d bytes, over the %d request limit", largest, grpcLimit)
			}
			t.Logf("history %d bytes, largest workflow task %d bytes", total, largest)
		})
	}
}

// A dispatch's history replays on the current code. hack/record-histories.sh sets
// KW_E2E_RECORD_DIR to keep one in testdata, which TestReplayRecordedHistories replays, so
// a change to how a dispatch batches its targets or schedules its activities that would
// break an open dispatch fails there. Its 1025 targets need all 16 batches of 65, and its
// 200 KB event makes the in-flight bound hold activities back.
func TestEventDispatchHistoryReplays(t *testing.T) {
	c := devClient(t)
	ns := fmt.Sprintf("dev-%d", time.Now().UnixNano())
	in := bigEvent(ns, 1025, 200<<10, 2)
	stub := newStubClient(c, in)
	w := worker.New(c, ns, worker.Options{})
	w.RegisterWorkflowWithOptions(engine.EventDispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
	w.RegisterActivity(&engine.Activities{Temporal: stub})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evt/" + ns, TaskQueue: ns}, engine.DispatchWorkflowName, in)
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	stub.check(t)
	live := liveTemporal{t, c}
	hist := live.history(run.GetID())
	finished, heldBack := false, false
	for _, e := range hist.Events {
		switch e.EventType {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
			finished = true
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			heldBack = heldBack || finished
		}
	}
	if !heldBack {
		t.Error("every activity was scheduled before any finished, so the in-flight bound held nothing back")
	}
	r := worker.NewWorkflowReplayer()
	engine.Register(r, &engine.Activities{}, nil)
	if err := r.ReplayWorkflowHistory(nil, hist); err != nil {
		t.Fatalf("the dispatch can't replay: %v", err)
	}
	live.record(run.GetID(), "event_dispatch_v2")
}

// bigEvent is n triggers of one Workflow on an event with a body of size bytes, and a
// mailbox for each of keys values of one correlation key.
func bigEvent(id string, n, size, keys int) engine.DispatchInput {
	in := engine.DispatchInput{EventID: id, Event: map[string]any{"id": id, "data": map[string]any{"body": strings.Repeat("x", size)}}}
	def := definition(agentStep("assess", "Assess ${{ input.service }}"))
	for i := range n {
		in.Add(engine.Target{Trigger: fmt.Sprintf("t-%04d", i), WorkflowID: fmt.Sprintf("run/%s/t-%04d", id, i), Input: map[string]any{"service": "acme/api"}}, def)
	}
	if keys > 0 {
		in.Retention = time.Minute
	}
	for i := range keys {
		in.Mailboxes = append(in.Mailboxes, engine.MailboxKey{Namespace: id, Source: "events", Key: "k", Value: strconv.Itoa(i)})
	}
	return in
}

// startSize is the size of the payload that starts a dispatch of in.
func startSize(in engine.DispatchInput) int {
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(in)
	if err != nil {
		panic(err)
	}
	return proto.Size(payloads)
}

// bigWorkflows is n triggers taking turns over k Workflows of about 20 KB each.
func bigWorkflows(id string, n, k int) engine.DispatchInput {
	in := engine.DispatchInput{EventID: id, Event: map[string]any{"id": id}}
	def := definition(agentStep("assess", strings.Repeat("Review the change carefully. ", 700)))
	for i := range n {
		def.Name = fmt.Sprintf("wf-%03d", i%k)
		in.Add(engine.Target{Trigger: fmt.Sprintf("t-%04d", i), WorkflowID: fmt.Sprintf("run/%s/t-%04d", id, i), Input: map[string]any{"service": "acme/api"}}, def)
	}
	return in
}

// memoryStorage is an external storage driver that keeps payloads in memory.
type memoryStorage struct {
	mu       sync.Mutex
	payloads map[string]*commonpb.Payload
}

func (*memoryStorage) Name() string { return "memory" }
func (*memoryStorage) Type() string { return "memory" }

func (m *memoryStorage) Store(_ converter.StorageDriverStoreContext, payloads []*commonpb.Payload) ([]converter.StorageDriverClaim, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	claims := make([]converter.StorageDriverClaim, len(payloads))
	for i, p := range payloads {
		key := strconv.Itoa(len(m.payloads))
		m.payloads[key] = p
		claims[i] = converter.StorageDriverClaim{ClaimData: map[string]string{"key": key}}
	}
	return claims, nil
}

func (m *memoryStorage) Retrieve(_ converter.StorageDriverRetrieveContext, claims []converter.StorageDriverClaim) ([]*commonpb.Payload, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	payloads := make([]*commonpb.Payload, len(claims))
	for i, c := range claims {
		payloads[i] = m.payloads[c.ClaimData["key"]]
	}
	return payloads, nil
}

// stubClient records each run start and mailbox delivery instead of sending it. Each run
// must start with the RunInput its target names, and each mailbox get the event.
type stubClient struct {
	client.Client
	want      map[string][32]byte
	event     [32]byte
	mu        sync.Mutex
	started   map[string]int
	wrong     []string
	delivered map[string]int
}

func newStubClient(c client.Client, in engine.DispatchInput) *stubClient {
	s := &stubClient{Client: c, want: map[string][32]byte{}, started: map[string]int{}, delivered: map[string]int{}}
	s.event = runDigest(engine.MailboxEvent{Event: in.Event, Retention: in.Retention})
	for i := range in.Targets {
		s.want[in.Targets[i].WorkflowID] = runDigest(in.Target(i).Run)
	}
	for _, k := range in.Mailboxes {
		s.delivered[k.ID()] = 0
	}
	return s
}

func runDigest(run any) [32]byte {
	b, err := json.Marshal(run)
	if err != nil {
		panic(err)
	}
	return sha256.Sum256(b)
}

func (s *stubClient) ExecuteWorkflow(_ context.Context, o client.StartWorkflowOptions, _ any, args ...any) (client.WorkflowRun, error) {
	digest := runDigest(args[0])
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started[o.ID]++
	if digest != s.want[o.ID] {
		s.wrong = append(s.wrong, o.ID)
	}
	return nil, nil
}

func (s *stubClient) SignalWithStartWorkflow(_ context.Context, id, _ string, arg any, _ client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
	digest := runDigest(arg)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delivered[id]++
	if digest != s.event {
		s.wrong = append(s.wrong, id)
	}
	return nil, nil
}

// check fails t unless every target started once with its RunInput and every mailbox got
// the event once.
func (s *stubClient) check(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.wrong) > 0 {
		t.Errorf("%d runs or mailboxes got the wrong input, such as %s", len(s.wrong), s.wrong[0])
	}
	for id := range s.want {
		if s.started[id] != 1 {
			t.Errorf("%s started %d times", id, s.started[id])
		}
	}
	if len(s.started) != len(s.want) {
		t.Errorf("%d runs started, want %d", len(s.started), len(s.want))
	}
	for id, n := range s.delivered {
		if n != 1 {
			t.Errorf("mailbox %s got the event %d times", id, n)
		}
	}
}

// slowClient adds delay to every run start, as an overloaded frontend would, and holds the
// first start of hang until release closes, whatever its context says, as a stuck call would.
type slowClient struct {
	client.Client
	delay   time.Duration
	hang    string
	release chan struct{}
	mu      sync.Mutex
	calls   map[string]int
}

func (s *slowClient) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	s.mu.Lock()
	s.calls[o.ID]++
	first := s.calls[o.ID] == 1
	s.mu.Unlock()
	if o.ID == s.hang && first {
		<-s.release
		return nil, errors.New("stuck")
	}
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

// A batch with a start stuck past the attempt's deadline still starts every target, and a
// retry starts only the targets that the attempt before it did not.
func TestStartRunsResumesWhereAnAttemptStopped(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	t.Parallel()
	c := devClient(t)
	ns := fmt.Sprintf("dev-%d", time.Now().UnixNano())
	in := fanOut(ns, 64, false)
	slow := &slowClient{Client: c, delay: 600 * time.Millisecond, hang: in.Targets[0].WorkflowID, release: make(chan struct{}), calls: map[string]int{}}
	t.Cleanup(func() { close(slow.release) })
	w := worker.New(c, ns, worker.Options{})
	w.RegisterWorkflowWithOptions(func(workflow.Context, engine.RunInput) error { return nil }, workflow.RegisterOptions{Name: engine.RunWorkflowName})
	w.RegisterWorkflowWithOptions(engine.EventDispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
	w.RegisterActivity(&engine.Activities{Temporal: slow})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evt/" + ns, TaskQueue: ns}, engine.DispatchWorkflowName, in)
	if err != nil {
		t.Fatal(err)
	}
	var res engine.DispatchResult
	if err := run.Get(ctx, &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Started) != len(in.Targets) || len(res.Failed) != 0 {
		t.Fatalf("started %d of %d, failed %v", len(res.Started), len(in.Targets), res.Failed)
	}
	slow.mu.Lock()
	defer slow.mu.Unlock()
	for _, target := range in.Targets {
		want := 1
		if target.WorkflowID == slow.hang {
			want = 2
		}
		if n := slow.calls[target.WorkflowID]; n != want {
			t.Errorf("%s: %d starts, want %d", target.WorkflowID, n, want)
		}
	}
}
