//go:build load

package load

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/ids"
)

// Temporal's default limits on one payload, one request and one history.
const (
	blobLimit    = 2 << 20
	grpcLimit    = 4 << 20
	historyLimit = 50 << 20
)

const (
	fanOutSource = "fanout"
	natsSource   = "fanout-nats"
	kafkaSource  = "fanout-kafka"
)

type fanOutConfig struct {
	Triggers int   `json:"triggers"`
	Workers  []int `json:"workers"`
	Events   []int `json:"events"`
	// BrokerEvents is how many events go through each broker, back to back.
	BrokerEvents int  `json:"brokerEvents"`
	Shared       bool `json:"sharedWorkflow"`
}

type fanOutResult struct {
	Environment environment    `json:"environment"`
	Config      fanOutConfig   `json:"config"`
	Cases       []fanOutCase   `json:"cases"`
	Brokers     []brokerResult `json:"brokers"`
	Notes       []string       `json:"notes,omitempty"`
}

// fanOutCase is Events events sent at once over HTTP, each matching every trigger, with
// Workers worker processes.
type fanOutCase struct {
	Workers int `json:"workers"`
	Events  int `json:"events"`
	// AcceptMs is each request's latency as the sender saw it.
	AcceptMs latency        `json:"acceptMs"`
	Codes    map[string]int `json:"codes"`
	// Targets is the fewest runs any event's reply named, or 0 when a reply wasn't 202.
	Targets int `json:"targets"`
	// DispatchSeconds is the longest dispatch workflow, from its start to its close.
	DispatchSeconds float64 `json:"dispatchSeconds"`
	// DispatchOpen is true when a dispatch was still open after the drain limit.
	DispatchOpen bool `json:"dispatchOpen,omitempty"`
	// AllStartedSeconds is the longest time from a send to the start of its event's last run.
	AllStartedSeconds float64 `json:"allStartedSeconds"`
	// RunsMissing counts runs a reply named that Temporal doesn't have, and RunsFailed runs
	// that closed other than completed.
	RunsMissing int `json:"runsMissing"`
	RunsFailed  int `json:"runsFailed"`
	// DrainSeconds is from the first send until the last dispatch or run closed.
	DrainSeconds float64 `json:"drainSeconds"`
	// DrainOpen is true when a dispatch or run was still open after the drain limit.
	DrainOpen bool `json:"drainOpen,omitempty"`
	// The largest dispatch: its start input, its history, and the events one workflow
	// task's commands added.
	StartBytes       int `json:"startBytes"`
	HistoryBytes     int `json:"historyBytes"`
	HistoryEvents    int `json:"historyEvents"`
	LargestTaskBytes int `json:"largestTaskBytes"`
	// StartRuns counts the StartRuns activities each worker process ran.
	StartRuns map[string]int `json:"startRuns"`
	// Peak is each process's highest heap in use and RSS while the case ran.
	Peak map[string]memory `json:"peak"`
	// Backlog is the largest backlog of each task queue while the case ran.
	Backlog map[string]int64   `json:"backlog"`
	CPU     map[string]float64 `json:"cpuCores"`
	Notes   []string           `json:"notes,omitempty"`
}

// brokerResult is events published back to back to one broker, each timed from its
// publish until the server acked or committed it.
type brokerResult struct {
	Broker string `json:"broker"`
	Events int    `json:"events"`
	// SettleMs and DispatchStartMs are each event's time, in publish order, from its publish
	// to the server's ack or commit, and to the start of its dispatch. They leave out an
	// event that never settled or whose dispatch didn't complete.
	SettleMs        []float64 `json:"settleMs"`
	DispatchStartMs []float64 `json:"dispatchStartMs"`
	// Redelivered counts JetStream's redeliveries. The test doesn't measure Kafka's.
	Redelivered *int `json:"redelivered,omitempty"`
	// Runs counts the events' runs that Temporal has, and RunsFailed those that closed other
	// than completed.
	Runs       int      `json:"runs"`
	RunsFailed int      `json:"runsFailed"`
	Notes      []string `json:"notes,omitempty"`
}

// TestFanOut sends events that each match every trigger on one source, through the server
// and worker binaries and a real Temporal. See "Fan-out" in docs/load.md.
func TestFanOut(t *testing.T) {
	cfg := loadConfig(t)
	fc := fanOutConfig{
		Triggers:     ints(t, env("KW_FANOUT_TRIGGERS", "1000"))[0],
		Workers:      ints(t, env("KW_FANOUT_WORKERS", "1,2,4")),
		Events:       ints(t, env("KW_FANOUT_EVENTS", "1,2,4")),
		BrokerEvents: ints(t, env("KW_FANOUT_BROKER_EVENTS", "3"))[0],
		Shared:       os.Getenv("KW_FANOUT_OWN_WORKFLOWS") != "1",
	}
	if err := os.MkdirAll(cfg.Out, 0o755); err != nil {
		t.Fatal(err)
	}
	p := newPlatform(t, cfg)
	b := startBrokers(t)
	createFanOutObjects(t, p, fc, b)
	p.startProcesses(t, cfg, "--event-namespaces", p.ns)
	res := &fanOutResult{Environment: describeEnvironment(t, p), Config: fc}
	write := func() { writeResult(t, cfg.Out, "fanout", res, res.markdown()) }
	t.Cleanup(func() {
		for file, line := range map[string]string{"server": "trigger skipped", "worker": "ResourceExhausted"} {
			if n := countLines(t, cfg.Out, file, line); n > 0 {
				res.Notes = append(res.Notes, fmt.Sprintf("%s logs: %d lines with %q", file, n, line))
			}
		}
		write()
	})

	p.warmUp(t, fc)

	// A case whose workflows stay open past the drain limit has failed, and the platform is
	// likely stuck, so the test runs no more cases.
	cases := func() (stopped string) {
		workers := 1
		for _, w := range fc.Workers {
			for ; workers < w; workers++ {
				p.startWorker(t, cfg, "worker"+strconv.Itoa(workers+1))
			}
			for _, k := range fc.Events {
				c, err := p.fanOutCase(t, cfg, fc, w, k)
				t.Logf("%d workers, %d events: accept max %.0f ms, dispatch %.1f s, all started %.1f s, drain %.1f s, server heap %.0f MiB",
					w, k, c.AcceptMs.Max, c.DispatchSeconds, c.AllStartedSeconds, c.DrainSeconds, c.Peak["server"].HeapMB)
				res.Cases = append(res.Cases, c)
				write()
				if err != nil {
					return fmt.Sprintf("%d workers, %d events", w, k)
				}
			}
		}
		for _, broker := range []struct {
			name        string
			publish     func(t *testing.T, body []byte) int64
			settled     func(t *testing.T) int64
			redelivered func(t *testing.T) int
		}{{natsSource, b.publishNATS, b.natsSettled, b.natsRedelivered}, {kafkaSource, b.publishKafka, b.kafkaSettled, nil}} {
			r, err := p.brokerCase(t, fc, broker.name, broker.publish, broker.settled)
			if broker.redelivered != nil {
				n := broker.redelivered(t)
				r.Redelivered = &n
			}
			t.Logf("%s: settled after %v ms, dispatch started after %v ms", broker.name, r.SettleMs, r.DispatchStartMs)
			res.Brokers = append(res.Brokers, r)
			write()
			if err != nil {
				return broker.name
			}
		}
		return ""
	}
	if stopped := cases(); stopped != "" {
		res.Notes = append(res.Notes, fmt.Sprintf("The test ran no more cases after %s, whose workflows stayed open past the drain limit", stopped))
	}
}

// warmUp sends one event and checks it like an event of a case. A loss ends the test, since
// nothing is measured yet.
func (p *platform) warmUp(t *testing.T, fc fanOutConfig) {
	t.Helper()
	got := p.sendFanOut(t, fc.Triggers)
	if got.code != http.StatusAccepted {
		t.Fatalf("warm-up event %s, before any case: got %d %s", got.id, got.code, got.body)
	}
	st, err := p.settle(t, fanOutSource, []sent{got})
	var lost []string
	if got.targets < fc.Triggers {
		lost = append(lost, fmt.Sprintf("its reply named %d of %d runs", got.targets, fc.Triggers))
	}
	if err != nil {
		lost = append(lost, err.Error())
	}
	if msg := st.dispatchLost(p.dispatchID(fanOutSource, got.eventID)); msg != "" {
		lost = append(lost, msg)
	}
	if missing, failed := st.runsLost(got); missing+failed > 0 {
		lost = append(lost, fmt.Sprintf("of the %d runs its reply named, %d have no execution and %d did not complete", got.targets, missing, failed))
	}
	if len(lost) > 0 {
		t.Fatalf("warm-up event %s, before any case: %s. server.log's \"trigger skipped\" lines name each trigger that started no run, and a reply that names too few runs is usually #378", got.id, strings.Join(lost, "; "))
	}
}

// createFanOutObjects makes the direct, NATS and Kafka sources and fc.Triggers triggers that
// listen on all three. Each trigger copies three event fields into its inputs, about 1.7 KB,
// as TestFanOutCost in internal/gateway does, and runs one agent step.
func createFanOutObjects(t *testing.T, p *platform, fc fanOutConfig, b *brokers) {
	t.Helper()
	ctx := t.Context()
	objects := []ctrlclient.Object{
		&corev1.Secret{Namespace: p.ns, Name: fanOutSource, Annotations: map[string]string{v1alpha1.SharedWithAnnotation: fanOutSource}, StringData: map[string]string{"token": directToken}},
		&v1alpha1.EventSource{Namespace: p.ns, Name: fanOutSource, Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{SecretRef: &v1alpha1.SecretRef{Name: fanOutSource, Keys: []string{"token"}}}}},
		&v1alpha1.EventSource{Namespace: p.ns, Name: natsSource, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{URL: b.natsURL, Stream: "EVENTS", Consumer: "kw"}}},
		&v1alpha1.EventSource{Namespace: p.ns, Name: kafkaSource, Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: b.kafka.ListenAddrs(), Topic: "events", Group: "kw"}}},
	}
	for _, obj := range objects {
		if err := p.kube.Create(ctx, obj); err != nil {
			t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
		}
	}
	spec := v1alpha1.WorkflowSpec{Steps: []v1alpha1.Step{{Name: "assess", Agent: &v1alpha1.AgentStep{
		AgentRef: v1alpha1.LocalRef{Name: "load"}, Message: "Assess ${{ input.service }} at ${{ input.version }}",
	}}}}
	create := func(obj ctrlclient.Object) {
		if err := p.kube.Create(ctx, obj); err != nil {
			t.Errorf("create %s: %v", obj.GetName(), err)
		}
	}
	if fc.Shared {
		create(&v1alpha1.Workflow{Namespace: p.ns, Name: "wf-shared", Spec: spec})
	}
	sem := make(chan struct{}, 16)
	var wg sync.WaitGroup
	for i := range fc.Triggers {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			name := triggerName(i)
			wf := "wf-shared"
			if !fc.Shared {
				wf = name
				create(&v1alpha1.Workflow{Namespace: p.ns, Name: name, Spec: spec})
			}
			var sources []v1alpha1.TriggerSource
			for _, s := range []string{fanOutSource, natsSource, kafkaSource} {
				sources = append(sources, v1alpha1.TriggerSource{EventSourceRef: &v1alpha1.LocalRef{Name: s}})
			}
			create(&v1alpha1.WorkflowTrigger{Namespace: p.ns, Name: name, Spec: v1alpha1.WorkflowTriggerSpec{
				WorkflowRef: v1alpha1.LocalRef{Name: wf},
				Sources:     sources,
				Filter:      fmt.Sprintf("event.type == 'fanout' && has(event.data.n) && event.data.n > %d", i),
				Input: map[string]string{
					"service":   "${{ event.data.repo }}",
					"version":   "${{ event.data.sha }}",
					"changelog": "${{ event.data.body }}",
				},
			}})
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
}

func triggerName(i int) string { return fmt.Sprintf("wf-%04d", i) }

const cloudEventSource = "load"

// cloudEventID is the gateway's ID for the CloudEvent fanOutEvent made with id.
func cloudEventID(id string) string { return cloudEventSource + "\x00" + id }

// fanOutEvent is a CloudEvent with a 1.5 KB body that the first n triggers match.
func (p *platform) fanOutEvent(n int) (string, []byte) {
	id := fmt.Sprintf("fanout-%d", p.seq.Add(1))
	body, _ := json.Marshal(map[string]any{
		"specversion": "1.0", "id": id, "source": cloudEventSource, "type": "fanout",
		"data": map[string]any{
			"n":     n,
			"title": "Fix canary pause regression",
			"body":  strings.Repeat("Fixes a regression in the rollout controller where a canary stayed paused. ", 20),
			"repo":  "acme/api",
			"sha":   "3f2c1a9e5b7d4c6e8f0a1b2c3d4e5f6a7b8c9d0e",
		},
	})
	return id, body
}

type sent struct {
	id string
	// eventID is the ID the gateway gave the event, which names its dispatch.
	eventID string
	at      time.Time
	took    time.Duration
	code    int
	targets int
	runs    []string
	body    string
}

func (p *platform) sendFanOut(t *testing.T, n int) sent {
	t.Helper()
	id, body := p.fanOutEvent(n)
	s := sent{id: id, at: time.Now()}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, p.baseURL+"/v1/events/"+p.ns+"/"+fanOutSource, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+directToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	s.took = time.Since(s.at)
	if err != nil {
		s.body = err.Error()
		return s
	}
	defer resp.Body.Close()
	var reply struct {
		EventID string   `json:"eventId"`
		Targets []string `json:"targets"`
	}
	var raw bytes.Buffer
	_ = json.NewDecoder(io.TeeReader(resp.Body, &raw)).Decode(&reply)
	s.code, s.eventID, s.runs, s.targets = resp.StatusCode, reply.EventID, reply.Targets, len(reply.Targets)
	s.body = raw.String()[:min(raw.Len(), 200)]
	return s
}

func (p *platform) dispatchID(source, eventID string) string {
	return fmt.Sprintf("evt/%s/%s/%s", p.ns, source, ids.Short(eventID))
}

// closed waits up to p.drainLimit for each workflow in wfIDs, in order, to close, and
// maps it to its execution, or to nil when Temporal has no such workflow. It reads each
// one's mutable state, since visibility can lag a start. Past the limit it reads each
// remaining workflow once and keeps what it read even when the workflow is open. It leaves
// out a workflow it never read. Past the limit the first failed read ends the reads. The
// error counts the open and unread workflows and gives the failed read.
func (p *platform) closed(t *testing.T, wfIDs []string) (settled, error) {
	t.Helper()
	out := make(settled, len(wfIDs))
	deadline := time.Now().Add(p.drainLimit)
	var open []string
	var readErr error
	for i, id := range wfIDs {
		readErr = nil
		for {
			desc, err := p.tc.DescribeWorkflow(t.Context(), id, "")
			if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
				out[id], readErr = nil, nil
				break
			}
			if err == nil {
				readErr = nil
				out[id] = desc.RawResponse.WorkflowExecutionInfo
				if desc.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
					break
				}
			} else {
				readErr = fmt.Errorf("read %s: %w", id, err)
			}
			if time.Now().After(deadline) {
				open = append(open, id)
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if readErr != nil && time.Now().After(deadline) {
			open = append(open, wfIDs[i+1:]...)
			break
		}
	}
	if len(open) == 0 {
		return out, nil
	}
	msg := fmt.Sprintf("%d of %d workflows still open or unread after the drain limit of %s, first %s", len(open), len(wfIDs), p.drainLimit, open[0])
	if readErr != nil {
		msg += fmt.Sprintf(", and a read failed, so the test read no more: %v", readErr)
	}
	return out, errors.New(msg)
}

// settled maps workflow IDs, dispatches and runs alike, to their executions.
type settled map[string]*workflowpb.WorkflowExecutionInfo

// settle waits until the dispatch of every accepted event in out, and then every run its
// reply named, is closed. It waits on the dispatches first, because they start the runs.
func (p *platform) settle(t *testing.T, source string, out []sent) (settled, error) {
	t.Helper()
	var dispatches, runs []string
	for _, s := range out {
		if s.code == http.StatusAccepted {
			dispatches = append(dispatches, p.dispatchID(source, s.eventID))
			runs = append(runs, s.runs...)
		}
	}
	return p.closed(t, append(dispatches, runs...))
}

// dispatchLost says how the dispatch id failed, or is empty when it completed.
func (st settled) dispatchLost(id string) string {
	switch info, read := st[id]; {
	case !read:
		return "the test read no state of dispatch " + id
	case info == nil:
		return "Temporal has no dispatch " + id
	case info.Status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return fmt.Sprintf("dispatch %s did not complete: %s", id, info.Status)
	}
	return ""
}

// runsLost counts the runs s's reply named that Temporal doesn't have, and those that
// didn't complete. It skips a run the test never read.
func (st settled) runsLost(s sent) (missing, failed int) {
	for _, run := range s.runs {
		switch info, read := st[run]; {
		case !read:
		case info == nil:
			missing++
		case info.Status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
			failed++
		}
	}
	return missing, failed
}

func (st settled) lastClose() time.Time {
	var last time.Time
	for _, info := range st {
		if info != nil && info.CloseTime.AsTime().After(last) {
			last = info.CloseTime.AsTime()
		}
	}
	return last
}

// fanOutCase runs one case and returns its result. It returns an error when the case's
// workflows stayed open past the drain limit, after it records that as a failure.
func (p *platform) fanOutCase(t *testing.T, cfg config, fc fanOutConfig, workers, events int) (fanOutCase, error) {
	t.Helper()
	c := fanOutCase{Workers: workers, Events: events, Codes: map[string]int{}, Targets: fc.Triggers, StartRuns: map[string]int{}}
	peaks := p.watchPeaks(t, cfg)
	before, start := p.sample(t, cfg.TemporalPID), time.Now()
	out := make([]sent, events)
	var wg sync.WaitGroup
	for i := range events {
		wg.Go(func() { out[i] = p.sendFanOut(t, fc.Triggers) })
	}
	wg.Wait()
	st, drainErr := p.settle(t, fanOutSource, out)
	if last := st.lastClose(); drainErr == nil && last.After(start) {
		c.DrainSeconds = round2(last.Sub(start).Seconds())
	}
	c.CPU = cores(before, p.sample(t, cfg.TemporalPID), time.Since(start))
	c.Peak, c.Backlog = peaks()

	fail := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		c.Notes = append(c.Notes, msg)
		t.Errorf("%d workers, %d events: %s", workers, events, msg)
	}
	if drainErr != nil {
		c.DrainOpen = true
		fail("%v", drainErr)
	}
	var took []time.Duration
	for _, s := range out {
		took = append(took, s.took)
		c.Codes[strconv.Itoa(s.code)]++
		switch {
		case s.code != http.StatusAccepted:
			c.Targets = 0
			fail("event %s: %d %s", s.id, s.code, s.body)
		case s.targets < fc.Triggers:
			c.Targets = min(c.Targets, s.targets)
			fail("event %s started %d of %d runs", s.id, s.targets, fc.Triggers)
		}
	}
	c.AcceptMs = percentiles(took)

	names := p.processNames()
	for _, s := range out {
		if s.code != http.StatusAccepted {
			continue
		}
		missing, failed := st.runsLost(s)
		c.RunsMissing += missing
		c.RunsFailed += failed
		var last time.Time
		for _, run := range s.runs {
			if info := st[run]; info != nil && info.StartTime.AsTime().After(last) {
				last = info.StartTime.AsTime()
			}
		}
		c.AllStartedSeconds = max(c.AllStartedSeconds, round2(last.Sub(s.at).Seconds()))
		id := p.dispatchID(fanOutSource, s.eventID)
		if msg := st.dispatchLost(id); msg != "" {
			fail("event %s: %s", s.id, msg)
		}
		info := st[id]
		if info == nil {
			continue
		}
		if info.CloseTime == nil {
			c.DispatchOpen = true
			continue
		}
		c.DispatchSeconds = max(c.DispatchSeconds, round2(info.CloseTime.AsTime().Sub(info.StartTime.AsTime()).Seconds()))
		d, err := p.dispatchHistory(t, id, names)
		if err != nil {
			fail("%v", err)
			continue
		}
		c.StartBytes, c.HistoryBytes = max(c.StartBytes, d.start), max(c.HistoryBytes, d.total)
		c.HistoryEvents, c.LargestTaskBytes = max(c.HistoryEvents, d.events), max(c.LargestTaskBytes, d.largestTask)
		for name, n := range d.startRuns {
			c.StartRuns[name] += n
		}
	}
	if c.RunsMissing > 0 || c.RunsFailed > 0 {
		fail("%d runs named in replies have no execution, and %d did not complete", c.RunsMissing, c.RunsFailed)
	}
	for _, limit := range []struct {
		name       string
		got, limit int
	}{{"start input", c.StartBytes, blobLimit}, {"history", c.HistoryBytes, historyLimit}, {"one workflow task", c.LargestTaskBytes, grpcLimit}} {
		if limit.got > limit.limit {
			c.Notes = append(c.Notes, fmt.Sprintf("%s is %d bytes, over Temporal's %d", limit.name, limit.got, limit.limit))
		}
	}
	return c, drainErr
}

// processNames maps each binary's PID, which starts the identity it gives Temporal, to its
// process name.
func (p *platform) processNames() map[string]string {
	out := map[string]string{}
	for name, pid := range p.procs {
		out[strconv.Itoa(pid)] = name
	}
	return out
}

type dispatch struct {
	start, total, events, largestTask int
	startRuns                         map[string]int
}

// dispatchHistory reads a closed dispatch's history: the size of its start input and of
// the whole history, the most bytes the events of one workflow task's commands add, and
// which process ran each StartRuns activity.
func (p *platform) dispatchHistory(t *testing.T, id string, names map[string]string) (dispatch, error) {
	t.Helper()
	d := dispatch{startRuns: map[string]int{}}
	scheduled := map[int64]string{}
	byTask := map[int64]int{}
	iter := p.tc.GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		e, err := iter.Next()
		if err != nil {
			return d, fmt.Errorf("read the history of %s: %w", id, err)
		}
		size := proto.Size(e)
		d.total += size
		d.events++
		if task := commandTask(e); task != 0 {
			byTask[task] += size
			d.largestTask = max(d.largestTask, byTask[task])
		}
		switch e.EventType {
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
			d.start = proto.Size(e.GetWorkflowExecutionStartedEventAttributes().GetInput())
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			scheduled[e.EventId] = e.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			attrs := e.GetActivityTaskStartedEventAttributes()
			if scheduled[attrs.ScheduledEventId] == "StartRuns" {
				pid, _, _ := strings.Cut(attrs.Identity, "@")
				name, ok := names[pid]
				if !ok {
					name = attrs.Identity
				}
				d.startRuns[name]++
			}
		}
	}
	return d, nil
}

// commandTask is the workflow_task_completed_event_id in e's attributes, or 0 when they have
// none.
func commandTask(e *historypb.HistoryEvent) int64 {
	m := e.ProtoReflect()
	f := m.WhichOneof(m.Descriptor().Oneofs().ByName("attributes"))
	if f == nil {
		return 0
	}
	attrs := m.Get(f).Message()
	field := attrs.Descriptor().Fields().ByName("workflow_task_completed_event_id")
	if field == nil {
		return 0
	}
	return attrs.Get(field).Int()
}

// watchPeaks samples each process's heap and RSS every 200 ms, and the task queues every
// second, until the returned function is called.
func (p *platform) watchPeaks(t *testing.T, cfg config) func() (map[string]memory, map[string]int64) {
	t.Helper()
	peak, backlog := map[string]memory{}, map[string]int64{}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		logged := false
		for i := 0; ; i++ {
			rss, err := p.ps(cfg.TemporalPID)
			for name := range p.metrics {
				heap, herr := p.heap(name)
				err = cmp.Or(err, herr)
				peak[name] = memory{RSSMB: max(peak[name].RSSMB, mb(rss[name].rss)), HeapMB: max(peak[name].HeapMB, heap)}
			}
			if err != nil && !logged {
				t.Logf("a sample failed, so a peak may be low: %v", err)
				logged = true
			}
			if i%5 == 0 {
				for name, q := range p.queues(t) {
					backlog[name] = max(backlog[name], q.Backlog)
				}
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	return func() (map[string]memory, map[string]int64) {
		close(stop)
		<-done
		return peak, backlog
	}
}

// brokerCase publishes fc.BrokerEvents events to a broker back to back, and times each from
// its publish to the start of its dispatch and to the server's ack or commit. Like
// fanOutCase, it returns an error when workflows stayed open past the drain limit.
func (p *platform) brokerCase(t *testing.T, fc fanOutConfig, name string, publish func(*testing.T, []byte) int64, settled func(*testing.T) int64) (brokerResult, error) {
	t.Helper()
	p.waitReady(t, name)
	r := brokerResult{Broker: name, Events: fc.BrokerEvents}
	eventIDs := make([]string, fc.BrokerEvents)
	seqs := make([]int64, fc.BrokerEvents)
	at := make([]time.Time, fc.BrokerEvents)
	for i := range seqs {
		id, body := p.fanOutEvent(fc.Triggers)
		eventIDs[i] = cloudEventID(id)
		at[i] = time.Now()
		seqs[i] = publish(t, body)
	}
	done := make([]time.Time, len(seqs))
	left := len(seqs)
	for deadline := time.Now().Add(p.drainLimit); left > 0 && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		floor := settled(t)
		for i, seq := range seqs {
			if done[i].IsZero() && seq <= floor {
				done[i] = time.Now()
				left--
			}
		}
	}
	fail := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		r.Notes = append(r.Notes, msg)
		t.Errorf("%s: %s", name, msg)
	}
	if left > 0 {
		fail("%d of %d events never settled", left, len(seqs))
	}

	dispatchIDs := make([]string, len(eventIDs))
	var runs []string
	for i, ev := range eventIDs {
		dispatchIDs[i] = p.dispatchID(name, ev)
		for j := range fc.Triggers {
			runs = append(runs, engine.EventRunID(p.ns, triggerName(j), name, ev))
		}
	}
	st, drainErr := p.closed(t, append(slices.Clone(dispatchIDs), runs...))
	if drainErr != nil {
		fail("%v", drainErr)
	}
	for i, id := range dispatchIDs {
		if msg := st.dispatchLost(id); msg != "" {
			fail("event %d: %s", i, msg)
		} else if !done[i].IsZero() {
			r.SettleMs = append(r.SettleMs, ms(done[i].Sub(at[i])))
			r.DispatchStartMs = append(r.DispatchStartMs, ms(st[id].StartTime.AsTime().Sub(at[i])))
		}
	}
	for _, run := range runs {
		info := st[run]
		switch {
		case info == nil:
		case info.Status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
			r.Runs++
			r.RunsFailed++
		default:
			r.Runs++
		}
	}
	if r.Runs < len(runs) {
		fail("%d of %d runs started", r.Runs, len(runs))
	}
	if r.RunsFailed > 0 {
		fail("%d of %d runs did not complete", r.RunsFailed, r.Runs)
	}
	return r, drainErr
}

// waitReady waits until the server reports it consumes the source.
func (p *platform) waitReady(t *testing.T, name string) {
	t.Helper()
	for range 240 {
		var src v1alpha1.EventSource
		if err := p.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: p.ns, Name: name}, &src); err != nil {
			t.Fatal(err)
		}
		if meta.IsStatusConditionTrue(src.Status.Conditions, "Ready") {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("the server never consumed %s", name)
}

// brokers are an in-process NATS server with JetStream and an in-process Kafka from kfake,
// as the gateway's tests use.
type brokers struct {
	natsURL string
	js      jetstream.JetStream
	kafka   *kfake.Cluster
	kc      *kgo.Client
}

func startBrokers(t *testing.T) *brokers {
	t.Helper()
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
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}}); err != nil {
		t.Fatal(err)
	}
	cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "events"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	kc, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic("events"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kc.Close)
	return &brokers{natsURL: srv.ClientURL(), js: js, kafka: cluster, kc: kc}
}

func (b *brokers) publishNATS(t *testing.T, body []byte) int64 {
	t.Helper()
	ack, err := b.js.Publish(t.Context(), "events.fanout", body)
	if err != nil {
		t.Fatal(err)
	}
	return int64(ack.Sequence)
}

func (b *brokers) natsConsumer(t *testing.T) *jetstream.ConsumerInfo {
	t.Helper()
	cons, err := b.js.Consumer(t.Context(), "EVENTS", "kw")
	if err != nil {
		t.Fatal(err)
	}
	info, err := cons.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// natsSettled is the highest stream sequence the consumer acked.
func (b *brokers) natsSettled(t *testing.T) int64 {
	t.Helper()
	return int64(b.natsConsumer(t).AckFloor.Stream)
}

// natsRedelivered is the consumer's deliveries less the stream messages it delivered.
func (b *brokers) natsRedelivered(t *testing.T) int {
	t.Helper()
	info := b.natsConsumer(t)
	return int(info.Delivered.Consumer - info.Delivered.Stream)
}

func (b *brokers) publishKafka(t *testing.T, body []byte) int64 {
	t.Helper()
	r, err := b.kc.ProduceSync(t.Context(), &kgo.Record{Value: body}).First()
	if err != nil {
		t.Fatal(err)
	}
	return r.Offset
}

// kafkaSettled is the highest offset the group committed.
func (b *brokers) kafkaSettled(t *testing.T) int64 {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = "kw"
	topic := kmsg.NewOffsetFetchRequestTopic()
	topic.Topic, topic.Partitions = "events", []int32{0}
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(t.Context(), b.kc)
	if err != nil {
		t.Fatal(err)
	}
	for _, rt := range resp.Topics {
		for _, rp := range rt.Partitions {
			// A committed offset is the next one to read.
			return rp.Offset - 1
		}
	}
	return -1
}

// countLines counts the lines of the logs whose names start with prefix that hold s.
func countLines(t *testing.T, dir, prefix, s string) int {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, prefix+"*.log"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		n += strings.Count(string(data), s)
	}
	return n
}

func msList(v []float64) string {
	if len(v) == 0 {
		return "none"
	}
	var out []string
	for _, f := range v {
		out = append(out, fmt.Sprintf("%.0f", f))
	}
	return strings.Join(out, ", ") + " ms"
}

func writeResult(t *testing.T, dir, name string, v any, md string) {
	t.Helper()
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".md"), []byte(md), 0o644); err != nil {
		t.Fatal(err)
	}
}

// closedAfter formats seconds. A case records 0 when nothing closed, and then closedAfter
// says open if a workflow was still open after the drain limit, or none if not.
func closedAfter(seconds float64, open bool, format string) string {
	switch {
	case seconds > 0:
		return fmt.Sprintf(format, seconds)
	case open:
		return "open"
	}
	return "none"
}

func (r *fanOutResult) markdown() string {
	var b strings.Builder
	e, c := r.Environment, r.Config
	fmt.Fprintf(&b, "Temporal %s on %s, history shards: %d. %s, %d cores, %s. Commit %s. Load at start: %s.\n\n",
		e.TemporalVersion, e.Persistence, e.HistoryShards, e.CPU, e.Cores, e.GoVersion, e.Commit, e.LoadAverage)
	shared := "its own Workflow"
	if c.Shared {
		shared = "one shared Workflow"
	}
	fmt.Fprintf(&b, "%d triggers on one source, each with %s. Every event matches all of them.\n\n", c.Triggers, shared)
	b.WriteString("| Workers | Events at once | Accept p50 | max | Runs per event | Dispatch | All runs started | Drained | Start input | History | Largest task | StartRuns by worker | Peak heap (RSS) MiB | Activity backlog |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---:|\n")
	for _, k := range r.Cases {
		var heaps []string
		for _, name := range slices.Sorted(maps.Keys(k.Peak)) {
			heaps = append(heaps, fmt.Sprintf("%s %.0f (%.0f)", name, k.Peak[name].HeapMB, k.Peak[name].RSSMB))
		}
		var runs []string
		for _, name := range slices.Sorted(maps.Keys(k.StartRuns)) {
			runs = append(runs, fmt.Sprintf("%s %d", name, k.StartRuns[name]))
		}
		fmt.Fprintf(&b, "| %d | %d | %.0f ms | %.0f ms | %d | %s | %.2f s | %s | %.0f KB | %.1f MB | %.0f KB | %s | %s | %d |\n",
			k.Workers, k.Events, k.AcceptMs.P50, k.AcceptMs.Max, k.Targets, closedAfter(k.DispatchSeconds, k.DispatchOpen, "%.2f s"), k.AllStartedSeconds, closedAfter(k.DrainSeconds, k.DrainOpen, "%.0f s"),
			float64(k.StartBytes)/1024, float64(k.HistoryBytes)/1e6, float64(k.LargestTaskBytes)/1024,
			strings.Join(runs, ", "), strings.Join(heaps, ", "), k.Backlog["activity"])
	}
	if len(r.Brokers) > 0 {
		b.WriteString("\n| Broker | Events back to back | Publish to dispatch start, each | Publish to ack or commit, each | Runs | Redelivered |\n|---|---:|---|---|---:|---:|\n")
		for _, br := range r.Brokers {
			redelivered := "not measured"
			if br.Redelivered != nil {
				redelivered = strconv.Itoa(*br.Redelivered)
			}
			fmt.Fprintf(&b, "| %s | %d | %s | %s | %d | %s |\n", br.Broker, br.Events, msList(br.DispatchStartMs), msList(br.SettleMs), br.Runs, redelivered)
		}
	}
	var notes []string
	for _, k := range r.Cases {
		for _, n := range k.Notes {
			notes = append(notes, fmt.Sprintf("%d workers, %d events: %s", k.Workers, k.Events, n))
		}
	}
	for _, br := range r.Brokers {
		for _, n := range br.Notes {
			notes = append(notes, br.Broker+": "+n)
		}
	}
	notes = append(notes, r.Notes...)
	if len(notes) > 0 {
		b.WriteString("\nNotes:\n\n")
		for _, n := range notes {
			fmt.Fprintf(&b, "- %s\n", n)
		}
	}
	return b.String()
}
