//go:build load

package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/compiler"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/expr"
)

// TestFanOutCost measures what one event costs the gateway as the WorkflowTriggers listening
// to its source grow, from the trigger List up to the durable start, which a stub captures.
// The Kubernetes API is envtest's, on this machine. The gateway reads triggers and Workflows
// from an informer cache, as the server does, so the API columns count only its other reads. These variables narrow or change the run:
//
//   - KW_FANOUT_N: comma-separated trigger counts, default 1,10,100,1000.
//   - KW_FANOUT_MATCH: percentages of the triggers each event matches, default 0,1,100.
//   - KW_FANOUT_ITER: events per case. The default shrinks as the triggers grow.
//   - KW_FANOUT_API_DELAY: a duration added to every Get and List, to stand in for a
//     network round trip.
//   - KW_FANOUT_EXPENSIVE=0: skips the cases with string-op filters and with expr.Stall.
//   - KW_FANOUT_PIN=1: marks each Workflow approval-gated and pins its trigger to it, as
//     the direct-mode authoring server does.
//   - KW_FANOUT_SHARED=1: points every trigger at one Workflow, in place of one each.
func TestFanOutCost(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path)")
	}
	sizes := intsEnv(t, "KW_FANOUT_N", []int{1, 10, 100, 1000})
	iters := intsEnv(t, "KW_FANOUT_ITER", []int{0})[0]
	var delay time.Duration
	if v := os.Getenv("KW_FANOUT_API_DELAY"); v != "" {
		var err error
		if delay, err = time.ParseDuration(v); err != nil {
			t.Fatal(err)
		}
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "deploy", "crds")},
		ErrorIfCRDPathMissing: true,
		UseExistingCluster:    new(false),
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	// The server's client comes from ctrl.GetConfigOrDie, which turns client-side throttling
	// off. envtest's config leaves client-go's 5 QPS on, which would measure the limiter.
	cfg.QPS = -1
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	informers, ctx := errgroup.WithContext(ctx)
	t.Cleanup(func() { stop(); _ = informers.Wait() })
	cache, _, err := WatchTriggers(ctx, informers, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	type kase struct {
		name   string
		n      int
		filter func(i int) string
		stall  time.Duration
	}
	cheap := func(i int) string {
		return fmt.Sprintf("event.type == 'x' && has(event.data.n) && event.data.n > %d", i)
	}
	strops := func(i int) string {
		return fmt.Sprintf("event.type == 'x' && has(event.data.n) && event.data.title.lowerAscii().contains('fix') && "+
			"event.data.body.lowerAscii().contains('regression') && event.data.repo.startsWith('acme/') && event.data.n > %d", i)
	}
	percents := intsEnv(t, "KW_FANOUT_MATCH", []int{0, 1, 100})
	matching := func(n int) []int {
		var out []int
		for _, p := range percents {
			out = append(out, int(math.Ceil(float64(n*p)/100)))
		}
		return slices.Compact(out)
	}
	var cases []kase
	for _, n := range sizes {
		cases = append(cases, kase{"cheap", n, cheap, 0})
	}
	if os.Getenv("KW_FANOUT_EXPENSIVE") != "0" {
		top := slices.Max(sizes)
		cases = append(cases,
			kase{"strops", top, strops, 0},
			kase{"stall-2ms", top, cheap, 2 * time.Millisecond},
			kase{"stall-6ms", top, cheap, 6 * time.Millisecond})
	}

	t.Logf("api delay %v", delay)
	t.Logf("| filter | triggers | matched | events | ms/event p50 | ms/event max | API reqs | API ms | allocs/event | MB alloc/event | deadline skips (filter / input) | failed | DispatchInput bytes | bytes/target | of the 2 MB limit |")
	t.Logf("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	created := map[string]bool{}
	for _, c := range cases {
		namespace := fmt.Sprintf("fanout-%s-%d", strings.ReplaceAll(c.name, "-", ""), c.n)
		if c.stall > 0 {
			namespace = fmt.Sprintf("fanout-cheap-%d", c.n)
		}
		if !created[namespace] {
			createFanOut(t, kube, namespace, c.n, c.filter)
			waitForCache(t, cache, namespace, c.n)
			created[namespace] = true
		}
		reader := &countingReader{Reader: kube, delay: delay}
		logs := &skipCounter{}
		starter := &lastStarter{}
		g := &Gateway{Kube: reader, Cache: cache, Temporal: starter, Logger: slog.New(logs)}
		src := &v1alpha1.EventSource{}
		src.Namespace, src.Name = namespace, "events"
		if list := listBytes(t, kube, namespace); list > 0 {
			t.Logf("namespace %s: trigger List response %d bytes of JSON", namespace, list)
		}

		expr.Stall = c.stall
		for _, want := range matching(c.n) {
			n := iters
			if n == 0 {
				n = max(3, min(50, 500/c.n))
			}
			send := func(id string) (*Result, error) {
				ctx, cancel := context.WithTimeout(t.Context(), acceptTimeout)
				defer cancel()
				return g.dispatch(ctx, src, fanOutEvent(id, want))
			}
			if _, err := send("warm"); err != nil {
				t.Logf("warm-up failed: %v", err)
			}
			reader.reset()
			logs.reset()
			starter.reset()
			var durs []time.Duration
			var failed, matched int
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := range n {
				start := time.Now()
				res, err := send(fmt.Sprintf("e-%d-%d", want, i))
				durs = append(durs, time.Since(start))
				if err != nil {
					failed++
					continue
				}
				matched += len(res.Targets)
			}
			runtime.ReadMemStats(&after)
			slices.Sort(durs)
			size, perTarget := payloadSize(t, starter.last())
			filterSkips, inputSkips := logs.deadlines()
			t.Logf("| %s | %d | %.1f (want %d) | %d | %.1f | %.1f | %.1f | %.1f | %d | %.1f | %.1f / %.1f | %d | %d | %d | %.0f%% |",
				c.name, c.n, float64(matched)/float64(n), want, n,
				ms(durs[len(durs)/2]), ms(durs[len(durs)-1]),
				float64(reader.calls.Load())/float64(n), ms(time.Duration(reader.nanos.Load()))/float64(n),
				(after.Mallocs-before.Mallocs)/uint64(n), float64(after.TotalAlloc-before.TotalAlloc)/float64(n)/(1<<20),
				float64(filterSkips)/float64(n), float64(inputSkips)/float64(n), failed, size, perTarget, 100*float64(size)/blobLimit)
			if other := logs.other(); len(other) > 0 {
				t.Logf("other log lines: %v", other)
			}
			if c.stall == 0 {
				t.Logf("phases of %s/%d/%d: %s", c.name, c.n, want, timePhases(t, cache, namespace, fanOutEvent("phases", want)))
			}
		}
		expr.Stall = 0
	}
}

// waitForCache waits until the cache holds the n triggers in namespace.
func waitForCache(t *testing.T, cache ctrlclient.Reader, namespace string, n int) {
	t.Helper()
	for range 600 {
		var list v1alpha1.WorkflowTriggerList
		if err := cache.List(t.Context(), &list, ctrlclient.InNamespace(namespace)); err != nil {
			t.Fatal(err)
		}
		if len(list.Items) == n {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("the cache never held the %d triggers in %s", n, namespace)
}

// timePhases repeats match and target step by step, with no deadlines, and times each
// step, so the shares of one event's time can be read without a profiler. Its total should
// be close to the event's measured time.
func timePhases(t *testing.T, kube ctrlclient.Reader, namespace string, ev Event) string {
	t.Helper()
	ctx := t.Context()
	var list, compileTrigger, filter, compileRef, newRun time.Duration
	lap := func(d *time.Duration, start time.Time) { *d += time.Since(start) }
	total := time.Now()
	start := time.Now()
	var triggers v1alpha1.WorkflowTriggerList
	if err := kube.List(ctx, &triggers, ctrlclient.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	lap(&list, start)
	for i := range triggers.Items {
		trigger := &triggers.Items[i]
		start = time.Now()
		trig, err := compiler.CompileTrigger(trigger)
		lap(&compileTrigger, start)
		if err != nil {
			t.Fatal(err)
		}
		b := expr.NewBudget(ctx)
		start = time.Now()
		keep, err := b.Bool(trig.Filter, map[string]any{"event": ev.data()})
		lap(&filter, start)
		if err != nil {
			t.Fatal(err)
		}
		if !keep {
			continue
		}
		start = time.Now()
		def, err := compiler.CompileRef(ctx, kube, trigger, 0)
		lap(&compileRef, start)
		if err != nil {
			t.Fatal(err)
		}
		start = time.Now()
		if _, err := engine.NewRun(b, trig, def, ev.data()); err != nil {
			t.Fatal(err)
		}
		lap(&newRun, start)
	}
	return fmt.Sprintf("List %.1f ms, CompileTrigger %.1f ms, filter %.1f ms, CompileRef %.1f ms, NewRun %.1f ms, total %.1f ms",
		ms(list), ms(compileTrigger), ms(filter), ms(compileRef), ms(newRun), ms(time.Since(total)))
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func intsEnv(t *testing.T, name string, def []int) []int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	var out []int
	for f := range strings.SplitSeq(v, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out = append(out, n)
	}
	return out
}

const fanOutWorkflow = `
spec:
  humanPolicies:
    releasers:
      groups: [release-managers]
      separationOfDuties: excludeInitiator
      deadline: 1h
  steps:
    - name: assess
      timeout: 2h
      retry:
        maxAttempts: 2
      agent:
        agentRef:
          name: release-checker
        message: >-
          Assess the deployment of ${{ input.service }} version ${{ input.version }}.
          Reply with only a JSON object with the keys "risk" (low or high) and "summary".
        data:
          changelog: ${{ input.changelog }}
        policy: releasers
    - name: approve
      if: has(steps.assess.output.data.risk) && steps.assess.output.data.risk == 'high'
      approval:
        policy: releasers
        title: Ship high-risk ${{ input.service }} ${{ input.version }}?
        onReject: continue
  output:
    summary: "${{ has(steps.assess.output.data.summary) ? steps.assess.output.data.summary : steps.assess.output.text }}"
    shipped: "${{ steps.approve.status == 'skipped' || steps.approve.output.approved }}"
`

// createFanOut makes n triggers on one source, trigger i with filter(i) and three inputs,
// the shape of the skill's deploy-review example. Each runs its own Workflow, or with
// KW_FANOUT_SHARED=1 all run one.
func createFanOut(t *testing.T, kube ctrlclient.Client, namespace string, n int, filter func(int) string) {
	t.Helper()
	ctx := t.Context()
	if err := kube.Create(ctx, &corev1.Namespace{Name: namespace}); err != nil {
		t.Fatal(err)
	}
	var spec v1alpha1.Workflow
	if err := yaml.Unmarshal([]byte(fanOutWorkflow), &spec); err != nil {
		t.Fatal(err)
	}
	newWorkflow := func(name string) (*v1alpha1.Workflow, error) {
		wf := &v1alpha1.Workflow{Namespace: namespace, Name: name, Spec: spec.Spec}
		if os.Getenv("KW_FANOUT_PIN") == "1" {
			wf.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
		}
		return wf, kube.Create(ctx, wf)
	}
	var shared *v1alpha1.Workflow
	if os.Getenv("KW_FANOUT_SHARED") == "1" {
		var err error
		if shared, err = newWorkflow("wf-shared"); err != nil {
			t.Fatal(err)
		}
	}
	sem := make(chan struct{}, 16)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	for i := range n {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			name := fmt.Sprintf("wf-%04d", i)
			wf := shared
			if wf == nil {
				var err error
				if wf, err = newWorkflow(name); err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
			}
			trig := &v1alpha1.WorkflowTrigger{Namespace: namespace, Name: name, Spec: v1alpha1.WorkflowTriggerSpec{
				WorkflowRef: v1alpha1.LocalRef{Name: wf.Name},
				Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "events"}}},
				Filter:      filter(i),
				Input: map[string]string{
					"service":   "${{ event.data.repo }}",
					"version":   "${{ event.data.sha }}",
					"changelog": "${{ event.data.body }}",
				},
			}}
			if wf.Annotations[v1alpha1.ApprovalGatedAnnotation] == "true" {
				trig.Annotations = map[string]string{v1alpha1.ApprovedWorkflowAnnotation: compiler.WorkflowVersion(wf)}
			}
			if err := kube.Create(ctx, trig); err != nil {
				firstErr.CompareAndSwap(nil, err)
			}
		})
	}
	wg.Wait()
	if err, _ := firstErr.Load().(error); err != nil {
		t.Fatal(err)
	}
}

// fanOutEvent is a pull-request-sized event that the first `matching` triggers accept.
func fanOutEvent(id string, matching int) Event {
	body := strings.Repeat("Fixes a regression in the rollout controller where a canary stayed paused. ", 20)
	return Event{ID: id, Source: "events", Type: "x", Subject: "acme/api", Data: map[string]any{
		"n":     float64(matching),
		"title": "Fix canary pause regression",
		"body":  body,
		"repo":  "acme/api",
		"sha":   "3f2c1a9e5b7d4c6e8f0a1b2c3d4e5f6a7b8c9d0e",
		"sender": map[string]any{
			"login": "octocat",
			"id":    float64(583231),
		},
		"labels": []any{"bug", "release-blocker", "area/rollout"},
	}}
}

// blobLimit is the largest payload the Temporal server accepts.
const blobLimit = 2 << 20

// payloadSize is the size of the dispatch input as Temporal's default converter encodes
// it, which is what the blob limit counts, and that size over the targets.
func payloadSize(t *testing.T, in *engine.DispatchInput) (int, int) {
	t.Helper()
	if in == nil {
		return 0, 0
	}
	p, err := converter.GetDefaultDataConverter().ToPayloads(*in)
	if err != nil {
		t.Fatal(err)
	}
	size := proto.Size(p)
	return size, size / max(len(in.Targets), 1)
}

func listBytes(t *testing.T, kube ctrlclient.Client, namespace string) int {
	t.Helper()
	var list v1alpha1.WorkflowTriggerList
	if err := kube.List(t.Context(), &list, ctrlclient.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(list)
	return len(b)
}

// countingReader counts the gateway's calls to the API server and their wall time.
type countingReader struct {
	ctrlclient.Reader
	delay time.Duration
	calls atomic.Int64
	nanos atomic.Int64
}

func (r *countingReader) reset() { r.calls.Store(0); r.nanos.Store(0) }

func (r *countingReader) time(f func() error) error {
	start := time.Now()
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	err := f()
	r.calls.Add(1)
	r.nanos.Add(int64(time.Since(start)))
	return err
}

func (r *countingReader) Get(ctx context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
	return r.time(func() error { return r.Reader.Get(ctx, key, obj, opts...) })
}

func (r *countingReader) List(ctx context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	return r.time(func() error { return r.Reader.List(ctx, list, opts...) })
}

// lastStarter keeps only the last dispatch input, and fails a start whose context ended
// as the gRPC client does.
type lastStarter struct {
	mu sync.Mutex
	in *engine.DispatchInput
}

func (s *lastStarter) ExecuteWorkflow(ctx context.Context, _ client.StartWorkflowOptions, _ any, args ...any) (client.WorkflowRun, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	in := args[0].(engine.DispatchInput)
	s.mu.Lock()
	s.in = &in
	s.mu.Unlock()
	return nil, nil
}

func (s *lastStarter) reset() { s.mu.Lock(); s.in = nil; s.mu.Unlock() }

func (s *lastStarter) last() *engine.DispatchInput { s.mu.Lock(); defer s.mu.Unlock(); return s.in }

// skipCounter counts the gateway's skip messages. A deadline in a trigger's inputs carries
// an "input." prefix in its error; one in its filter does not.
type skipCounter struct {
	mu                       sync.Mutex
	filterDeadline, inputDdl int
	others                   map[string]int
}

func (s *skipCounter) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.filterDeadline, s.inputDdl, s.others = 0, 0, map[string]int{}
}

func (s *skipCounter) deadlines() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.filterDeadline, s.inputDdl
}

func (s *skipCounter) other() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.others
}

func (s *skipCounter) Enabled(context.Context, slog.Level) bool { return true }
func (s *skipCounter) WithAttrs([]slog.Attr) slog.Handler       { return s }
func (s *skipCounter) WithGroup(string) slog.Handler            { return s }

func (s *skipCounter) Handle(_ context.Context, r slog.Record) error {
	var msg string
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "error" {
			msg = a.Value.String()
		}
		return true
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.others == nil {
		s.others = map[string]int{}
	}
	switch {
	case r.Message == "trigger skipped: its expressions ran past the deadline" && strings.HasPrefix(msg, "input."):
		s.inputDdl++
	case r.Message == "trigger skipped: its expressions ran past the deadline":
		s.filterDeadline++
	case r.Message == "event matched no trigger":
	default:
		key := r.Message
		if msg != "" {
			key += ": " + msg
		}
		if len(key) > 160 {
			key = key[:160]
		}
		s.others[key]++
	}
	return nil
}
