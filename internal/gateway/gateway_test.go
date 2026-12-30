package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// counted returns how many events kw_events_total has recorded for this source and
// outcome since the call.
func counted(t *testing.T, source, outcome string) func() float64 {
	t.Helper()
	labels := map[string]string{"namespace": ns, "source": source, "outcome": outcome}
	if source == "" {
		labels["namespace"] = ""
	}
	before := metricstest.Value(t, "kw_events_total", labels)
	return func() float64 { return metricstest.Value(t, "kw_events_total", labels) - before }
}

func skipped(t *testing.T, source, reason string) func() float64 {
	t.Helper()
	labels := map[string]string{"namespace": ns, "source": source, "reason": reason}
	before := metricstest.Value(t, "kw_trigger_skips_total", labels)
	return func() float64 { return metricstest.Value(t, "kw_trigger_skips_total", labels) - before }
}

const ns = "team-a"

type start struct {
	options client.StartWorkflowOptions
	input   engine.DispatchInput
	span    trace.SpanContext
}

type fakeStarter struct {
	mu  sync.Mutex
	err error
	// refuse, when set, fails the starts it returns an error for, before err applies.
	refuse func(engine.DispatchInput) error
	starts []start
	// hold, when set, keeps each start waiting until it is closed or the start times out.
	hold chan struct{}
	// over, when set, ends a held start in place of its timeout.
	over <-chan struct{}
	held atomic.Int32
	// temporal, when set, takes every start, so a test sees the errors a real client returns.
	temporal Starter
}

func (f *fakeStarter) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	if f.temporal != nil {
		return f.temporal.ExecuteWorkflow(ctx, o, wf, args...)
	}
	// The gRPC client fails a start whose context has already ended.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.hold != nil {
		f.held.Add(1)
		over := ctx.Done()
		if f.over != nil {
			over = f.over
		}
		select {
		case <-f.hold:
			f.held.Add(-1)
		case <-over:
			f.held.Add(-1)
			return nil, context.DeadlineExceeded
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refuse != nil {
		if err := f.refuse(args[0].(engine.DispatchInput)); err != nil {
			return nil, err
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	f.starts = append(f.starts, start{o, args[0].(engine.DispatchInput), trace.SpanContextFromContext(ctx)})
	return nil, nil
}

func workflow(name string) *v1alpha1.Workflow {
	return &v1alpha1.Workflow{
		Namespace: ns, Name: name,
		Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"alice"}}},
			Steps:         []v1alpha1.Step{{Name: "ok", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "Ship?"}}},
		},
	}
}

func trigger(name, source, wf string, mutate ...func(*v1alpha1.WorkflowTriggerSpec)) *v1alpha1.WorkflowTrigger {
	spec := v1alpha1.WorkflowTriggerSpec{
		WorkflowRef: v1alpha1.LocalRef{Name: wf},
		Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: source}}},
	}
	for _, m := range mutate {
		m(&spec)
	}
	return &v1alpha1.WorkflowTrigger{Namespace: ns, Name: name, Spec: spec}
}

func baseObjects() []ctrlclient.Object {
	return []ctrlclient.Object{
		&corev1.Secret{
			Namespace: ns, Name: "hook",
			Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "github api alertmanager ci generic odd unkeyed"},
			Data:        map[string][]byte{"current": []byte("new-key"), "previous": []byte("old-key")},
		},
		&v1alpha1.EventSource{
			Namespace: ns, Name: "github",
			Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
				Profile:      "github",
				SecretRef:    &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current", "previous"}},
				MaxBodyBytes: 4096,
			}},
		},
		&v1alpha1.EventSource{
			Namespace: ns, Name: "api",
			Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{
				SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current"}},
			}},
		},
		workflow("review"),
	}
}

func newServer(t *testing.T, starter *fakeStarter, objects ...ctrlclient.Object) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	(&Gateway{Kube: newKube(t, objects...), Temporal: starter, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	return mux
}

func TestARunRecordsTheSystemItsInitiatorIsIn(t *testing.T) {
	tests := []struct {
		name         string
		maps         func(string) bool
		send         func(http.Handler) *httptest.ResponseRecorder
		initiator    string
		id           string
		system       string
		wantUnmapped bool
	}{
		{"github sender, github mapped", func(s string) bool { return s == "github" },
			func(h http.Handler) *httptest.ResponseRecorder { return webhook(h, "d-1", "new-key", prBody) }, "bob", "583231", "github", false},
		{"github sender, only kubernetes mapped", func(s string) bool { return s == "kubernetes" },
			func(h http.Handler) *httptest.ResponseRecorder { return webhook(h, "d-1", "new-key", prBody) }, "bob", "583231", "github", true},
		{"github sender, nothing mapped", nil,
			func(h http.Handler) *httptest.ResponseRecorder { return webhook(h, "d-1", "new-key", prBody) }, "bob", "583231", "github", true},
		{"github delivery with no sender", func(string) bool { return true },
			func(h http.Handler) *httptest.ResponseRecorder {
				return webhook(h, "d-1", "new-key", `{"action":"opened","number":42,"pull_request":{"number":42}}`)
			}, "", "", "", true},
		{"github sender with no ID", func(string) bool { return true },
			func(h http.Handler) *httptest.ResponseRecorder {
				return webhook(h, "d-1", "new-key", strings.Replace(prBody, `,"id":583231`, "", 1))
			}, "bob", "", "github", false},
		{"initiator a shared-token sender chose", func(string) bool { return true },
			func(h http.Handler) *httptest.ResponseRecorder { return direct(h, "new-key", ce) }, "claimed-by-body", "", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			mux := http.NewServeMux()
			(&Gateway{Kube: newKube(t, trigger("on-pr", "github", "review"), trigger("on-api", "api", "review")), Temporal: starter, Maps: tt.maps, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
			if w := tt.send(mux); w.Code != http.StatusAccepted {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			run := starter.starts[0].input.Target(0).Run
			if run.Initiator != tt.initiator || !slices.Equal(run.InitiatorAccounts, engine.AccountIDs(map[string]string{"githubID": tt.id})) || run.InitiatorSystem != tt.system || run.InitiatorUnmapped != tt.wantUnmapped {
				t.Errorf("initiator %q with ID %q in %q, unmapped %v; want %q with ID %q in %q, unmapped %v", run.Initiator, run.InitiatorAccounts, run.InitiatorSystem, run.InitiatorUnmapped, tt.initiator, tt.id, tt.system, tt.wantUnmapped)
			}
		})
	}
}

func newKube(t *testing.T, objects ...ctrlclient.Object) ctrlclient.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(append(baseObjects(), objects...)...).
		WithStatusSubresource(&v1alpha1.EventSource{}).Build()
}

func sign(key, body string) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

const prBody = `{"action":"opened","number":42,"pull_request":{"number":42},"sender":{"login":"bob","id":583231}}`

func webhook(h http.Handler, delivery, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/github", strings.NewReader(body))
	r.Header.Set("X-GitHub-Delivery", delivery)
	r.Header.Set("X-GitHub-Event", "pull_request")
	r.Header.Set("X-Hub-Signature-256", sign(key, body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func direct(h http.Handler, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/api", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func outcome(t *testing.T, w *httptest.ResponseRecorder) Result {
	t.Helper()
	var res Result
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatalf("body %q: %v", w.Body, err)
	}
	return res
}

func TestWebhookStartsOneDispatchWithTheMatchedRun(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, trigger("on-pr", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
		s.Filter = "event.type == 'pull_request.opened'"
		s.Input = map[string]string{"pr": "${{ event.data.number }}"}
	}))
	accepted := counted(t, "github", "accepted")
	timed := metricstest.Value(t, "kw_event_accept_seconds", map[string]string{"namespace": ns, "source": "github"})
	w := webhook(h, "d-1", "new-key", prBody)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if accepted() != 1 || metricstest.Value(t, "kw_event_accept_seconds", map[string]string{"namespace": ns, "source": "github"})-timed != 1 {
		t.Error("the accepted event was not counted and timed")
	}
	if len(starter.starts) != 1 {
		t.Fatalf("starts = %d", len(starter.starts))
	}
	target := starter.starts[0].input.Target(0)
	if target.Run.Input["pr"] != float64(42) {
		t.Errorf("input = %v", target.Run.Input)
	}
	if target.Run.Initiator != "bob" {
		t.Errorf("initiator = %q", target.Run.Initiator)
	}
	if target.Run.Definition.Digest == "" || target.Run.Definition.Name != "review" {
		t.Errorf("definition = %+v", target.Run.Definition)
	}
}

func TestATriggerWithAScheduleStillListensToItsEventSource(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, trigger("mixed", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
		s.Sources = append([]v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{Cron: "0 0 * * *"}}}, s.Sources...)
	}))
	if w := webhook(h, "d-1", "new-key", prBody); w.Code != http.StatusAccepted || len(starter.starts) != 1 {
		t.Fatalf("status = %d, starts = %d, body = %s", w.Code, len(starter.starts), w.Body)
	}
}

// GitHub signs only the body, so a replay under a new X-GitHub-Delivery is the same event.
func TestAGitHubEventIsIdentifiedByItsSignedBody(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, trigger("on-pr", "github", "review"))
	webhook(h, "d-1", "new-key", prBody)
	webhook(h, "d-1", "new-key", prBody)
	webhook(h, "d-2", "new-key", prBody)
	webhook(h, "d-3", "new-key", strings.Replace(prBody, "42", "43", 2))
	for i, why := range map[int]string{1: "a redelivery", 2: "a replay under a new delivery ID"} {
		if starter.starts[i].options.ID != starter.starts[0].options.ID {
			t.Errorf("%s must reuse the dispatch ID", why)
		}
		if starter.starts[i].input.Targets[0].WorkflowID != starter.starts[0].input.Targets[0].WorkflowID {
			t.Errorf("%s must reuse the run ID", why)
		}
	}
	if starter.starts[3].options.ID == starter.starts[0].options.ID {
		t.Error("a different body needs a new dispatch ID")
	}
}

func TestDuplicateIsAcknowledged(t *testing.T) {
	starter := &fakeStarter{err: serviceerror.NewWorkflowExecutionAlreadyStarted("exists", "", "")}
	h := newServer(t, starter, trigger("on-pr", "github", "review"))
	duplicate := counted(t, "github", "duplicate")
	w := webhook(h, "d-1", "new-key", prBody)
	if w.Code != http.StatusOK || outcome(t, w).Outcome != "duplicate" {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if duplicate() != 1 {
		t.Error("the duplicate was not counted")
	}
}

func TestConcurrencyKeyPutsTheRunInALane(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter,
		trigger("on-pr", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Concurrency = &v1alpha1.TriggerConcurrency{Key: "pr-${{ event.data.number }}", Group: "pr", Policy: v1alpha1.ConcurrencyReplace}
		}),
		trigger("on-pr-default", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Concurrency = &v1alpha1.TriggerConcurrency{Key: "${{ event.data.number }}"}
		}),
		trigger("unkeyed", "github", "review"),
	)
	if w := webhook(h, "d-1", "new-key", prBody); w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	lanes := map[string]*engine.Lane{}
	for _, target := range starter.starts[0].input.Targets {
		lanes[target.Trigger] = target.Lane
	}
	want := map[string]*engine.Lane{
		"on-pr":         {LaneKey: engine.LaneKey{Namespace: ns, Group: "pr", Key: "pr-42"}, Policy: "replace"},
		"on-pr-default": {LaneKey: engine.LaneKey{Namespace: ns, Group: "on-pr-default", Key: "42"}, Policy: "queue"},
		"unkeyed":       nil,
	}
	for name, lane := range want {
		if got := lanes[name]; (got == nil) != (lane == nil) || (got != nil && *got != *lane) {
			t.Errorf("%s: lane = %+v, want %+v", name, got, lane)
		}
	}
}

// An event whose runs would send one lane more than engine.LaneBurstBytes gets a 503 and
// starts nothing, and the same runs spread over their own lanes are accepted.
func TestAnEventThatWouldOverfillALaneIsRefused(t *testing.T) {
	body := fmt.Sprintf(`{"specversion":"1.0","id":"e1","source":"ci","type":"build.done","data":{"body":%q}}`, strings.Repeat("x", 950<<10))
	for name, tc := range map[string]struct {
		shared bool
		want   int
	}{
		"one key":    {true, http.StatusServiceUnavailable},
		"a key each": {false, http.StatusAccepted},
	} {
		t.Run(name, func(t *testing.T) {
			var triggers []ctrlclient.Object
			for i := range 20 {
				name := fmt.Sprintf("t-%02d", i)
				key := name
				if tc.shared {
					key = "shared"
				}
				triggers = append(triggers, trigger(name, "api", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
					s.Concurrency = &v1alpha1.TriggerConcurrency{Key: key, Group: "g"}
				}))
			}
			var logs bytes.Buffer
			starter := &fakeStarter{}
			mux := http.NewServeMux()
			(&Gateway{Kube: newKube(t, triggers...), Temporal: starter, Logger: slog.New(slog.NewTextHandler(&logs, nil))}).Routes(mux)
			unavailable := counted(t, "api", "unavailable")
			w := direct(mux, "new-key", body)
			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d, body = %s", w.Code, tc.want, w.Body)
			}
			if tc.want == http.StatusAccepted {
				return
			}
			if len(starter.starts) != 0 || unavailable() != 1 {
				t.Errorf("starts = %d, unavailable = %v; want none and one", len(starter.starts), unavailable())
			}
			if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "group=g key=shared") {
				t.Errorf("log = %s, want an error naming the lane", logs.String())
			}
		})
	}
}

func TestAKeyThatFailsSkipsThatTriggerAlone(t *testing.T) {
	for name, key := range map[string]string{
		"fails":    "${{ event.data.pull_request.head.sha }}",
		"empty":    "${{ event.data.has_no_such_field ? 'x' : '' }}",
		"too long": strings.Repeat("k", 1025),
	} {
		t.Run(name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter,
				trigger("healthy", "github", "review"),
				trigger("keyed", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
					s.Concurrency = &v1alpha1.TriggerConcurrency{Key: key}
				}),
			)
			if w := webhook(h, "d-1", "new-key", prBody); w.Code != http.StatusAccepted {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			if targets := starter.starts[0].input.Targets; len(targets) != 1 || targets[0].Trigger != "healthy" {
				t.Errorf("targets = %+v, want the healthy trigger alone", targets)
			}
		})
	}
}

func TestExpressionDeadlineSkipsThatTriggerAlone(t *testing.T) {
	expr.Stall = 2 * expr.EvalTimeout
	t.Cleanup(func() { expr.Stall = 0 })
	for _, tt := range []struct {
		name   string
		mutate func(*v1alpha1.WorkflowTriggerSpec)
	}{
		{"filter", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'pull_request.opened'" }},
		{"input", func(s *v1alpha1.WorkflowTriggerSpec) { s.Input = map[string]string{"pr": "${{ event.data.number }}"} }},
		{"concurrency key", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Concurrency = &v1alpha1.TriggerConcurrency{Key: "${{ event.data.number }}"}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter, trigger("healthy", "github", "review"), trigger("slow", "github", "review", tt.mutate))
			unavailable := counted(t, "github", "unavailable")
			deadlines := skipped(t, "github", "deadline")
			for i, delivery := range []string{"d-1", "d-2"} {
				w := webhook(h, delivery, "new-key", prBody)
				if w.Code != http.StatusAccepted {
					t.Fatalf("delivery %s: status = %d, body = %s", delivery, w.Code, w.Body)
				}
				if len(starter.starts) != i+1 || len(starter.starts[i].input.Targets) != 1 || starter.starts[i].input.Targets[0].Trigger != "healthy" {
					t.Fatalf("delivery %s: starts = %+v, want one start of the healthy trigger", delivery, starter.starts)
				}
			}
			if unavailable() != 0 {
				t.Error("a deadline in one trigger must not ask the sender to retry")
			}
			if got := deadlines(); got != 2 {
				t.Errorf("deadline skips = %v, want 2", got)
			}
		})
	}
}

// Nine triggers whose filters each run to their deadline still leave the healthy one its
// start, which follows every evaluation, within the time the sender waits, against a
// starter that fails on an ended context.
func TestSlowTriggersDoNotStarveTheHealthyOne(t *testing.T) {
	expr.Stall = 2 * expr.EvalTimeout
	t.Cleanup(func() { expr.Stall = 0 })
	objects := []ctrlclient.Object{trigger("healthy", "github", "review")}
	for i := range 9 {
		objects = append(objects, trigger(fmt.Sprintf("a-slow-%d", i), "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Filter = "event.type == 'pull_request.opened'"
			s.Input = map[string]string{"pr": "${{ event.data.number }}"}
		}))
	}
	starter := &fakeStarter{}
	h := newServer(t, starter, objects...)
	start := time.Now()
	w := webhook(h, "d-1", "new-key", prBody)
	elapsed := time.Since(start)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if len(starter.starts) != 1 || len(starter.starts[0].input.Targets) != 1 || starter.starts[0].input.Targets[0].Trigger != "healthy" {
		t.Fatalf("starts = %+v, want one start of the healthy trigger", starter.starts)
	}
	if elapsed < evalTimeout/2 || elapsed > evalTimeout+time.Second {
		t.Errorf("the event took %v, want the slow filters to share about %v", elapsed, evalTimeout)
	}
}

// Ten triggers that can start nothing take no expression time from the healthy one or from the
// correlation keys, whether the gateway comes to them before or after it.
func TestBrokenTriggersTakeNoShare(t *testing.T) {
	broken := workflow("broken")
	broken.Spec.Steps[0].Approval.Policy = "absent"
	for _, tt := range []struct {
		name     string
		workflow string
		mutate   func(*v1alpha1.WorkflowTriggerSpec)
	}{
		{"filter does not compile", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "${{ event.type }}" }},
		{"input does not compile", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Input = map[string]string{"x": "${{ nope }}"} }},
		{"workflow missing", "absent", func(*v1alpha1.WorkflowTriggerSpec) {}},
		{"workflow does not compile", "broken", func(*v1alpha1.WorkflowTriggerSpec) {}},
	} {
		for _, place := range []string{"before", "after"} {
			t.Run(tt.name+", "+place, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					expr.Stall = expr.EvalTimeout * 9 / 10
					t.Cleanup(func() { expr.Stall = 0 })
					objects := []ctrlclient.Object{ciSource(time.Hour), broken, trigger("m-healthy", "ci", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
						s.Filter = "event.type == 'check_suite'"
					})}
					for i := range 10 {
						name := fmt.Sprintf("%s-%d", map[string]string{"before": "a", "after": "z"}[place], i)
						objects = append(objects, trigger(name, "ci", tt.workflow, tt.mutate))
					}
					starter := &fakeStarter{}
					g := &Gateway{Kube: newKube(t, objects...), Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
					errs := skipped(t, "ci", "error")
					data := map[string]any{"repository": map[string]any{"full_name": "o/r"}, "check_suite": map[string]any{"head_sha": "abc"}}
					res, err := g.dispatch(t.Context(), ciSource(time.Hour), Event{ID: "e-1", Type: "check_suite", Data: data})
					if err != nil {
						t.Fatal(err)
					}
					if len(res.Targets) != 1 || !strings.Contains(res.Targets[0], "/m-healthy/") {
						t.Errorf("targets = %v, want the healthy trigger", res.Targets)
					}
					if len(res.Mailboxes) != 1 {
						t.Errorf("mailboxes = %v, want the commit's", res.Mailboxes)
					}
					if got := errs(); got != 10 {
						t.Errorf("error skips = %v, want 10", got)
					}
				})
			})
		}
	}
}

// A Workflow read is not charged to the expressions. Eleven reads of 450 ms take more than
// the 4 s the expressions share, and every trigger still starts. With every expression
// stalled, the shares still bound them, and each stalled trigger counts as a skip.
func TestSlowWorkflowReadsAreNotChargedToExpressions(t *testing.T) {
	for _, tt := range []struct {
		name        string
		read        time.Duration
		stall       bool
		wantTargets int
	}{
		{"cheap expressions", 450 * time.Millisecond, false, 11},
		{"stalled expressions", 100 * time.Millisecond, true, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.stall {
				expr.Stall = 2 * expr.EvalTimeout
				t.Cleanup(func() { expr.Stall = 0 })
			}
			objects := append(baseObjects(), trigger("healthy", "github", "review"))
			for i := range 10 {
				objects = append(objects, trigger(fmt.Sprintf("with-input-%d", i), "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
					s.Input = map[string]string{"pr": "${{ event.data.number }}"}
				}))
			}
			starter := &fakeStarter{}
			h := slowWorkflowReads(starter, tt.read, new(atomic.Int32), objects...)
			deadlines := skipped(t, "github", "deadline")
			start := time.Now()
			w := webhook(h, "d-1", "new-key", prBody)
			elapsed := time.Since(start)
			if w.Code != http.StatusAccepted {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			if len(starter.starts) != 1 || len(starter.starts[0].input.Targets) != tt.wantTargets {
				t.Fatalf("starts = %+v, want one start of %d targets", starter.starts, tt.wantTargets)
			}
			if got, want := deadlines(), float64(11-tt.wantTargets); got != want {
				t.Errorf("deadline skips = %v, want %v", got, want)
			}
			if reads := 11 * tt.read; elapsed > evalTimeout+reads+time.Second {
				t.Errorf("the event took %v, want at most %v of expressions and %v of reads", elapsed, evalTimeout, reads)
			}
		})
	}
}

// One filter runs past every share, as a matches call on a long string can, and its
// overrun comes out of the shares after it. The cheap filters after it, which a share of
// their own would let finish, skip for time, and the unfiltered trigger still starts.
func TestAnOverrunShrinksTheSharesAfterIt(t *testing.T) {
	requireOnlyTheUnfilteredTriggerStarts(t, "'cheap' != ''", 0)
}

// Once the expressions' time is gone, no filter starts. Without that, five filters that
// no deadline stops would hold the sender past its 8 s and cost it a 503.
func TestFiltersPastTheExpressionTimeDoNotRun(t *testing.T) {
	requireOnlyTheUnfilteredTriggerStarts(t, "'slow' != ''", time.Second)
}

// requireOnlyTheUnfilteredTriggerStarts delivers an event to a trigger whose filter runs
// past every deadline, then five triggers whose filter after runs for hold, then an
// unfiltered trigger. Only the unfiltered trigger may start.
func requireOnlyTheUnfilteredTriggerStarts(t *testing.T, after string, hold time.Duration) {
	t.Helper()
	const overrun = "'overrun' != ''"
	expr.Overrun = func(src string) {
		switch src {
		case overrun:
			time.Sleep(evalTimeout + 100*time.Millisecond)
		case after:
			time.Sleep(hold)
		}
	}
	t.Cleanup(func() { expr.Overrun = nil })
	objects := []ctrlclient.Object{
		trigger("a-overrun", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = overrun }),
		trigger("c-unfiltered", "github", "review"),
	}
	for i := range 5 {
		objects = append(objects, trigger(fmt.Sprintf("b-after-%d", i), "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Filter = after
		}))
	}
	starter := &fakeStarter{}
	h := newServer(t, starter, objects...)
	deadlines := skipped(t, "github", "deadline")
	w := webhook(h, "d-1", "new-key", prBody)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if res := outcome(t, w); len(res.Targets) != 1 || !strings.Contains(res.Targets[0], "/c-unfiltered/") {
		t.Fatalf("targets = %v, want the unfiltered trigger alone", res.Targets)
	}
	if got := deadlines(); got != 6 {
		t.Errorf("deadline skips = %v, want 6", got)
	}
}

// When the request's time runs out during a Workflow read, no run starts and the sender
// gets a 503 to retry the whole event. The gateway stops reading, and counts no trigger
// as skipped.
func TestReadsPastTheRequestDeadlineAskTheSenderToRetry(t *testing.T) {
	for _, tt := range []struct {
		name     string
		triggers int
		read     time.Duration
	}{
		{"one trigger", 1, 5 * time.Second},
		{"ten triggers", 10, 300 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objects := baseObjects()
			for i := range tt.triggers {
				objects = append(objects, trigger(fmt.Sprintf("on-pr-%d", i), "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
					s.Input = map[string]string{"pr": "${{ event.data.number }}"}
				}))
			}
			starter := &fakeStarter{}
			var gets atomic.Int32
			h := slowWorkflowReads(starter, tt.read, &gets, objects...)
			deadlines, errs := skipped(t, "github", "deadline"), skipped(t, "github", "error")
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			w := deliver(ctx, h, "github", "pull_request", prBody)
			if w.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			if len(starter.starts) != 0 {
				t.Errorf("starts = %+v, want none", starter.starts)
			}
			if d, e := deadlines(), errs(); d != 0 || e != 0 {
				t.Errorf("skips: deadline = %v, error = %v, want none", d, e)
			}
			if got, want := gets.Load(), int32(time.Second/tt.read)+1; got > want {
				t.Errorf("Workflow reads = %d, want at most %d", got, want)
			}
		})
	}
}

// When the request's time ends during a correlation key, the sender gets a 503 to retry,
// not a noMatch.
func TestAKeyCutOffByTheRequestDeadlineAsksTheSenderToRetry(t *testing.T) {
	expr.Stall = 2 * expr.EvalTimeout
	t.Cleanup(func() { expr.Stall = 0 })
	starter := &fakeStarter{}
	h := newServer(t, starter, ciSource(time.Hour))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if w := deliver(ctx, h, "ci", "check_suite", checkSuiteBody); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
}

// deliver posts a signed GitHub webhook to source under ctx.
func deliver(ctx context.Context, h http.Handler, source, event, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/hooks/"+ns+"/"+source, strings.NewReader(body))
	r.Header.Set("X-GitHub-Delivery", "d-1")
	r.Header.Set("X-GitHub-Event", event)
	r.Header.Set("X-Hub-Signature-256", sign("new-key", body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// slowWorkflowReads is a gateway whose every Workflow read takes read, or ends with its
// context as an API server read does. gets counts the reads.
func slowWorkflowReads(starter *fakeStarter, read time.Duration, gets *atomic.Int32, objects ...ctrlclient.Object) http.Handler {
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(objects...).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if _, ok := obj.(*v1alpha1.Workflow); ok {
				gets.Add(1)
				select {
				case <-time.After(read):
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return c.Get(ctx, key, obj, opts...)
		}}).Build()
	h := http.NewServeMux()
	(&Gateway{Kube: kube, Temporal: starter, Logger: slog.New(slog.DiscardHandler)}).Routes(h)
	return h
}

func TestTemporalOutageAsksTheSenderToRetry(t *testing.T) {
	starter := &fakeStarter{err: errors.New("connection refused")}
	h := newServer(t, starter, trigger("on-pr", "github", "review"))
	unavailable := counted(t, "github", "unavailable")
	w := webhook(h, "d-1", "new-key", prBody)
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Fatalf("status = %d, headers = %v", w.Code, w.Header())
	}
	if strings.Contains(w.Body.String(), "connection refused") {
		t.Error("internal errors must not reach the sender")
	}
	if unavailable() != 1 {
		t.Error("the outage was not counted")
	}
}

func TestSignatures(t *testing.T) {
	tests := []struct {
		name, key string
		want      int
	}{
		{"current key", "new-key", http.StatusAccepted},
		{"previous key during rotation", "old-key", http.StatusAccepted},
		{"wrong key", "attacker", http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter, trigger("on-pr", "github", "review"))
			rejected := counted(t, "github", "rejected")
			if w := webhook(h, "d-1", tt.key, prBody); w.Code != tt.want {
				t.Fatalf("status = %d", w.Code)
			}
			if tt.want == http.StatusUnauthorized && (len(starter.starts) != 0 || rejected() != 1) {
				t.Error("an unsigned event must start nothing and count as rejected")
			}
		})
	}
}

func TestMaxBodyBytesHasACeiling(t *testing.T) {
	src := ciSource(0)
	src.Spec.Webhook.MaxBodyBytes = 1 << 40
	h := newServer(t, &fakeStarter{}, src)
	for size, want := range map[int]int{25 << 20: http.StatusUnauthorized, 25<<20 + 1: http.StatusRequestEntityTooLarge} {
		r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/ci", bytes.NewReader(make([]byte, size)))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("an unsigned body of %d bytes: status = %d, want %d", size, w.Code, want)
		}
	}
}

// slowBody arrives after d.
type slowBody struct {
	io.Reader
	d time.Duration
}

func (b *slowBody) Read(p []byte) (int, error) {
	time.Sleep(b.d)
	b.d = 0
	return b.Reader.Read(p)
}

// The unavailable outcome fires an alert, so a sender must not cause one with a body that
// takes longer than acceptTimeout.
func TestASlowBodyIsNotAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newServer(t, &fakeStarter{}, trigger("on-pr", "github", "review"))
		r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/github", &slowBody{strings.NewReader(prBody), acceptTimeout + time.Second})
		r.Header.Set("X-GitHub-Event", "pull_request")
		r.Header.Set("X-Hub-Signature-256", sign("new-key", prBody))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusAccepted {
			t.Errorf("status = %d, body = %s", w.Code, w.Body)
		}
	})
}

func TestWebhookRejections(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, trigger("on-pr", "github", "review"))

	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/github", strings.NewReader(prBody))
	r.Header.Set("X-GitHub-Event", "pull_request")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized || strings.TrimSpace(w.Body.String()) != `{"error":"bad signature"}` {
		t.Errorf("missing signature: status = %d, body = %s", w.Code, w.Body)
	}

	r = httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/github", strings.NewReader(prBody))
	r.Header.Set("X-Hub-Signature-256", sign("new-key", prBody))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Errorf("missing X-GitHub-Event: status = %d", w.Code)
	}

	if w := webhook(h, "d", "new-key", "not json"); w.Code != http.StatusBadRequest {
		t.Errorf("bad JSON: status = %d", w.Code)
	}
	big := `{"pad":"` + strings.Repeat("x", 5000) + `"}`
	if w := webhook(h, "d", "new-key", big); w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized: status = %d", w.Code)
	}
	r = httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/github", io.MultiReader(strings.NewReader("{"), iotest.ErrReader(io.ErrUnexpectedEOF)))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Errorf("a body that breaks off: status = %d", w.Code)
	}

	unknown := counted(t, "", "rejected")
	r = httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/missing", strings.NewReader(prBody))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Errorf("unknown source: status = %d", w.Code)
	}
	if unknown() != 1 || metricstest.Value(t, "kw_events_total", map[string]string{"source": "missing"}) != 0 {
		t.Error("an unknown source must be counted without naming it")
	}
	if len(starter.starts) != 0 {
		t.Errorf("rejected events started %d dispatches", len(starter.starts))
	}
}

func TestSourceKindsAreNotInterchangeable(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter, trigger("t", "api", "review"))
	body := `{"id":"1","source":"s","type":"t"}`
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/api", strings.NewReader(body))
	r.Header.Set("X-Hub-Signature-256", sign("new-key", body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Errorf("a direct source on the webhook route: status = %d", w.Code)
	}
	r = httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/github", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer new-key")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound || len(starter.starts) != 0 {
		t.Errorf("a webhook source on the direct route: status = %d", w.Code)
	}
}

// A source whose Secret is missing, or holds none of its keys, is a configuration the
// operator can fix, so the sender is asked to retry and nothing is accepted unsigned.
func TestAWebhookWithoutItsSecretIsUnavailable(t *testing.T) {
	for name, ref := range map[string]v1alpha1.SecretRef{
		"no such Secret":   {Name: "absent", Keys: []string{"current"}},
		"none of the keys": {Name: "hook", Keys: []string{"renamed"}},
	} {
		t.Run(name, func(t *testing.T) {
			source := &v1alpha1.EventSource{Namespace: ns, Name: "unkeyed", Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: "github", SecretRef: &ref}}}
			starter := &fakeStarter{}
			h := newServer(t, starter, source, trigger("t", "unkeyed", "review"))
			r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/unkeyed", strings.NewReader(prBody))
			r.Header.Set("X-GitHub-Delivery", "d-1")
			r.Header.Set("X-Hub-Signature-256", sign("", prBody))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" || len(starter.starts) != 0 {
				t.Errorf("status = %d, starts = %d", w.Code, len(starter.starts))
			}
		})
	}
}

func TestNonMatchesAreReported(t *testing.T) {
	tests := []struct {
		name    string
		trigger *v1alpha1.WorkflowTrigger
	}{
		{"no triggers on this source", trigger("other", "api", "review")},
		{"filter false", trigger("f", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'push'" })},
		{"suspended", trigger("s", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Suspend = true })},
		{"filter reads a missing field", trigger("e", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.data.nope == 1" })},
		{"filter does not compile", trigger("c", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "${{ event.type == 'x' }}" })},
		{"workflow missing", trigger("m", "github", "absent")},
		{"schedule source only", trigger("t", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Sources = []v1alpha1.TriggerSource{{Schedule: &v1alpha1.ScheduleSource{Cron: "0 0 * * *"}}}
		})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter, tt.trigger)
			noMatch := counted(t, "github", "noMatch")
			w := webhook(h, "d-1", "new-key", prBody)
			if w.Code != http.StatusOK || outcome(t, w).Outcome != "noMatch" {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			if len(starter.starts) != 0 || noMatch() != 1 {
				t.Error("nothing should start, and the non-match should be counted")
			}
		})
	}
}

func TestOneEventFansOutThroughOneStart(t *testing.T) {
	starter := &fakeStarter{}
	h := newServer(t, starter,
		trigger("a", "github", "review"),
		trigger("b", "github", "review"),
		trigger("bad", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.data.nope == 1" }),
	)
	w := webhook(h, "d-1", "new-key", prBody)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d", w.Code)
	}
	if len(starter.starts) != 1 {
		t.Fatalf("want one durable start, got %d", len(starter.starts))
	}
	targets := starter.starts[0].input.Targets
	if len(targets) != 2 || targets[0].WorkflowID == targets[1].WorkflowID {
		t.Errorf("a bad trigger must not block the others, and targets need distinct IDs: %+v", targets)
	}
}

func TestDirectEvents(t *testing.T) {
	const good = `{"specversion":"1.0","id":"e1","source":"billing","type":"invoice.paid","initiator":"svc","data":{"n":1}}`
	t.Run("accepted", func(t *testing.T) {
		starter := &fakeStarter{}
		h := newServer(t, starter, trigger("t", "api", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
			s.Filter = "event.type == 'invoice.paid' && event.data.n == 1.0"
		}))
		if w := direct(h, "new-key", good); w.Code != http.StatusAccepted {
			t.Fatalf("status = %d, body = %s", w.Code, w.Body)
		}
	})
	t.Run("identity is source plus id", func(t *testing.T) {
		starter := &fakeStarter{}
		h := newServer(t, starter, trigger("t", "api", "review"))
		direct(h, "new-key", good)
		direct(h, "new-key", strings.Replace(good, "billing", "other", 1))
		if starter.starts[0].options.ID == starter.starts[1].options.ID {
			t.Error("equal ids from different sources are different events")
		}
	})
	t.Run("rejections", func(t *testing.T) {
		tests := []struct {
			name, token, body string
			want              int
		}{
			{"bad token", "nope", good, http.StatusUnauthorized},
			{"key outside the source's keys", "old-key", good, http.StatusUnauthorized},
			{"empty token", "", good, http.StatusUnauthorized},
			{"missing id", "new-key", `{"source":"s","type":"t"}`, http.StatusBadRequest},
			{"not JSON", "new-key", `nope`, http.StatusBadRequest},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				h := newServer(t, &fakeStarter{}, trigger("t", "api", "review"))
				if w := direct(h, tt.token, tt.body); w.Code != tt.want {
					t.Errorf("status = %d, want %d", w.Code, tt.want)
				}
			})
		}
	})
}

func genericSource() *v1alpha1.EventSource {
	return &v1alpha1.EventSource{
		Namespace: ns, Name: "generic",
		Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile:   "genericHMAC",
			SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current"}},
		}},
	}
}

// signStandardWebhook signs a delivery as Standard Webhooks specifies, written out here so the
// test pins the wire format rather than the library's.
func signStandardWebhook(key []byte, id string, at time.Time, body string) http.Header {
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s.%d.%s", id, at.Unix(), body)
	h := http.Header{}
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", strconv.FormatInt(at.Unix(), 10))
	h.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return h
}

const genericBody = `{"type":"thing.happened","initiator":"svc","number":42}`

func postGeneric(h http.Handler, header http.Header, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/generic", strings.NewReader(body))
	maps.Copy(r.Header, header)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// A configured key with an empty value is not a key, so nobody can sign with an empty one.
func TestEmptyKeysDoNotSign(t *testing.T) {
	starter := &fakeStarter{}
	src := genericSource()
	src.Spec.Webhook.SecretRef = &v1alpha1.SecretRef{Name: "blank-hook", Keys: []string{"blank", "current"}}
	h := newServer(t, starter, src, trigger("t", "generic", "review"),
		&corev1.Secret{Namespace: ns, Name: "blank-hook", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "generic"}, Data: map[string][]byte{"blank": {}, "current": []byte("new-key")}})
	w := postGeneric(h, signStandardWebhook(nil, "e-1", time.Now(), genericBody), genericBody)
	if w.Code != http.StatusUnauthorized || len(starter.starts) != 0 {
		t.Errorf("a body signed with an empty key: status = %d, starts = %d, want 401 and none", w.Code, len(starter.starts))
	}
}

func TestGenericHMACProfile(t *testing.T) {
	raw := []byte("rotated-key")
	whsec := "whsec_" + base64.StdEncoding.EncodeToString(raw)
	src := genericSource()
	src.Spec.Webhook.SecretRef = &v1alpha1.SecretRef{Name: "generic-hook", Keys: []string{"current", "whsec"}}
	secret := &corev1.Secret{Namespace: ns, Name: "generic-hook", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "generic"}, Data: map[string][]byte{"current": []byte("new-key"), "whsec": []byte(whsec)}}
	for _, tt := range []struct {
		name string
		key  []byte
	}{
		{"raw key", []byte("new-key")},
		{"whsec_ key, signed with the decoded secret", raw},
	} {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter, src, secret, trigger("t", "generic", "review", func(s *v1alpha1.WorkflowTriggerSpec) {
				s.Filter = "event.type == 'thing.happened'"
			}))
			delivery := signStandardWebhook(tt.key, "e-1", time.Now(), genericBody)
			w := postGeneric(h, delivery, genericBody)
			if w.Code != http.StatusAccepted {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			postGeneric(h, delivery, genericBody)
			postGeneric(h, signStandardWebhook(tt.key, "e-2", time.Now(), genericBody), genericBody)
			if len(starter.starts) != 3 || starter.starts[1].options.ID != starter.starts[0].options.ID || starter.starts[2].options.ID == starter.starts[0].options.ID {
				t.Errorf("a replay must reuse the dispatch ID and a new delivery ID must not: %d starts", len(starter.starts))
			}
			run := starter.starts[0].input.Target(0).Run
			if run.Initiator != "svc" || run.Event["data"].(map[string]any)["number"] != float64(42) {
				t.Errorf("initiator = %q, data = %v", run.Initiator, run.Event["data"])
			}
		})
	}
}

// A whsec_ value that does not decode is a misconfigured Secret, so it fails every delivery
// as a missing key does: a 503 for the sender and a log naming the Secret and key.
func TestUndecodableWhsecKeyIsUnavailable(t *testing.T) {
	for _, tt := range []struct {
		name, value string
		signWith    []byte
	}{
		{"not base64", "whsec_my-secret!", []byte("whsec_my-secret!")},
		{"prefix twice", "whsec_whsec_" + base64.StdEncoding.EncodeToString([]byte("k")), []byte("k")},
		{"nothing after the prefix", "whsec_", []byte("whsec_")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			src := genericSource()
			src.Spec.Webhook.SecretRef = &v1alpha1.SecretRef{Name: "generic-hook", Keys: []string{"broken", "current"}}
			secret := &corev1.Secret{Namespace: ns, Name: "generic-hook", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "generic"}, Data: map[string][]byte{"broken": []byte(tt.value), "current": []byte("new-key")}}
			var logs bytes.Buffer
			starter := &fakeStarter{}
			mux := http.NewServeMux()
			(&Gateway{Kube: newKube(t, src, secret, trigger("t", "generic", "review")), Temporal: starter, Logger: slog.New(slog.NewTextHandler(&logs, nil))}).Routes(mux)
			for _, key := range [][]byte{tt.signWith, []byte("new-key")} {
				w := postGeneric(mux, signStandardWebhook(key, "e-1", time.Now(), genericBody), genericBody)
				if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" || len(starter.starts) != 0 {
					t.Fatalf("signed with %q: status = %d, starts = %d, want 503 and none", key, w.Code, len(starter.starts))
				}
				if body := strings.TrimSpace(w.Body.String()); body != `{"error":"temporarily unavailable"}` {
					t.Errorf("body = %s, want the body of any other outage", body)
				}
			}
			if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "secret generic-hook key broken") {
				t.Errorf("log = %s, want an error naming the Secret and key", logs.String())
			}
			if tail := strings.TrimPrefix(tt.value, "whsec_"); tail != "" && strings.Contains(logs.String(), tail) {
				t.Errorf("log = %s, must not hold the value", logs.String())
			}
		})
	}
}

// The signature covers the delivery ID, the timestamp and the body, so a holder of one
// signed delivery can't change any of them, and a stale delivery is refused.
func TestGenericHMACRejections(t *testing.T) {
	key := []byte("new-key")
	now := time.Now()
	signed := signStandardWebhook(key, "e-1", now, genericBody)
	with := func(name, value string) http.Header {
		h := signed.Clone()
		h.Set(name, value)
		return h
	}
	without := func(name string) http.Header {
		h := signed.Clone()
		h.Del(name)
		return h
	}
	for _, tt := range []struct {
		name   string
		header http.Header
		body   string
	}{
		{"wrong key", signStandardWebhook([]byte("attacker"), "e-1", now, genericBody), genericBody},
		{"new delivery ID", with("webhook-id", "e-2"), genericBody},
		{"new timestamp", with("webhook-timestamp", strconv.FormatInt(now.Unix()+1, 10)), genericBody},
		{"new initiator", signed, strings.Replace(genericBody, "svc", "mallory", 1)},
		{"new type", signed, strings.Replace(genericBody, "thing.happened", "thing.approved", 1)},
		{"stale", signStandardWebhook(key, "e-1", now.Add(-10*time.Minute), genericBody), genericBody},
		{"from the future", signStandardWebhook(key, "e-1", now.Add(10*time.Minute), genericBody), genericBody},
		{"no delivery ID", without("webhook-id"), genericBody},
		{"no signature", without("webhook-signature"), genericBody},
		{"timestamp not a number", with("webhook-timestamp", "soon"), genericBody},
	} {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			h := newServer(t, starter, genericSource(), trigger("t", "generic", "review"))
			rejected := counted(t, "generic", "rejected")
			w := postGeneric(h, tt.header, tt.body)
			if w.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401, body = %s", w.Code, w.Body)
			}
			var resp struct{ Error string }
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp.Error == "" || strings.Contains(resp.Error, "\n") {
				t.Errorf("error = %q, want one line", resp.Error)
			}
			if len(starter.starts) != 0 || rejected() != 1 {
				t.Error("a refused event must start nothing and count as rejected")
			}
		})
	}
	t.Run("not JSON", func(t *testing.T) {
		h := newServer(t, &fakeStarter{}, genericSource(), trigger("t", "generic", "review"))
		if w := postGeneric(h, signStandardWebhook(key, "e-1", now, "nope"), "nope"); w.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", w.Code)
		}
	})
}

// Two namespaces can hold objects with the same names. An event reaches only its own
// namespace's triggers and Workflows, and only its own namespace's Secret signs it.
func TestNamespacesAreIsolated(t *testing.T) {
	const other = "team-b"
	inOther := func(o ctrlclient.Object) ctrlclient.Object {
		o.SetNamespace(other)
		return o
	}
	starter := &fakeStarter{}
	// team-a has a second trigger team-b lacks, so the target count shows whose triggers
	// an event matched.
	h := newServer(t, starter,
		trigger("on-pr", "github", "review"),
		trigger("on-pr-too", "github", "review"),
		inOther(&corev1.Secret{Name: "hook", Annotations: map[string]string{v1alpha1.SharedWithAnnotation: "github"}, Data: map[string][]byte{"current": []byte("other-key")}}),
		inOther(&v1alpha1.EventSource{Name: "github", Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current"}},
		}}}),
		inOther(workflow("review")),
		inOther(trigger("on-pr", "github", "review")),
	)
	post := func(namespace, key string) int {
		r := httptest.NewRequest(http.MethodPost, "/hooks/"+namespace+"/github", strings.NewReader(prBody))
		r.Header.Set("X-GitHub-Delivery", "d-1")
		r.Header.Set("X-GitHub-Event", "pull_request")
		r.Header.Set("X-Hub-Signature-256", sign(key, prBody))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	if code := post(other, "new-key"); code != http.StatusUnauthorized {
		t.Errorf("team-a's key signed a team-b event: status = %d", code)
	}
	if code := post(ns, "other-key"); code != http.StatusUnauthorized {
		t.Errorf("team-b's key signed a team-a event: status = %d", code)
	}
	if len(starter.starts) != 0 {
		t.Fatalf("refused events started %d dispatches", len(starter.starts))
	}

	keys := map[string]string{ns: "new-key", other: "other-key"}
	for _, namespace := range []string{ns, other} {
		if code := post(namespace, keys[namespace]); code != http.StatusAccepted {
			t.Fatalf("%s: status = %d", namespace, code)
		}
	}
	if len(starter.starts) != 2 {
		t.Fatalf("starts = %d, want one per namespace", len(starter.starts))
	}
	for i, namespace := range []string{ns, other} {
		in := starter.starts[i].input
		want := map[string]int{ns: 2, other: 1}[namespace]
		if len(in.Targets) != want {
			t.Fatalf("an event in %s matched %d triggers, want its own %d", namespace, len(in.Targets), want)
		}
		for j := range in.Targets {
			if target := in.Target(j); target.Run.Definition.Namespace != namespace {
				t.Fatalf("an event in %s started %+v", namespace, target)
			}
		}
	}
	if a, b := starter.starts[0], starter.starts[1]; a.options.ID == b.options.ID || a.input.Targets[0].WorkflowID == b.input.Targets[0].WorkflowID {
		t.Error("one delivery ID in two namespaces must be two events")
	}
}

// A source writer who can't read a Secret must not learn whether a guess matches its keys,
// so a source whose Secret doesn't list it answers every token alike.
func TestAnUnsharedSecretRefAnswersEveryTokenAlike(t *testing.T) {
	post := func(h http.Handler, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/probe", strings.NewReader(ce))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	serve := func(starter *fakeStarter, logs io.Writer, annotations map[string]string) http.Handler {
		kube := newKube(t,
			&corev1.Secret{Namespace: ns, Name: "db", Annotations: annotations, Data: map[string][]byte{"password": []byte("hunter2")}},
			&v1alpha1.EventSource{Namespace: ns, Name: "probe", Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{
				SecretRef: &v1alpha1.SecretRef{Name: "db", Keys: []string{"password"}},
			}}},
			trigger("t", "probe", "review"))
		mux := http.NewServeMux()
		(&Gateway{Kube: kube, Temporal: starter, Logger: slog.New(slog.NewTextHandler(logs, nil))}).Routes(mux)
		return mux
	}
	for name, annotations := range map[string]map[string]string{
		"no annotation":  nil,
		"another source": {v1alpha1.SharedWithAnnotation: "other"},
		"a longer name":  {v1alpha1.SharedWithAnnotation: "probe-2"},
	} {
		t.Run(name, func(t *testing.T) {
			starter := &fakeStarter{}
			var logs bytes.Buffer
			h := serve(starter, &logs, annotations)
			wrong, right := post(h, "guess"), post(h, "hunter2")
			if wrong.Code != http.StatusServiceUnavailable || right.Code != wrong.Code || right.Body.String() != wrong.Body.String() {
				t.Errorf("wrong guess: %d %s, right guess: %d %s", wrong.Code, wrong.Body, right.Code, right.Body)
			}
			if len(starter.starts) != 0 {
				t.Errorf("an unshared Secret started %d dispatches", len(starter.starts))
			}
			if want := "add probe to its kworkflow.dev/event-sources annotation"; !strings.Contains(logs.String(), want) {
				t.Errorf("log = %s, want the fix: %s", logs.String(), want)
			}
		})
	}

	h := serve(&fakeStarter{}, io.Discard, map[string]string{v1alpha1.SharedWithAnnotation: "other, probe"})
	if wrong, right := post(h, "guess"), post(h, "hunter2"); wrong.Code != http.StatusUnauthorized || right.Code != http.StatusAccepted {
		t.Errorf("shared: wrong guess = %d, right guess = %d", wrong.Code, right.Code)
	}
}

func TestUnknownWebhookProfileIsRefused(t *testing.T) {
	source := &v1alpha1.EventSource{
		Namespace: ns, Name: "odd",
		Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile:   "gitlab",
			SecretRef: &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current"}},
		}},
	}
	starter := &fakeStarter{}
	h := newServer(t, starter, source)
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/odd", strings.NewReader(prBody))
	r.Header.Set("X-Signature-256", sign("new-key", prBody))
	r.Header.Set("X-Event-Id", "e-1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable || len(starter.starts) != 0 {
		t.Errorf("status = %d, starts = %d", w.Code, len(starter.starts))
	}
}

func TestAnEventIsASpanNamedByRouteThatParentsTheStart(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	starter := &fakeStarter{}
	h := otelhttp.NewHandler(newServer(t, starter, trigger("on-pr", "github", "review")), "server",
		otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))))
	if w := webhook(h, "d-1", "new-key", prBody); w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "POST /hooks/{namespace}/{source}" {
		t.Fatalf("spans = %v", spans)
	}
	if starter.starts[0].span.TraceID() != spans[0].SpanContext().TraceID() {
		t.Error("the dispatch start is not in the request's trace")
	}
	wantEventAttributes(t, spans[0], "github", OutcomeAccepted)
}

func wantEventAttributes(t *testing.T, span sdktrace.ReadOnlySpan, source string, outcome Outcome) {
	t.Helper()
	got := map[attribute.Key]string{}
	for _, a := range span.Attributes() {
		got[a.Key] = a.Value.String()
	}
	for k, v := range map[attribute.Key]string{"kworkflow.namespace": ns, "kworkflow.event_source": source, "kworkflow.event.outcome": string(outcome)} {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
}
