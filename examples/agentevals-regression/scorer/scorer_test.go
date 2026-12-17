package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const golden = `{"eval_set_id":"cluster-check","eval_cases":[]}`

const passing = `[{"metricName":"tool_trajectory_avg_score","score":1.0,"evalStatus":"PASSED"}]`

// stubAgentevals serves the three agentevals routes the scorer calls.
type stubAgentevals struct {
	mu          sync.Mutex
	sessions    []map[string]any
	listFails   int
	metrics     string
	evaluate    func(w http.ResponseWriter, r *http.Request)
	exportBytes int
	lists       int
	evaluated   []map[string]json.RawMessage
}

func (a *stubAgentevals) setSessions(sessions ...map[string]any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sessions = sessions
}

func (a *stubAgentevals) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/streaming/sessions":
		defer a.mu.Unlock()
		a.lists++
		if a.listFails > 0 {
			a.listFails--
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": a.sessions})
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/otlp"):
		n := a.exportBytes
		a.mu.Unlock()
		if n == 0 {
			_, _ = io.WriteString(w, `{"resourceSpans":[{"session":"`+strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/streaming/sessions/"), "/otlp")+`"}]}`)
			return
		}
		chunk := bytes.Repeat([]byte{' '}, 64<<10)
		for ; n > 0; n -= len(chunk) {
			if _, err := w.Write(chunk[:min(n, len(chunk))]); err != nil {
				return
			}
		}
	case r.Method == http.MethodPost && r.URL.Path == "/api/evaluate/json":
		evaluate, metrics := a.evaluate, a.metrics
		a.mu.Unlock()
		if evaluate != nil {
			evaluate(w, r)
			return
		}
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		a.mu.Lock()
		a.evaluated = append(a.evaluated, body)
		a.mu.Unlock()
		_, _ = io.WriteString(w, `{"data":{"traceResults":[{"metricResults":`+metrics+`}],"errors":[]},"error":null}`)
	default:
		a.mu.Unlock()
		http.NotFound(w, r)
	}
}

// stubEvents is the kagent-workflows events endpoint. It answers each POST with the next
// status in codes, then with 202.
type stubEvents struct {
	mu       sync.Mutex
	codes    []int
	attempts int
	accepted []receivedEvent
}

type receivedEvent struct {
	auth, contentType string
	event             struct {
		SpecVersion string  `json:"specversion"`
		ID          string  `json:"id"`
		Source      string  `json:"source"`
		Type        string  `json:"type"`
		Subject     string  `json:"subject"`
		Data        Verdict `json:"data"`
	}
}

func (e *stubEvents) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	got := receivedEvent{auth: r.Header.Get("Authorization"), contentType: r.Header.Get("Content-Type")}
	if err := json.NewDecoder(r.Body).Decode(&got.event); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.attempts++
	if len(e.codes) > 0 {
		code := e.codes[0]
		e.codes = e.codes[1:]
		http.Error(w, "unavailable", code)
		return
	}
	e.accepted = append(e.accepted, got)
	w.WriteHeader(http.StatusAccepted)
}

func (e *stubEvents) sessions() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var ids []string
	for _, a := range e.accepted {
		ids = append(ids, a.event.Subject)
	}
	return ids
}

func sess(id, agent string, complete bool) map[string]any {
	return map[string]any{"sessionId": id, "isComplete": complete, "metadata": map[string]any{"gen_ai.main_agent.id": agent}}
}

const gates = `[{"agent":"kagent/cluster-check","evalSet":"cluster-check","thresholds":{"tool_trajectory_avg_score":1}}]`

func newTestScorer(t *testing.T, a *stubAgentevals, e *stubEvents) *scorer {
	t.Helper()
	ae := httptest.NewServer(a)
	t.Cleanup(ae.Close)
	ev := httptest.NewServer(e)
	t.Cleanup(ev.Close)
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := os.Mkdir(filepath.Join(dir, "sets"), 0o700); err != nil {
		t.Fatal(err)
	}
	write("sets/cluster-check.json", golden)
	s, err := newScorer(ae.URL, ev.URL+"/v1/events/kagent/agentevals-verdicts", write("token", "scorer-token\n"),
		write("gates.json", gates), filepath.Join(dir, "sets"), 1<<20, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.evalSets.Close() })
	return s
}

func TestJudge(t *testing.T) {
	one := map[string]float64{"tool_trajectory_avg_score": 1}
	two := map[string]float64{"tool_trajectory_avg_score": 1, "response_match_score": 0.5}
	result := func(metric, status string, score float64) metricResult {
		return metricResult{MetricName: metric, EvalStatus: status, Score: &score}
	}
	for _, tc := range []struct {
		name       string
		thresholds map[string]float64
		results    []metricResult
		passed     bool
		statuses   map[string]string
	}{
		{"every metric passed", two, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1), result("response_match_score", "PASSED", 0.7)}, true,
			map[string]string{"tool_trajectory_avg_score": "PASSED", "response_match_score": "PASSED"}},
		{"one metric failed", two, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1), result("response_match_score", "FAILED", 0.2)}, false,
			map[string]string{"tool_trajectory_avg_score": "PASSED", "response_match_score": "FAILED"}},
		{"a metric is missing", two, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1)}, false,
			map[string]string{"tool_trajectory_avg_score": "PASSED", "response_match_score": "MISSING"}},
		{"a metric was not evaluated", one, []metricResult{{MetricName: "tool_trajectory_avg_score", EvalStatus: "NOT_EVALUATED"}}, false,
			map[string]string{"tool_trajectory_avg_score": "NOT_EVALUATED"}},
		{"no results", one, nil, false, map[string]string{"tool_trajectory_avg_score": "MISSING"}},
		{"an unasked metric is ignored", one, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1), result("response_match_score", "FAILED", 0)}, true,
			map[string]string{"tool_trajectory_avg_score": "PASSED"}},
		{"failed then passed", one, []metricResult{result("tool_trajectory_avg_score", "FAILED", 0), result("tool_trajectory_avg_score", "PASSED", 1)}, false,
			map[string]string{"tool_trajectory_avg_score": "FAILED"}},
		{"passed then failed", one, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1), result("tool_trajectory_avg_score", "FAILED", 0)}, false,
			map[string]string{"tool_trajectory_avg_score": "FAILED"}},
		{"passed with a score below the threshold", one, []metricResult{result("tool_trajectory_avg_score", "PASSED", 0.5)}, false,
			map[string]string{"tool_trajectory_avg_score": "FAILED"}},
		{"passed without a score", one, []metricResult{{MetricName: "tool_trajectory_avg_score", EvalStatus: "PASSED"}}, false,
			map[string]string{"tool_trajectory_avg_score": "FAILED"}},
		{"passed with a score at the threshold", two, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1), result("response_match_score", "PASSED", 0.5)}, true,
			map[string]string{"tool_trajectory_avg_score": "PASSED", "response_match_score": "PASSED"}},
		{"passed below the threshold, then passed", one, []metricResult{result("tool_trajectory_avg_score", "PASSED", 0.5), result("tool_trajectory_avg_score", "PASSED", 1)}, false,
			map[string]string{"tool_trajectory_avg_score": "FAILED"}},
		{"(all) error beside a passing metric", one, []metricResult{result("tool_trajectory_avg_score", "PASSED", 1), {MetricName: "(all)", Error: "no invocations"}}, false,
			map[string]string{"tool_trajectory_avg_score": "PASSED"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			passed, _, details := judge(tc.thresholds, tc.results)
			if passed != tc.passed {
				t.Errorf("passed = %v, want %v", passed, tc.passed)
			}
			statuses := map[string]string{}
			for metric, d := range details {
				statuses[metric] = d.Status
				if d.Threshold != tc.thresholds[metric] {
					t.Errorf("%s threshold = %v, want %v", metric, d.Threshold, tc.thresholds[metric])
				}
			}
			if !reflect.DeepEqual(statuses, tc.statuses) {
				t.Errorf("statuses = %v, want %v", statuses, tc.statuses)
			}
		})
	}

	_, scores, details := judge(one, []metricResult{{MetricName: "(all)", Error: "no invocations"}})
	if d := details["tool_trajectory_avg_score"]; d.Status != "MISSING" || d.Error != "no invocations" || len(scores) != 0 {
		t.Errorf("(all) error alone: details %+v, scores %v", d, scores)
	}
	_, scores, _ = judge(one, []metricResult{result("tool_trajectory_avg_score", "FAILED", 0.25), result("tool_trajectory_avg_score", "PASSED", 1)})
	if scores["tool_trajectory_avg_score"] != 0.25 {
		t.Errorf("score after failed then passed = %v, want the failed result's 0.25", scores)
	}
}

func TestVerdictEvent(t *testing.T) {
	a := &stubAgentevals{metrics: passing}
	a.setSessions(sess("ctx-1", "kagent/cluster-check", true))
	e := &stubEvents{}
	s := newTestScorer(t, a, e)
	if err := s.poll(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if len(e.accepted) != 1 {
		t.Fatalf("sent %d events, want 1", len(e.accepted))
	}
	got := e.accepted[0]
	if got.auth != "Bearer scorer-token" {
		t.Errorf("Authorization = %q, want the token file's content without its newline", got.auth)
	}
	if got.contentType != "application/cloudevents+json" {
		t.Errorf("Content-Type = %q", got.contentType)
	}
	ev := got.event
	if ev.SpecVersion != "1.0" || ev.ID != "ctx-1/cluster-check" || ev.Source != "agentevals-scorer" || ev.Type != "agentevals.verdict" || ev.Subject != "ctx-1" {
		t.Errorf("event attributes = %+v", ev)
	}
	want := Verdict{
		SessionID: "ctx-1", Agent: "kagent/cluster-check", EvalSet: "cluster-check",
		Thresholds: map[string]float64{"tool_trajectory_avg_score": 1},
		Passed:     true, Scores: map[string]float64{"tool_trajectory_avg_score": 1},
		Details: map[string]MetricVerdict{"tool_trajectory_avg_score": {Status: "PASSED", Threshold: 1}},
	}
	if !reflect.DeepEqual(ev.Data, want) {
		t.Errorf("data = %+v\nwant %+v", ev.Data, want)
	}

	body := a.evaluated[0]
	if string(body["traces"]) != `{"resourceSpans":[{"session":"ctx-1"}]}` {
		t.Errorf("traces = %s, want ctx-1's export", body["traces"])
	}
	if string(body["evalSet"]) != golden {
		t.Errorf("evalSet = %s", body["evalSet"])
	}
	if string(body["config"]) != `{"evaluators":[{"name":"tool_trajectory_avg_score","type":"builtin","threshold":1}],"groupBy":"conversation"}` {
		t.Errorf("config = %s", body["config"])
	}
}

func TestPollScoresEachNewSessionOnce(t *testing.T) {
	a := &stubAgentevals{metrics: passing}
	a.setSessions(sess("before", "kagent/cluster-check", true), sess("running", "kagent/cluster-check", false), sess("theirs", "other-agent", true))
	e := &stubEvents{}
	s := newTestScorer(t, a, e)
	if err := s.poll(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if len(e.accepted) != 0 {
		t.Fatalf("the first poll sent %v", e.sessions())
	}
	a.setSessions(sess("before", "kagent/cluster-check", true), sess("running", "kagent/cluster-check", true), sess("theirs", "other-agent", true),
		sess("after", "kagent/cluster-check", true), sess("theirs-2", "other-agent", true))
	for range 3 {
		if err := s.poll(t.Context(), true); err != nil {
			t.Fatal(err)
		}
	}
	if got := e.sessions(); !reflect.DeepEqual(got, []string{"running", "after"}) {
		t.Errorf("verdicts for %v, want running and after once each", got)
	}
}

func TestFailedSendIsRetriedOnTheNextPoll(t *testing.T) {
	a := &stubAgentevals{metrics: passing}
	a.setSessions(sess("ctx-1", "kagent/cluster-check", true))
	e := &stubEvents{codes: []int{http.StatusServiceUnavailable}}
	s := newTestScorer(t, a, e)
	if err := s.poll(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if e.attempts != 1 || len(e.accepted) != 0 {
		t.Fatalf("after a refused send: %d attempts, %d accepted", e.attempts, len(e.accepted))
	}
	for range 2 {
		if err := s.poll(t.Context(), true); err != nil {
			t.Fatal(err)
		}
	}
	if e.attempts != 2 || len(e.accepted) != 1 || !e.accepted[0].event.Data.Passed {
		t.Errorf("%d attempts, accepted %+v; want one retry that delivered the verdict", e.attempts, e.accepted)
	}
	if len(a.evaluated) != 1 {
		t.Errorf("agentevals scored the session %d times, want 1: a retry resends the verdict", len(a.evaluated))
	}
}

func TestScoringErrorSendsFailedVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(a *stubAgentevals, s *scorer)
		wantErr string
	}{
		{"agentevals fails", func(a *stubAgentevals, _ *scorer) {
			a.evaluate = func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "judge exploded", http.StatusInternalServerError)
			}
		}, "judge exploded"},
		{"agentevals reports an error", func(a *stubAgentevals, _ *scorer) {
			a.evaluate = func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, `{"data":null,"error":"unknown metric"}`)
			}
		}, "unknown metric"},
		{"two results for one session", func(a *stubAgentevals, _ *scorer) {
			a.evaluate = func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, `{"data":{"traceResults":[{},{}],"errors":["split"]}}`)
			}
		}, "returned 2 results for one session, errors: split"},
		{"the golden is missing", func(_ *stubAgentevals, s *scorer) {
			s.gates["kagent/cluster-check"][0].EvalSet = "absent"
		}, "read eval set absent"},
		{"the export is over the cap", func(a *stubAgentevals, s *scorer) {
			a.exportBytes = 2 << 20
			a.evaluate = func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = io.WriteString(w, `{"data":{"traceResults":[{"metricResults":`+passing+`}]}}`)
			}
		}, "the export is larger than -max-export, 1048576 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &stubAgentevals{metrics: passing}
			a.setSessions(sess("ctx-1", "kagent/cluster-check", true))
			e := &stubEvents{}
			s := newTestScorer(t, a, e)
			tc.setup(a, s)
			if err := s.poll(t.Context(), true); err != nil {
				t.Fatal(err)
			}
			if len(e.accepted) != 1 {
				t.Fatalf("sent %d verdicts, want 1", len(e.accepted))
			}
			v := e.accepted[0].event.Data
			if v.Passed || !strings.Contains(v.Error, tc.wantErr) {
				t.Errorf("verdict passed=%v error=%q, want a failure containing %q", v.Passed, v.Error, tc.wantErr)
			}
			if v.Details["tool_trajectory_avg_score"].Status != "MISSING" {
				t.Errorf("details = %+v", v.Details)
			}
		})
	}
}

func TestNewScorerErrors(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.DiscardHandler)
	for _, tc := range []struct {
		name, events, gates, wantErr string
	}{
		{"no events URL", "", gates, "-events-url is required"},
		{"not JSON", "http://events", `{`, "unexpected end of JSON input"},
		{"no agent", "http://events", `[{"evalSet":"x","thresholds":{"m":1}}]`, "a gate has no agent"},
		{"eval set is a path", "http://events", `[{"agent":"a","evalSet":"../x","thresholds":{"m":1}}]`, `evalSet "../x" is not a plain name`},
		{"no thresholds", "http://events", `[{"agent":"a","evalSet":"x"}]`, "thresholds is empty"},
		{"threshold over 1", "http://events", `[{"agent":"a","evalSet":"x","thresholds":{"m":1.5}}]`, "threshold for m is 1.5, not between 0 and 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, "gates.json")
			if err := os.WriteFile(p, []byte(tc.gates), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := newScorer("http://agentevals", tc.events, "token", p, dir, 1, logger)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %v, want %q", err, tc.wantErr)
			}
		})
	}
	if _, err := newScorer("http://agentevals", "http://events", "token", filepath.Join(dir, "absent.json"), dir, 1, logger); err == nil {
		t.Error("a missing gates file started the scorer")
	}
}

func TestStreamedExportKeepsAllocationsBounded(t *testing.T) {
	const size = 30 << 20
	a := &stubAgentevals{exportBytes: size}
	a.setSessions(sess("ctx-1", "kagent/cluster-check", true))
	var received int64
	a.evaluate = func(w http.ResponseWriter, r *http.Request) {
		received, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, `{"data":{"traceResults":[{"metricResults":`+passing+`}]}}`)
	}
	e := &stubEvents{}
	s := newTestScorer(t, a, e)
	s.maxExport = 32 << 20

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	if err := s.poll(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if received < size {
		t.Fatalf("agentevals received %d bytes, want the %d-byte export", received, size)
	}
	if len(e.accepted) != 1 || !e.accepted[0].event.Data.Passed {
		t.Fatalf("verdicts %+v", e.accepted)
	}
	// The stub's server side and the scorer share this process, so the bound covers both.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 8<<20 {
		t.Errorf("scoring a %d MiB export allocated %d MiB, want under 8 MiB", size>>20, alloc>>20)
	}
}

func TestRun(t *testing.T) {
	a := &stubAgentevals{metrics: passing, listFails: 1}
	a.setSessions(sess("before", "kagent/cluster-check", true))
	e := &stubEvents{}
	s := newTestScorer(t, a, e)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		run(ctx, s, time.Millisecond)
		close(stopped)
	}()
	waitFor(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.lists >= 3
	})
	a.setSessions(sess("before", "kagent/cluster-check", true), sess("after", "kagent/cluster-check", true))
	waitFor(t, func() bool { return len(e.sessions()) > 0 })
	cancel()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop after its context ended")
	}
	if got := e.sessions(); !reflect.DeepEqual(got, []string{"after"}) {
		t.Errorf("verdicts for %v, want only the session that completed after the first successful poll", got)
	}
}

func TestVerdictInProgressFinishesAfterShutdown(t *testing.T) {
	a := &stubAgentevals{metrics: passing}
	a.setSessions(sess("ctx-1", "kagent/cluster-check", true), sess("ctx-2", "kagent/cluster-check", true))
	started, release := make(chan struct{}), make(chan struct{})
	var evaluations int
	a.evaluate = func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		evaluations++
		if evaluations == 1 {
			close(started)
			<-release
		}
		_, _ = io.WriteString(w, `{"data":{"traceResults":[{"metricResults":`+passing+`}]}}`)
	}
	e := &stubEvents{}
	s := newTestScorer(t, a, e)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
		close(release)
	}()
	if err := s.poll(ctx, true); err != nil {
		t.Fatal(err)
	}
	if got := e.sessions(); !reflect.DeepEqual(got, []string{"ctx-1"}) || !e.accepted[0].event.Data.Passed {
		t.Errorf("verdicts for %v, want only the passing verdict for ctx-1, which was being scored at shutdown", got)
	}
	if evaluations != 1 {
		t.Errorf("agentevals scored %d sessions, want 1: no new scoring starts after shutdown", evaluations)
	}
}

func TestSessionAgentevalsDroppedIsForgotten(t *testing.T) {
	for _, tc := range []struct {
		name  string
		codes []int
	}{
		{"delivered verdict", nil},
		{"refused verdict", []int{http.StatusServiceUnavailable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &stubAgentevals{metrics: passing}
			e := &stubEvents{codes: tc.codes}
			s := newTestScorer(t, a, e)
			poll := func(sessions ...map[string]any) {
				t.Helper()
				a.setSessions(sessions...)
				if err := s.poll(t.Context(), true); err != nil {
					t.Fatal(err)
				}
			}
			poll(sess("ctx-1", "kagent/cluster-check", true))
			poll()
			if len(s.done) != 0 || len(s.unsent) != 0 {
				t.Errorf("after agentevals dropped ctx-1: done %v, unsent %v, want both empty", s.done, s.unsent)
			}
			poll(sess("ctx-1", "kagent/cluster-check", true))
			if len(a.evaluated) != 2 {
				t.Errorf("agentevals scored ctx-1 %d times, want 2: a session that left the list is new when it returns", len(a.evaluated))
			}
		})
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in 5s")
		}
		time.Sleep(time.Millisecond)
	}
}
