package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
)

// Gate says which agent's sessions to score, against which golden EvalSet, and the lowest
// passing score for each agentevals metric.
type Gate struct {
	Agent      string             `json:"agent"`
	EvalSet    string             `json:"evalSet"`
	Thresholds map[string]float64 `json:"thresholds"`
}

// Verdict is the data of the agentevals.verdict event the scorer sends for each session it
// scores. Passed is true only when agentevals scored every metric in Thresholds and each
// result for it passed.
type Verdict struct {
	SessionID  string                   `json:"session_id"`
	Agent      string                   `json:"agent"`
	EvalSet    string                   `json:"eval_set"`
	Thresholds map[string]float64       `json:"thresholds"`
	Passed     bool                     `json:"passed"`
	Scores     map[string]float64       `json:"scores"`
	Details    map[string]MetricVerdict `json:"details"`
	Error      string                   `json:"error,omitempty"`
}

type MetricVerdict struct {
	Status    string  `json:"status"`
	Threshold float64 `json:"threshold"`
	Error     string  `json:"error,omitempty"`
}

type metricResult struct {
	MetricName string   `json:"metricName"`
	Score      *float64 `json:"score"`
	EvalStatus string   `json:"evalStatus"`
	Error      string   `json:"error"`
}

type session struct {
	SessionID  string `json:"sessionId"`
	IsComplete bool   `json:"isComplete"`
	Metadata   struct {
		Agent string `json:"gen_ai.main_agent.id"`
	} `json:"metadata"`
}

var evalSetName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

func parseGates(raw []byte) (map[string][]Gate, error) {
	var gates []Gate
	if err := json.Unmarshal(raw, &gates); err != nil {
		return nil, err
	}
	byAgent := map[string][]Gate{}
	for _, g := range gates {
		if g.Agent == "" {
			return nil, errors.New("a gate has no agent")
		}
		if !evalSetName.MatchString(g.EvalSet) {
			return nil, fmt.Errorf("gate for %s: evalSet %q is not a plain name", g.Agent, g.EvalSet)
		}
		if len(g.Thresholds) == 0 {
			return nil, fmt.Errorf("gate for %s: thresholds is empty", g.Agent)
		}
		for metric, floor := range g.Thresholds {
			if floor < 0 || floor > 1 {
				return nil, fmt.Errorf("gate for %s: threshold for %s is %v, not between 0 and 1", g.Agent, metric, floor)
			}
		}
		byAgent[g.Agent] = append(byAgent[g.Agent], g)
	}
	return byAgent, nil
}

type scorer struct {
	agentevals *url.URL
	events     string
	tokenFile  string
	client     *http.Client
	evalSets   *os.Root
	gates      map[string][]Gate
	maxExport  int64
	logger     *slog.Logger
	// done holds the event ID of each session and gate that needs no more scoring, and
	// unsent the verdicts the events endpoint has not accepted yet.
	done   map[string]bool
	unsent map[string]Verdict
}

// poll scores each complete session of a gated agent that has no delivered verdict. With
// score false it only marks the complete sessions as done, so a restarted scorer does not
// score again what agentevals still holds.
func (s *scorer) poll(ctx context.Context, score bool) error {
	var sessions []session
	if err := s.call(ctx, http.MethodGet, "api/streaming/sessions", nil, &sessions); err != nil {
		return err
	}
	listed := map[string]bool{}
	for _, sess := range sessions {
		if !sess.IsComplete {
			continue
		}
		for _, g := range s.gates[sess.Metadata.Agent] {
			id := sess.SessionID + "/" + g.EvalSet
			listed[id] = true
			switch {
			case s.done[id]:
			case !score:
				s.done[id] = true
			case ctx.Err() != nil:
				return nil
			default:
				// A verdict already started finishes after ctx ends, within the client's
				// timeout, so a rollout doesn't drop it.
				s.deliver(context.WithoutCancel(ctx), id, sess.SessionID, g)
			}
		}
	}
	maps.DeleteFunc(s.done, func(id string, _ bool) bool { return !listed[id] })
	maps.DeleteFunc(s.unsent, func(id string, _ Verdict) bool { return !listed[id] })
	return nil
}

// deliver scores a session, or reuses the verdict a failed send left, and sends it. A
// verdict the endpoint refuses is sent again on the next poll.
func (s *scorer) deliver(ctx context.Context, id, sessionID string, g Gate) {
	v, ok := s.unsent[id]
	if !ok {
		v = s.score(ctx, sessionID, g)
	}
	if err := s.send(ctx, id, v); err != nil {
		s.unsent[id] = v
		s.logger.WarnContext(ctx, "verdict not delivered", "session", sessionID, "eval_set", g.EvalSet, "error", err)
		return
	}
	delete(s.unsent, id)
	s.done[id] = true
}

func (s *scorer) score(ctx context.Context, sessionID string, g Gate) Verdict {
	v := Verdict{SessionID: sessionID, Agent: g.Agent, EvalSet: g.EvalSet, Thresholds: g.Thresholds}
	results, err := s.evaluate(ctx, sessionID, g)
	v.Passed, v.Scores, v.Details = judge(g.Thresholds, results)
	if err != nil {
		v.Error = truncate(err.Error())
	}
	s.logger.InfoContext(ctx, "scored session", "session", sessionID, "eval_set", g.EvalSet, "passed", v.Passed, "scores", v.Scores, "details", v.Details, "error", v.Error)
	return v
}

// evaluate sends the session's export to agentevals with the golden. It streams the export
// instead of holding it, as TestStreamedExportKeepsAllocationsBounded checks.
func (s *scorer) evaluate(ctx context.Context, sessionID string, g Gate) ([]metricResult, error) {
	golden, err := s.evalSets.ReadFile(g.EvalSet + ".json")
	if err != nil {
		return nil, fmt.Errorf("read eval set %s: %w", g.EvalSet, err)
	}
	if !json.Valid(golden) {
		return nil, fmt.Errorf("eval set %s is not valid JSON", g.EvalSet)
	}
	type evaluator struct {
		Name      string  `json:"name"`
		Type      string  `json:"type"`
		Threshold float64 `json:"threshold"`
	}
	config := struct {
		Evaluators []evaluator `json:"evaluators"`
		GroupBy    string      `json:"groupBy"`
	}{GroupBy: "conversation"}
	for _, metric := range slices.Sorted(maps.Keys(g.Thresholds)) {
		config.Evaluators = append(config.Evaluators, evaluator{Name: metric, Type: "builtin", Threshold: g.Thresholds[metric]})
	}
	configJSON, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}

	export, err := s.open(ctx, http.MethodGet, "api/streaming/sessions/"+url.PathEscape(sessionID)+"/otlp", nil)
	if err != nil {
		return nil, err
	}
	defer export.Close()
	traces := &capped{r: export, left: s.maxExport}
	body := io.MultiReader(
		strings.NewReader(`{"traces":`), traces,
		strings.NewReader(`,"evalSet":`), bytes.NewReader(golden),
		strings.NewReader(`,"config":`), bytes.NewReader(configJSON),
		strings.NewReader(`}`),
	)
	var run struct {
		TraceResults []struct {
			MetricResults []metricResult `json:"metricResults"`
		} `json:"traceResults"`
		Errors []string `json:"errors"`
	}
	err = s.call(ctx, http.MethodPost, "api/evaluate/json", body, &run)
	if errors.Is(err, errExportTooLarge) {
		return nil, fmt.Errorf("session %s: the export is larger than -max-export, %d bytes", sessionID, s.maxExport)
	}
	if err != nil {
		return nil, err
	}
	if len(run.TraceResults) != 1 {
		return nil, fmt.Errorf("agentevals returned %d results for one session, errors: %s", len(run.TraceResults), strings.Join(run.Errors, "; "))
	}
	return run.TraceResults[0].MetricResults, nil
}

// judge passes only when every metric in thresholds has a result and every result for it
// is PASSED with a score at or above the threshold. agentevals reports a failure that
// stopped every metric, such as a session with no invocations, as one result named (all),
// and that fails every metric.
func judge(thresholds map[string]float64, results []metricResult) (bool, map[string]float64, map[string]MetricVerdict) {
	missing := "agentevals returned no result for this metric"
	stopped := false
	for _, r := range results {
		if r.MetricName == "(all)" && r.Error != "" {
			missing, stopped = truncate(r.Error), true
		}
	}
	scores := map[string]float64{}
	details := map[string]MetricVerdict{}
	for metric, floor := range thresholds {
		details[metric] = MetricVerdict{Status: "MISSING", Threshold: floor, Error: missing}
	}
	seen := map[string]bool{}
	for _, r := range results {
		floor, ok := thresholds[r.MetricName]
		if !ok {
			continue
		}
		if seen[r.MetricName] && details[r.MetricName].Status != "PASSED" {
			continue
		}
		seen[r.MetricName] = true
		d := MetricVerdict{Status: r.EvalStatus, Threshold: floor, Error: truncate(r.Error)}
		switch {
		case d.Status != "PASSED":
		case r.Score == nil:
			d.Status, d.Error = "FAILED", "agentevals passed the metric without a score"
		case *r.Score < floor:
			d.Status, d.Error = "FAILED", fmt.Sprintf("agentevals passed the metric, but its score %v is below the threshold", *r.Score)
		}
		details[r.MetricName] = d
		delete(scores, r.MetricName)
		if r.Score != nil {
			scores[r.MetricName] = *r.Score
		}
	}
	passed := !stopped
	for _, d := range details {
		if d.Status != "PASSED" {
			passed = false
		}
	}
	return passed, scores, details
}

// send posts the verdict to the direct EventSource as an agentevals.verdict CloudEvent,
// with the scorer's projected ServiceAccount token.
func (s *scorer) send(ctx context.Context, id string, v Verdict) error {
	token, err := os.ReadFile(s.tokenFile)
	if err != nil {
		return err
	}
	event, err := json.Marshal(map[string]any{
		"specversion": "1.0",
		"id":          id,
		"source":      "agentevals-scorer",
		"type":        "agentevals.verdict",
		"subject":     v.SessionID,
		"data":        v,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.events, bytes.NewReader(event))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/cloudevents+json")
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
		return fmt.Errorf("events endpoint: %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	return nil
}

// call sends a request to agentevals and decodes the data field of its response envelope.
func (s *scorer) call(ctx context.Context, method, path string, body io.Reader, out any) error {
	resp, err := s.open(ctx, method, path, body)
	if err != nil {
		return err
	}
	defer resp.Close()
	var envelope struct {
		Data  json.RawMessage `json:"data"`
		Error *string         `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp, 16<<20)).Decode(&envelope); err != nil {
		return fmt.Errorf("agentevals %s %s: %w", method, path, err)
	}
	if envelope.Error != nil {
		return fmt.Errorf("agentevals %s %s: %s", method, path, *envelope.Error)
	}
	return json.Unmarshal(envelope.Data, out)
}

// open sends a request to agentevals and returns the body of a 200 response.
func (s *scorer) open(ctx context.Context, method, path string, body io.Reader) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, method, s.agentevals.JoinPath(path).String(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("agentevals %s %s: %w", method, path, err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
		return nil, fmt.Errorf("agentevals %s %s: %s: %s", method, path, resp.Status, bytes.TrimSpace(msg))
	}
	return resp.Body, nil
}

var errExportTooLarge = errors.New("session export is larger than -max-export")

// capped reads r and fails with errExportTooLarge once more than left bytes have been read.
type capped struct {
	r    io.Reader
	left int64
}

func (c *capped) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.left -= int64(n)
	if c.left < 0 {
		return 0, errExportTooLarge
	}
	return n, err
}

func truncate(s string) string {
	if len(s) > 500 {
		return s[:500] + "..."
	}
	return s
}
