// Command scorer scores each completed agentevals session of the agents named in its gates
// against a golden EvalSet, and sends each verdict to a kagent-workflows direct EventSource
// as an agentevals.verdict event, so a workflow can gate on one agent step's score without
// trusting a model to report it.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	agentevals := flag.String("agentevals-url", "http://agentevals.agentevals.svc.cluster.local:8001", "agentevals' REST API")
	events := flag.String("events-url", "", "the direct EventSource that receives verdicts, such as http://kagent-workflows-server.kagent-workflows.svc:8080/v1/events/kagent/agentevals-verdicts")
	tokenFile := flag.String("token-file", "/var/run/secrets/kagent-workflows/token", "projected ServiceAccount token sent to the EventSource, reread for each verdict")
	gates := flag.String("gates", "/etc/scorer/gates.json", "JSON list of gates, each {agent, evalSet, thresholds}")
	evalSets := flag.String("eval-sets", "/eval-sets", "directory of golden EvalSets, one <name>.json each")
	every := flag.Duration("poll", 5*time.Second, "how often to list agentevals' sessions")
	maxExport := flag.Int64("max-export", 32<<20, "the largest session export, in bytes, the scorer sends to agentevals")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := newScorer(*agentevals, *events, *tokenFile, *gates, *evalSets, *maxExport, logger)
	if err != nil {
		logger.Error("scorer not started", "error", err)
		os.Exit(1)
	}
	defer s.evalSets.Close()
	run(ctx, s, *every)
}

func newScorer(agentevals, events, tokenFile, gatesFile, evalSets string, maxExport int64, logger *slog.Logger) (*scorer, error) {
	if events == "" {
		return nil, errors.New("-events-url is required")
	}
	base, err := url.Parse(agentevals)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(gatesFile)
	if err != nil {
		return nil, err
	}
	gates, err := parseGates(raw)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(evalSets)
	if err != nil {
		return nil, err
	}
	return &scorer{
		agentevals: base, events: events, tokenFile: tokenFile, client: &http.Client{Timeout: time.Minute},
		evalSets: root, gates: gates, maxExport: maxExport, logger: logger,
		done: map[string]bool{}, unsent: map[string]Verdict{},
	}, nil
}

// run polls until ctx ends. Its first successful poll only marks the sessions agentevals
// already holds as done. A session that completed while no scorer ran gets no verdict, so
// its run's wait times out and alerts.
func run(ctx context.Context, s *scorer, every time.Duration) {
	s.logger.InfoContext(ctx, "polling", "agentevals", s.agentevals.String(), "events", s.events)
	primed := false
	for {
		if err := s.poll(ctx, primed); err != nil {
			s.logger.WarnContext(ctx, "poll failed", "error", err)
		} else {
			primed = true
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}
