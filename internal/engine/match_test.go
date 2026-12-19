package engine

import (
	"context"
	"testing"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
)

func TestMatchEventTestsPendingEventsUnderOneBudget(t *testing.T) {
	ctx := context.Background()
	events := make([]map[string]any, 12)
	for i := range events {
		events[i] = map[string]any{"type": "ci", "n": float64(i)}
	}
	heavy := "lists.range(30000).all(i, i >= 0) && event.n == 11.0"
	start := time.Now()
	m := matchEvent(ctx, heavy, map[string]any{}, events, nil)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("12 events took %v", elapsed)
	}
	if m.Index != -1 || m.Retry || m.Err != "" || m.Untested == 0 || m.Untested >= len(events) {
		t.Fatalf("matched = %+v, want some events tested and the rest left for the next budget", m)
	}
	first, batches := len(events)-m.Untested, 1
	for m.Index < 0 {
		batch := events[first:]
		m = matchEvent(ctx, heavy, map[string]any{}, batch, nil)
		batches++
		if m.Retry || m.Index < 0 && m.Untested == 0 {
			t.Fatalf("batch %d = %+v", batches, m)
		}
		if m.Index < 0 {
			first += len(batch) - m.Untested
		}
	}
	if first+m.Index != 11 || batches < 2 {
		t.Fatalf("matched event %d over %d batches, want 11 over at least 2", first+m.Index, batches)
	}

	m = matchEvent(ctx, "event.n == 3.0", map[string]any{}, events, nil)
	if m.Index != 3 || m.Err != "" || m.Untested != 0 {
		t.Fatalf("matched = %+v, want index 3", m)
	}
	m = matchEvent(ctx, "event.missing == 3.0", map[string]any{}, events, nil)
	if m.Index != -1 || m.Retry || m.Err == "" || m.Untested != 0 {
		t.Fatalf("matched = %+v, want every event tested and the shape error reported", m)
	}
}

func TestMatchEventKeepsTheEventsTestedBeforeADeadline(t *testing.T) {
	events := make([]map[string]any, 12)
	for i := range events {
		events[i] = map[string]any{"n": float64(i)}
	}
	expr.Stall = 400 * time.Millisecond
	t.Cleanup(func() { expr.Stall = 0 })
	m := matchEvent(context.Background(), "event.n == 11.0", map[string]any{}, events, nil)
	if m.Retry || m.Index != -1 || m.Untested == 0 || m.Untested > len(events)-2 {
		t.Fatalf("matched = %+v, want at least two events tested and the rest untested", m)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	m = matchEvent(ctx, "event.n == 11.0", map[string]any{}, events, nil)
	if !m.Retry || m.Untested != len(events) {
		t.Fatalf("matched = %+v, want a retry with every event untested", m)
	}
}
