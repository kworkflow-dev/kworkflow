package engine

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
)

func TestMatchEventsTestsPendingEventsUnderOneBudget(t *testing.T) {
	ctx := context.Background()
	events := make([]map[string]any, 12)
	body := strings.Repeat("b", 2<<20)
	for i := range events {
		events[i] = map[string]any{"type": "ci", "n": float64(i), "body": body}
	}
	heavy := "event.body.size() > 0 && event.n == 11.0"
	m := matchEvents(ctx, matchInput{Vars: map[string]any{}, Room: maxWaitBytes, Filter: heavy, Events: events})
	if len(m.Indexes) != 0 || m.Retry || m.Err != "" || m.Untested == 0 || m.Untested >= len(events) {
		t.Fatalf("matched = %+v, want some events tested and the rest left for the next budget", m)
	}
	first, batches := len(events)-m.Untested, 1
	for len(m.Indexes) == 0 {
		batch := events[first:]
		m = matchEvents(ctx, matchInput{Vars: map[string]any{}, Room: maxWaitBytes, Filter: heavy, Events: batch})
		batches++
		if m.Retry || len(m.Indexes) == 0 && m.Untested == 0 {
			t.Fatalf("batch %d = %+v", batches, m)
		}
		if len(m.Indexes) == 0 {
			first += len(batch) - m.Untested
		}
	}
	if first+m.Indexes[0] != 11 || batches < 2 {
		t.Fatalf("matched event %d over %d batches, want 11 over at least 2", first+m.Indexes[0], batches)
	}

	m = matchEvents(ctx, matchInput{Vars: map[string]any{}, Room: maxWaitBytes, Filter: "event.n == 3.0", Events: events})
	if !slices.Equal(m.Indexes, []int{3}) || m.Err != "" || m.Untested != 0 {
		t.Fatalf("matched = %+v, want index 3", m)
	}
	m = matchEvents(ctx, matchInput{Vars: map[string]any{}, Room: maxWaitBytes, Filter: "event.missing == 3.0", Events: events})
	if len(m.Indexes) != 0 || m.Retry || m.Err == "" || m.Untested != 0 {
		t.Fatalf("matched = %+v, want every event tested and the shape error reported", m)
	}
}

// What a budget or the room left untested is where the next evaluation goes on, so each event is there once.
func TestMatchEventsGoesOnWhereItStopped(t *testing.T) {
	events := make([]map[string]any, 12)
	body := strings.Repeat("b", 2<<20)
	for i := range events {
		events[i] = map[string]any{"n": i, "body": body}
	}
	for name, room := range map[string]int{"budget": 1 << 30, "room": 7 << 20} {
		var got []int
		calls, full := 0, 0
		for next := 0; next < len(events); calls++ {
			m := matchEvents(context.Background(), matchInput{Vars: map[string]any{}, Room: room, Filter: "event.body.size() > 0", Events: events[next:]})
			if m.Err != "" || len(m.Indexes) == 0 {
				t.Fatalf("%s: matched = %+v after %v", name, m, got)
			}
			for _, i := range m.Indexes {
				got = append(got, next+i)
			}
			if m.Full {
				full++
			}
			next = len(events) - m.Untested
		}
		if !slices.Equal(got, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}) || calls < 2 || (full > 0) != (name == "room") {
			t.Errorf("%s: %d calls, %d of them full, matched %v, want each event once", name, calls, full, got)
		}
	}
}

func TestMatchEventsKeepsTheEventsTestedBeforeADeadline(t *testing.T) {
	events := make([]map[string]any, 12)
	for i := range events {
		events[i] = map[string]any{"n": float64(i)}
	}
	expr.Stall = 400 * time.Millisecond
	t.Cleanup(func() { expr.Stall = 0 })
	m := matchEvents(context.Background(), matchInput{Vars: map[string]any{}, Room: maxWaitBytes, Filter: "event.n == 11.0", Events: events})
	if m.Retry || len(m.Indexes) != 0 || m.Untested == 0 || m.Untested > len(events)-2 {
		t.Fatalf("matched = %+v, want at least two events tested and the rest untested", m)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	m = matchEvents(ctx, matchInput{Vars: map[string]any{}, Room: maxWaitBytes, Filter: "event.n == 11.0", Events: events})
	if !m.Retry || m.Untested != len(events) {
		t.Fatalf("matched = %+v, want a retry with every event untested", m)
	}
}
