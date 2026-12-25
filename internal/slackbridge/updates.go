package slackbridge

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var checklistUpdates, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_checklist_updates_total",
	metric.WithDescription("Changes to the first message of a run's Slack thread, by outcome."))

const (
	// updateSpacing keeps the bridge under the 50 changes a minute that Slack allows an app, with
	// room for the answers to tasks.
	updateSpacing = 2 * time.Second
	updateRetry   = 10 * time.Second
	// maxUpdateRetries bounds how often the wait after a failed change doubles.
	maxUpdateRetries = 6
)

// checklists keeps the first message of each run's thread as the run is. The bridge says what each
// should show, and run changes it, so no post or poll waits for a change
// (TestAStuckUpdateHoldsUpNothing).
type checklists struct {
	update func(ctx context.Context, t *thread, ts string, p threadPost) error
	now    func() time.Time
	wake   chan struct{}

	mu      sync.Mutex
	threads map[*thread]*checklistState
	// wait is when the next change may go to Slack.
	wait time.Time
}

type checklistState struct {
	// want is the message to show, and shown what Slack has, by threadPost.shown. It is "" when
	// the bridge doesn't know.
	want  threadPost
	shown string
	next  time.Time
	fails int
	// cause is the span that last changed want.
	cause trace.SpanContext
}

func newChecklists(update func(context.Context, *thread, string, threadPost) error) *checklists {
	return &checklists{update: update, now: time.Now, wake: make(chan struct{}, 1), threads: map[*thread]*checklistState{}}
}

// want says what t's first message should show.
func (c *checklists) want(ctx context.Context, t *thread, p threadPost) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.threads[t]
	if st == nil {
		st = &checklistState{shown: t.shown}
		c.threads[t] = st
	}
	if st.want.shown == p.shown {
		return
	}
	st.want, st.cause = p, trace.SpanContextFromContext(ctx)
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// forget drops t, and says whether its first message still lacked a change.
func (c *checklists) forget(t *thread) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.threads[t]
	delete(c.threads, t)
	return st != nil && st.want.shown != st.shown
}

func (c *checklists) run(ctx context.Context) error {
	for {
		timer := time.NewTimer(c.settle(ctx))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-c.wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// settle makes each change that is due, and returns how long until the next one is.
func (c *checklists) settle(ctx context.Context) time.Duration {
	for ctx.Err() == nil {
		t, wait := c.first()
		if wait > 0 {
			return wait
		}
		c.change(ctx, t)
	}
	return 0
}

// first is the thread whose change is due first, and how long until then.
func (c *checklists) first() (*thread, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	var first *thread
	at := now.Add(time.Hour)
	for t, st := range c.threads {
		if st.want.shown != st.shown && st.next.Before(at) {
			first, at = t, st.next
		}
	}
	if first != nil && c.wait.After(at) {
		at = c.wait
	}
	return first, at.Sub(now)
}

func (c *checklists) change(ctx context.Context, t *thread) {
	c.mu.Lock()
	st := c.threads[t]
	if st == nil {
		c.mu.Unlock()
		return
	}
	p := st.want
	ctx = trace.ContextWithSpanContext(ctx, st.cause)
	c.mu.Unlock()

	err := c.update(ctx, t, t.ts, p)
	if ctx.Err() != nil {
		return
	}
	limited, isLimited := errors.AsType[*slack.RateLimitedError](err)
	outcome := "updated"
	switch {
	case isLimited:
		outcome = "limited"
	case err != nil:
		outcome = failed
	}
	countOutcome(ctx, checklistUpdates, outcome)

	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.wait = now.Add(updateSpacing)
	switch {
	case isLimited:
		c.wait = now.Add(limited.RetryAfter)
	case err != nil:
		// Slack may have taken a change that got no answer.
		st.shown = ""
		st.next = now.Add(updateRetry << min(st.fails, maxUpdateRetries))
		st.fails++
	default:
		st.shown, st.next, st.fails = p.shown, now, 0
	}
}
