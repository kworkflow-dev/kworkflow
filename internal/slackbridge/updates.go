package slackbridge

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var checklistUpdates, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_checklist_updates_total",
	metric.WithDescription("Changes to the first message of a run's Slack thread, and to an agent's answers, by outcome."))

const (
	// updateSpacing keeps the bridge under the 50 changes a minute that Slack allows an app, with
	// room for the answers to tasks.
	updateSpacing = 2 * time.Second
	updateRetry   = 10 * time.Second
	// maxUpdateRetries bounds how often the wait after a failed change doubles.
	maxUpdateRetries = 6
)

// updates changes messages in runs' threads: the first message as the run goes on, and the answers
// that revise changes. The bridge says what each should show, and settle changes it, so no post or
// poll waits for a change (TestAStuckUpdateHoldsUpNothing).
type updates struct {
	update func(ctx context.Context, t *thread, ts string, p threadPost) error
	now    func() time.Time
	wake   wake

	mu    sync.Mutex
	posts map[postAt]*postState
	// wait is when the next change may go to Slack.
	wait time.Time
}

// postAt is the bridge's message at ts in t.
type postAt struct {
	t  *thread
	ts string
}

type postState struct {
	// want is the message to show, and shown what Slack has, by threadPost.shown. It is "" when
	// the bridge doesn't know.
	want  threadPost
	shown string
	next  time.Time
	fails int
	// cause is the span that last changed want.
	cause trace.SpanContext
}

func newUpdates(update func(context.Context, *thread, string, threadPost) error) *updates {
	return &updates{update: update, now: time.Now, wake: make(wake, 1), posts: map[postAt]*postState{}}
}

// want says what t's message at ts should show.
func (u *updates) want(ctx context.Context, t *thread, ts string, p threadPost) {
	u.mu.Lock()
	defer u.mu.Unlock()
	m := postAt{t, ts}
	st := u.posts[m]
	if st == nil {
		st = &postState{}
		if ts == t.first {
			st.shown = t.shown
		}
		u.posts[m] = st
	}
	if st.want.shown == p.shown {
		return
	}
	if st.fails > 0 && onlyCalls(st.want.shown, st.shown) && !onlyCalls(p.shown, st.shown) {
		// The wait is for refused tool calls.
		st.next, st.fails = time.Time{}, 0
	}
	st.want, st.cause = p, trace.SpanContextFromContext(ctx)
	u.wake.now()
}

// forget drops t's messages, and says whether one still lacked a change.
func (u *updates) forget(t *thread) (lacks bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for m, st := range u.posts {
		if m.t == t {
			lacks = lacks || st.want.shown != st.shown
			delete(u.posts, m)
		}
	}
	return lacks
}

// settle makes each change that is due, and returns how long until the next one is.
func (u *updates) settle(ctx context.Context) time.Duration {
	for ctx.Err() == nil {
		m, wait := u.first()
		if wait > 0 {
			return wait
		}
		u.change(ctx, m)
	}
	return 0
}

// callsMark comes before the tool calls in a first message's threadPost.shown.
const callsMark = " calls: "

// onlyCalls says whether two threadPost.shown differ in nothing but the tool calls.
func onlyCalls(a, b string) bool {
	a, _, _ = strings.Cut(a, callsMark)
	b, _, _ = strings.Cut(b, callsMark)
	return a != "" && a == b
}

// first is the message whose change is due first, and how long until then. A change of nothing but
// tool calls gives way to any other that is due (TestToolCallsGiveWay).
func (u *updates) first() (postAt, time.Duration) {
	u.mu.Lock()
	defer u.mu.Unlock()
	now := u.now()
	var first, calls postAt
	at := now.Add(time.Hour)
	callsAt := at
	for m, st := range u.posts {
		switch {
		case st.want.shown == st.shown:
		case onlyCalls(st.want.shown, st.shown):
			if st.next.Before(callsAt) {
				calls, callsAt = m, st.next
			}
		case st.next.Before(at):
			first, at = m, st.next
		}
	}
	if at.After(now) && callsAt.Before(at) {
		first, at = calls, callsAt
	}
	if first.t != nil && u.wait.After(at) {
		at = u.wait
	}
	return first, at.Sub(now)
}

func (u *updates) change(ctx context.Context, m postAt) {
	u.mu.Lock()
	st := u.posts[m]
	if st == nil {
		u.mu.Unlock()
		return
	}
	p := st.want
	ctx = trace.ContextWithSpanContext(ctx, st.cause)
	u.mu.Unlock()

	err := u.update(ctx, m.t, m.ts, p)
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

	u.mu.Lock()
	defer u.mu.Unlock()
	now := u.now()
	u.wait = now.Add(updateSpacing)
	switch {
	case isLimited:
		u.wait = now.Add(max(limited.RetryAfter, updateSpacing))
	case err != nil:
		// Slack may have taken a change that got no answer.
		if onlyCalls(p.shown, st.shown) {
			st.shown, _, _ = strings.Cut(st.shown, callsMark)
			st.shown += callsMark
			if !onlyCalls(st.want.shown, st.shown) {
				// Slack refused tool calls, and want has asked for more since.
				return
			}
		} else {
			st.shown = ""
		}
		st.next = now.Add(updateRetry << min(st.fails, maxUpdateRetries))
		st.fails++
	default:
		st.shown, st.next, st.fails = p.shown, now, 0
	}
}
