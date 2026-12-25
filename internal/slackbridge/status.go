package slackbridge

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var statusCalls, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_statuses_total",
	metric.WithDescription("Calls that set, refreshed or cleared the status in a Slack thread, by outcome."))

const (
	// statusLasts is how long Slack shows a status after the app set it.
	statusLasts = 2 * time.Minute
	// statusRefresh leaves room for two more tries before Slack removes the status.
	statusRefresh = time.Minute
	statusRetry   = 10 * time.Second
	// maxStatusRetries bounds how often the wait after a failed call doubles.
	maxStatusRetries = 6
	// maxStatus is Slack's limit on a loading message. Slack documents none for a status.
	maxStatus = 50
)

// answering is the status in a conversation's thread while the agent has a message.
const answering = "is working on a reply..."

// unbracket keeps a status from mentioning anyone. Slack doesn't say whether it reads a status as
// mrkdwn or shows it as it is, and an escape would show in the second case.
var unbracket = strings.NewReplacer("<", "‹", ">", "›").Replace

// workingOn is the status in a run's thread. Slack puts the app's name before it.
func workingOn(name string) string {
	return truncate("is working: "+unbracket(name), maxStatus)
}

// statuses keeps the status line that Slack shows in a thread while an agent works. The bridge
// says what each thread should show, and settle makes Slack show it, so no post or poll waits for
// a status call (TestAStuckStatusHoldsUpNothing).
type statuses struct {
	slack  *slack.Client
	logger *slog.Logger
	now    func() time.Time
	// lease is how long a status stays without a read that confirms it.
	lease time.Duration
	wake  wake

	mu sync.Mutex
	// threads are the threads with a status, or with one to clear, by talkKey.
	threads map[string]*threadStatus
	// wait is when Slack last asked the bridge to wait until.
	wait time.Time
}

type threadStatus struct {
	*thread
	// want is the text to show until expires, or "" for none.
	want    string
	expires time.Time
	// shown is what Slack may show since set, or "" for nothing. next is when the next call
	// for the thread is due.
	shown     string
	set, next time.Time
	fails     int
	// posts counts the posts in the thread. Each takes the status away.
	posts int
	// cause is the span that last changed what the thread should show.
	cause trace.SpanContext
}

func newStatuses(api *slack.Client, interval time.Duration, logger *slog.Logger) *statuses {
	return &statuses{slack: api, logger: logger, now: time.Now, lease: time.Minute + 2*interval, wake: make(wake, 1), threads: map[string]*threadStatus{}}
}

// want says what t should show, or "" for nothing. It has to be said again within the lease, or
// the status goes away, because the bridge no longer knows that the work goes on
// (TestAStatusEndsWhenTheInboxIsGone).
func (s *statuses) want(ctx context.Context, t *thread, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := talkKey(t.channel, t.ts)
	st := s.threads[key]
	if st == nil {
		if text == "" {
			return
		}
		st = &threadStatus{thread: t}
		s.threads[key] = st
	}
	st.expires = s.now().Add(s.lease)
	if text != st.want {
		st.want = text
		s.due(ctx, st)
	}
}

// posted says that the app posted in t, which takes the status away in Slack.
func (s *statuses) posted(ctx context.Context, t *thread) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.threads[talkKey(t.channel, t.ts)]; st != nil {
		st.posts++
		s.due(ctx, st)
	}
}

// due makes a call for st now, unless the last one failed. The caller holds s.mu.
func (s *statuses) due(ctx context.Context, st *threadStatus) {
	st.cause = trace.SpanContextFromContext(ctx)
	if st.fails == 0 {
		st.next = s.now()
	}
	s.wake.now()
}

// wake ends a wait early.
type wake chan struct{}

func (w wake) now() {
	select {
	case w <- struct{}{}:
	default:
	}
}

// keepSettling calls settle again after the time it returns, or once w wakes it.
func keepSettling(ctx context.Context, w wake, settle func(context.Context) time.Duration) error {
	for {
		timer := time.NewTimer(settle(ctx))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-w:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// settle makes each call that is due, and returns how long until the next one is.
func (s *statuses) settle(ctx context.Context) time.Duration {
	for ctx.Err() == nil {
		st, wait := s.first()
		if wait > 0 {
			return wait
		}
		s.call(ctx, st)
	}
	return 0
}

// first is the thread whose call is due first, and how long until then.
func (s *statuses) first() (*threadStatus, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var first *threadStatus
	at := now.Add(statusRefresh)
	for key, st := range s.threads {
		if st.want != "" && !now.Before(st.expires) {
			st.want = ""
			if st.fails == 0 {
				st.next = now
			}
		}
		if st.want == "" && (st.shown == "" || now.Sub(st.set) >= statusLasts) {
			delete(s.threads, key)
			continue
		}
		next := st.next
		if st.want != "" && st.expires.Before(next) {
			next = st.expires
		}
		if next.Before(at) {
			first, at = st, next
		}
	}
	if s.wait.After(at) {
		at = s.wait
	}
	return first, at.Sub(now)
}

// call asks Slack to show what st wants. Only a change of the text or a failure has a span,
// since a refresh a minute for each thread would crowd the traces. The HTTP client makes none
// either, because no span is open around a refresh (TestAStatusRefreshLeavesNoTrace).
func (s *statuses) call(ctx context.Context, st *threadStatus) {
	s.mu.Lock()
	text, posts, changed := st.want, st.posts, st.want != st.shown
	attrs := append(st.attributes(), attribute.String("slack.status", text))
	params := slack.AssistantThreadsSetStatusParameters{ChannelID: st.channel, ThreadTS: st.ts, Status: text}
	ctx = trace.ContextWithSpanContext(ctx, st.cause)
	s.mu.Unlock()

	var err error
	if changed {
		sctx, span := start(ctx, "slack status", attrs...)
		if err = s.slack.SetAssistantThreadsStatusContext(sctx, params); err != nil {
			fail(span, causeOf(err))
		}
		span.End()
	} else if err = s.slack.SetAssistantThreadsStatusContext(ctx, params); err != nil {
		mark(ctx, "slack status", causeOf(err), attrs...)
	}

	if ctx.Err() != nil {
		return
	}
	outcome := "refreshed"
	switch {
	case err != nil:
		outcome = failed
		s.logger.WarnContext(ctx, "set a thread's status", "channel", st.channel, "thread", st.ts, "error", err)
	case text == "":
		outcome = "cleared"
	case changed:
		outcome = "set"
	}
	countOutcome(ctx, statusCalls, outcome)

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	limited, isLimited := errors.AsType[*slack.RateLimitedError](err)
	_, isRefused := errors.AsType[slack.SlackErrorResponse](err)
	switch {
	case isLimited:
		s.wait = now.Add(limited.RetryAfter)
		return
	case err != nil:
		// The bridge doesn't know whether Slack took a call that got no answer.
		if !isRefused && text != "" {
			st.shown, st.set = text, now
		}
		st.next = now.Add(statusRetry << min(st.fails, maxStatusRetries))
		st.fails++
		return
	}
	st.fails, st.shown, st.set = 0, text, now
	// A post during the call may have come before or after the status, and want may have changed.
	if st.posts == posts && st.want == text {
		st.next = now.Add(statusRefresh)
	} else {
		st.next = now
	}
}
