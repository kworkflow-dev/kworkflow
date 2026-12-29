package slackbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	// RequestsPath is where the bridge takes Slack's events, clicks and commands in webhook mode.
	RequestsPath = "/slack/events"
	// RequestConnections is how many connections the listener for Slack's requests has open at a time. Each can
	// cost its headers, up to httpx.MaxHeaderBytes, before the bridge sees a request.
	RequestConnections = 256

	maxRequest = 1 << 20
	// answerWithin is when a request gets a 503 that nothing answered. Slack waits three seconds.
	answerWithin = ackWithin + 300*time.Millisecond
	// lookAfterRetry is the shortest time between two looks for missed messages that a retry of Slack starts.
	lookAfterRetry = 10 * time.Minute
	// smallPlaces bodies of up to smallBody arrive at a time, and largePlaces larger ones.
	smallPlaces = 192
	smallBody   = 64 << 10
	largePlaces = 4
	// placeWithin is how long a body waits for a place, and readWithin how long it may take to arrive.
	placeWithin = 2 * time.Second
	readWithin  = 3 * time.Second

	requestSpan = "slack request"
)

// The kinds of a request in kw_slack_requests_total.
const (
	eventKind     = "event"
	clickKind     = "click"
	commandKind   = "command"
	challengeKind = "challenge"
	unknownKind   = "unknown"
)

// taken is the outcome of a request that got a 2xx.
const taken = "taken"

var requests, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_requests_total",
	metric.WithDescription("Slack's requests to the bridge in webhook mode, by kind, outcome and reason."))

func countRequest(ctx context.Context, n int64, kind, outcome, reason string) {
	requests.Add(ctx, n, metric.WithAttributes(attribute.String("kind", kind), attribute.String("outcome", outcome), attribute.String("reason", reason)))
}

// result is what the bridge made of one HTTP request from Slack.
type result struct {
	kind string
	// status is the answer. reason says why it isn't a 200.
	status int
	reason string
	// challenge is the text that Slack wants back when it checks the URL.
	challenge string
	// unsigned says that the signature didn't hold.
	unsigned bool
}

func refuse(kind string, status int, reason string) result {
	return result{kind: kind, status: status, reason: reason}
}

// unsigned is the result for a request whose signature doesn't hold. Anyone can send one.
func unsigned(status int, reason string) result {
	return result{kind: unknownKind, status: status, reason: reason, unsigned: true}
}

func (r result) outcome() string {
	switch {
	case r.unsigned:
		return "unsigned"
	case r.status >= http.StatusInternalServerError:
		return failed
	case r.status >= http.StatusBadRequest:
		return refused
	}
	return taken
}

// places are buffers of one size for bodies that nobody has signed for yet. The bridge keeps them, so a request that
// Slack didn't sign allocates nothing. With every place taken, one more body cuts off the oldest sender and waits
// for its place.
type places struct {
	// free has a buffer for each place that nobody holds, which is nil until its first use.
	free chan []byte
	size int
	mu   sync.Mutex
	// held has the senders that hold a place, oldest first.
	held []*sender
}

func newPlaces(n, size int) *places {
	p := &places{free: make(chan []byte, n), size: size}
	for range n {
		p.free <- nil
	}
	return p
}

func (p *places) take(ctx context.Context, s *sender) ([]byte, bool) {
	var place []byte
	select {
	case place = <-p.free:
	default:
		p.mu.Lock()
		if len(p.held) > 0 {
			p.held[0].cut()
			p.held = p.held[1:]
		}
		p.mu.Unlock()
		wait := time.NewTimer(placeWithin)
		defer wait.Stop()
		select {
		case place = <-p.free:
		case <-wait.C:
			return nil, false
		case <-ctx.Done():
			return nil, false
		}
	}
	if place == nil {
		place = make([]byte, p.size)
	}
	p.mu.Lock()
	p.held = append(p.held, s)
	p.mu.Unlock()
	return place, true
}

func (p *places) give(place []byte, s *sender) {
	p.mu.Lock()
	p.held = slices.DeleteFunc(p.held, func(other *sender) bool { return other == s })
	p.mu.Unlock()
	p.free <- place
}

// sender is a request whose body arrives.
type sender struct {
	body io.Reader
	w    http.ResponseWriter
	over atomic.Bool
}

func (s *sender) Read(p []byte) (int, error) {
	if s.over.Load() {
		return 0, os.ErrDeadlineExceeded
	}
	return s.body.Read(p)
}

func (s *sender) cut() {
	s.over.Store(true)
	_ = http.NewResponseController(s.w).SetReadDeadline(time.Now())
}

// arriving bounds what requests cost before their signature holds, at 16 MiB. A body arrives in a small place. Slack's
// are small, and there are more small places than an ingress should let one address open connections, so a late body
// of Slack keeps its place (TestSlowBodiesDontKeepSlackOut). A body that outgrows it moves to one of a few large
// places, as the body at the limit does in TestARequestThatSlackDidNotSign.
type arriving struct{ small, large *places }

// signed returns a copy of the body of a request that Slack signed with the secret in secretFile, or why it isn't
// one. It reads no body before the headers have a fresh timestamp and a signature (TestARequestThatSlackDidNotSign).
func (a *arriving) signed(w http.ResponseWriter, r *http.Request, secretFile string) ([]byte, result) {
	if r.Method != http.MethodPost {
		return nil, unsigned(http.StatusMethodNotAllowed, "method")
	}
	secret, err := os.ReadFile(secretFile)
	// An empty secret would sign for anyone.
	if secret = bytes.TrimSpace(secret); err != nil || len(secret) == 0 {
		return nil, unsigned(http.StatusServiceUnavailable, "no_secret")
	}
	verifier, err := slack.NewSecretsVerifier(r.Header, string(secret))
	if errors.Is(err, slack.ErrExpiredTimestamp) {
		return nil, unsigned(http.StatusUnauthorized, "stale")
	}
	if err != nil {
		return nil, unsigned(http.StatusUnauthorized, "no_signature")
	}
	s := &sender{body: r.Body, w: w}
	// Slack gives up after three seconds, so a body that takes longer is of no use.
	defer time.AfterFunc(readWithin, s.cut).Stop()
	// httpx starts a deadline of its own at the body's first read, which would undo a cut that came before it.
	_, _ = r.Body.Read(nil)
	place, ok := a.small.take(r.Context(), s)
	if !ok {
		return nil, unsigned(http.StatusServiceUnavailable, "busy")
	}
	n, err := io.ReadFull(s, place)
	if err != nil {
		defer a.small.give(place, s)
	} else {
		large, ok := a.large.take(r.Context(), s)
		n = copy(large, place)
		a.small.give(place, s)
		if !ok {
			return nil, unsigned(http.StatusServiceUnavailable, "busy")
		}
		defer a.large.give(large, s)
		var more int
		if more, err = io.ReadFull(s, large[n:]); err == nil {
			return nil, unsigned(http.StatusRequestEntityTooLarge, "too_large")
		}
		place, n = large, n+more
	}
	if err != io.EOF && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, unsigned(http.StatusBadRequest, "body")
	}
	_, _ = verifier.Write(place[:n])
	if verifier.Ensure() != nil {
		return nil, unsigned(http.StatusUnauthorized, "bad_signature")
	}
	return bytes.Clone(place[:n]), result{}
}

// Requests takes Slack's events, clicks and commands as HTTP requests, signed with the secret in secretFile, and has
// Run handle them. It reads the file for each request, so a new secret works without a restart
// (TestASigningSecretThatChanges). Before the signature is right it answers nothing and starts no span
// (TestARequestThatSlackDidNotSign).
func (b *Bridge) Requests(secretFile string) http.Handler {
	lines := &httpx.Lines{}
	bodies := &arriving{small: newPlaces(smallPlaces, smallBody), large: newPlaces(largePlaces, maxRequest+1)}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		body, got := bodies.signed(w, r, secretFile)
		if got.status == 0 {
			var span trace.Span
			ctx, span = start(ctx, requestSpan)
			defer span.End()
			got = b.takeRequest(ctx, r, body)
			span.SetAttributes(attribute.String("slack.kind", got.kind), attribute.String("slack.outcome", got.outcome()))
			if got.reason != "" {
				span.SetAttributes(attribute.String("slack.reason", got.reason))
				fail(span, got.reason)
			}
		}
		if got.reason != "" {
			lines.Do(got.reason, func() {
				b.logger.WarnContext(ctx, "slack request not taken", "kind", got.kind, "status", got.status, "reason", got.reason, "secret_file", secretFile)
			})
		}
		countRequest(ctx, 1, got.kind, got.outcome(), got.reason)
		if got.reason == "malformed" {
			// Slack signed it, so the same bytes would come again.
			w.Header().Set("X-Slack-No-Retry", "1")
		}
		w.WriteHeader(got.status)
		_, _ = io.WriteString(w, got.challenge)
	})
}

func (b *Bridge) takeRequest(ctx context.Context, r *http.Request, body []byte) result {
	d, kind, challenge, err := parseRequest(r, body)
	if err != nil {
		return refuse(kind, http.StatusBadRequest, "malformed")
	}
	if kind == challengeKind {
		return result{kind: kind, status: http.StatusOK, challenge: challenge}
	}
	d.retry, _ = strconv.Atoi(r.Header.Get("X-Slack-Retry-Num"))
	d.span = trace.SpanFromContext(ctx)
	answer := make(chan bool, 1)
	d.reply = func(taken bool) {
		select {
		case answer <- taken:
		default:
		}
	}
	// Slack sends again what it couldn't deliver, so it may have dropped other events (TestARetryStartsALook).
	if last := b.retryLook.Load(); d.retry > 0 && time.Since(time.Unix(last, 0)) > lookAfterRetry && b.retryLook.CompareAndSwap(last, time.Now().Unix()) {
		b.gaps.now()
	}
	late := time.NewTimer(answerWithin)
	defer late.Stop()
	select {
	case b.incoming <- d:
	case <-late.C:
		return refuse(kind, http.StatusServiceUnavailable, "not_running")
	case <-ctx.Done():
		return refuse(kind, http.StatusServiceUnavailable, "canceled")
	}
	select {
	case ok := <-answer:
		if !ok {
			return refuse(kind, http.StatusServiceUnavailable, "not_stored")
		}
	case <-late.C:
		return refuse(kind, http.StatusServiceUnavailable, "timeout")
	case <-ctx.Done():
		return refuse(kind, http.StatusServiceUnavailable, "canceled")
	}
	return result{kind: kind, status: http.StatusOK}
}

// parseRequest reads a signed body as what Slack sends: an event as JSON, and a click or a command as a form.
func parseRequest(r *http.Request, body []byte) (d delivery, kind, challenge string, err error) {
	if media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); media == "application/json" {
		event, err := slackevents.ParseEvent(body, slackevents.OptionNoVerifyToken())
		if err != nil {
			return d, eventKind, "", err
		}
		check, isCheck := event.Data.(*slackevents.EventsAPIURLVerificationEvent)
		switch {
		case event.Type == slackevents.URLVerification && isCheck:
			return d, challengeKind, check.Challenge, nil
		case event.Type == slackevents.CallbackEvent:
			return delivery{data: event}, eventKind, "", nil
		}
		return d, unknownKind, "", errors.New("neither an event nor a check of the URL")
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	cmd, err := slack.SlashCommandParse(r)
	if err != nil {
		return d, unknownKind, "", err
	}
	if payload := r.PostForm.Get("payload"); payload != "" {
		var click slack.InteractionCallback
		if err := json.Unmarshal([]byte(payload), &click); err != nil {
			return d, clickKind, "", err
		}
		return delivery{data: click}, clickKind, "", nil
	}
	if r.PostForm.Get("ssl_check") == "1" {
		return d, challengeKind, "", nil
	}
	if cmd.Command == "" {
		return d, unknownKind, "", errors.New("neither a click nor a command")
	}
	return delivery{data: cmd}, commandKind, "", nil
}

// takeRequests handles what Requests takes until ctx ends.
func (b *Bridge) takeRequests(ctx context.Context) error {
	countRequest(ctx, 0, eventKind, taken, "")
	// A bridge that starts may come after a time in which Slack reached nobody.
	b.gaps.now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		// Slack may have reached nobody for longer than it tries, and the bridge can't see that
		// (TestAQuietBridgeLooksForMissedMessages). Bridges look at the same minute, so a thread reads once.
		case <-time.After(time.Until(time.Now().Truncate(b.lookEvery).Add(b.lookEvery))):
			b.gaps.now()
		case d := <-b.incoming:
			b.dispatch(trace.ContextWithSpan(ctx, d.span), d)
		}
	}
}
