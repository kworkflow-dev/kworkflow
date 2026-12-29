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
	"strconv"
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

	maxRequest = 1 << 20
	// answerWithin is when a request gets a 503 that nothing answered. Slack waits three seconds.
	answerWithin = ackWithin + 300*time.Millisecond
	// lookAfterRetry is the shortest time between two looks for missed messages that a last retry starts.
	lookAfterRetry = 10 * time.Minute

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
}

func refuse(kind string, status int, reason string) result {
	return result{kind: kind, status: status, reason: reason}
}

// Requests takes Slack's events, clicks and commands as HTTP requests, signed with the secret in secretFile, and has
// Run handle them. It reads the file for each request, so a new secret works without a restart
// (TestASigningSecretThatChanges). It answers nothing before the signature is right (TestARequestThatSlackDidNotSign).
func (b *Bridge) Requests(secretFile string) http.Handler {
	lines := &httpx.Lines{}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := start(r.Context(), requestSpan)
		defer span.End()
		got := b.takeRequest(ctx, w, r, secretFile)
		outcome := taken
		switch {
		case got.status >= http.StatusInternalServerError:
			outcome = failed
		case got.status >= http.StatusBadRequest:
			outcome = refused
		}
		span.SetAttributes(attribute.String("slack.kind", got.kind), attribute.String("slack.outcome", outcome))
		if outcome != taken {
			span.SetAttributes(attribute.String("slack.reason", got.reason))
			fail(span, got.reason)
			lines.Do(got.reason, func() {
				b.logger.WarnContext(ctx, "slack request not taken", "kind", got.kind, "status", got.status, "reason", got.reason)
			})
		}
		countRequest(ctx, 1, got.kind, outcome, got.reason)
		if got.reason == "malformed" {
			// Slack signed it, so the same bytes would come again.
			w.Header().Set("X-Slack-No-Retry", "1")
		}
		w.WriteHeader(got.status)
		_, _ = io.WriteString(w, got.challenge)
	})
}

func (b *Bridge) takeRequest(ctx context.Context, w http.ResponseWriter, r *http.Request, secretFile string) result {
	if r.Method != http.MethodPost {
		return refuse(unknownKind, http.StatusMethodNotAllowed, "method")
	}
	tooLarge := httpx.Error(http.StatusRequestEntityTooLarge, "too large")
	body, err := httpx.ReadBody(w, r, maxRequest, tooLarge)
	if err != nil {
		if errors.Is(err, tooLarge) {
			return refuse(unknownKind, http.StatusRequestEntityTooLarge, "too_large")
		}
		return refuse(unknownKind, http.StatusBadRequest, "body")
	}
	secret, err := os.ReadFile(secretFile)
	// An empty secret would sign for anyone.
	if secret = bytes.TrimSpace(secret); err != nil || len(secret) == 0 {
		return refuse(unknownKind, http.StatusServiceUnavailable, "no_secret")
	}
	verifier, err := slack.NewSecretsVerifier(r.Header, string(secret))
	if errors.Is(err, slack.ErrExpiredTimestamp) {
		return refuse(unknownKind, http.StatusUnauthorized, "stale")
	}
	if err == nil {
		_, _ = verifier.Write(body)
		err = verifier.Ensure()
	}
	if err != nil {
		return refuse(unknownKind, http.StatusUnauthorized, "bad_signature")
	}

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
	// Slack tried for at least a minute, so it may have dropped other events (TestALastRetryStartsALook).
	if last := b.retryLook.Load(); d.retry >= lastRetry && time.Since(time.Unix(last, 0)) > lookAfterRetry && b.retryLook.CompareAndSwap(last, time.Now().Unix()) {
		b.gaps.now()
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
		if check, ok := event.Data.(*slackevents.EventsAPIURLVerificationEvent); ok {
			return d, challengeKind, check.Challenge, nil
		}
		return delivery{data: event}, eventKind, "", nil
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
		case d := <-b.incoming:
			b.dispatch(trace.ContextWithSpan(ctx, d.span), d)
		}
	}
}
