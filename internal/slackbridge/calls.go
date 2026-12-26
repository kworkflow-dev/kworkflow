package slackbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path"
	"slices"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var (
	slackCalls, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_calls_total",
		metric.WithDescription("Calls to Slack, by method, outcome and error."))
	inboxCalls, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_inbox_calls_total",
		metric.WithDescription("The Slack bridge's calls to the inbox, by outcome and error."))
)

// countCall counts a call that ended with err.
func countCall(ctx context.Context, c metric.Int64Counter, err error, attrs ...attribute.KeyValue) {
	outcome, code := labelsOf(err)
	c.Add(ctx, 1, metric.WithAttributes(append(attrs, attribute.String("outcome", outcome), attribute.String("error", code))...))
}

// accessCodes are Slack's errors that last until someone changes the app, its token or the channel.
// KworkflowSlackAccessRefused names each of them (TestTheAccessAlertNamesEachCode).
var accessCodes = []string{"access_denied", "account_inactive", "channel_not_found", "ekm_access_denied", "invalid_auth", "is_archived",
	"missing_scope", "no_permission", "not_allowed_token_type", "not_authed", "not_in_channel", "org_login_required", "restricted_action",
	"team_access_not_granted", "token_expired", "token_revoked"}

// labelCodes are the errors of Slack that kw_slack_calls_total names. Any other is "other" there, since
// a proxy can answer with anything, and the call's span has it.
var labelCodes = slices.Concat(accessCodes, contentRefusals, unsureCodes, []string{"already_reacted", "cannot_reply_to_message",
	"cant_update_message", "edit_window_closed", "message_not_found", "no_reaction", "ratelimited", "request_timeout", "thread_not_found", "user_not_in_channel"})

var errBadAnswer = errors.New("the answer isn't Slack's")

// labelsOf are the labels of a call that ended with err. They take a bounded set of values, whatever
// the answer was (TestAnswersThatAreNotSlacks).
func labelsOf(err error) (outcome, code string) {
	if err == nil {
		return "ok", ""
	}
	known := func(status int) string {
		if http.StatusText(status) == "" {
			return "other"
		}
		return causeOf(err)
	}
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok {
		if slices.Contains(labelCodes, e.Err) {
			return refused, e.Err
		}
		return refused, "other"
	}
	if _, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		return "limited", causeOf(err)
	}
	if e, ok := errors.AsType[slack.StatusCodeError](err); ok {
		return failed, known(e.Code)
	}
	if e, ok := errors.AsType[*inboxError](err); ok {
		if e.status < http.StatusInternalServerError {
			return refused, known(e.status)
		}
		return failed, known(e.status)
	}
	_, network := errors.AsType[*net.OpError](err)
	_, file := errors.AsType[*fs.PathError](err)
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, errBadAnswer), os.IsTimeout(err):
		return failed, causeOf(err)
	case network, errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return failed, "connection"
	case file:
		return failed, "token_file"
	}
	return failed, "other"
}

// HTTPClient is the client the bridge calls the inbox with. It traces each call and ends one that
// takes longer than timeout.
func HTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: otelhttp.NewTransport(http.DefaultTransport)}
}

// SlackClient is the client the bridge calls Slack's Web API with. It also counts each call.
func SlackClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, CheckRedirect: noRedirect, Transport: otelhttp.NewTransport(toSlack{})}
}

// webhook answers /kw. It isn't a SlackClient, because otelhttp records the full URL and a
// response URL is a credential, as TestCommandSpansHideTheResponseURL shows.
var webhook = &http.Client{Timeout: 30 * time.Second, CheckRedirect: noRedirect, Transport: toSlack{method: "response_url"}}

// noRedirect keeps a redirect's path out of the method label. The Web API sends none.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// toSlack counts each call and gives the span of one that Slack refused, or that something else
// answered, error status and a cause.
type toSlack struct {
	// method is what to count the calls as, or "" for the Web API's method in the path.
	method string
}

func (t toSlack) RoundTrip(r *http.Request) (*http.Response, error) {
	end := func(err error) {
		// The client cuts a late call off with an error that can read as a cancelled one.
		if by, ok := r.Context().Deadline(); ok && err != nil && !time.Now().Before(by) {
			err = context.DeadlineExceeded
		}
		method := t.method
		if method == "" {
			method = path.Base(r.URL.Path)
		}
		countCall(r.Context(), slackCalls, err, attribute.String("method", method))
		if err != nil {
			fail(trace.SpanFromContext(r.Context()), causeOf(err))
		}
	}
	res, err := http.DefaultTransport.RoundTrip(r)
	switch {
	case err != nil:
		end(err)
	case res.StatusCode == http.StatusTooManyRequests:
		end(&slack.RateLimitedError{})
	case res.StatusCode != http.StatusOK:
		end(slack.StatusCodeError{Code: res.StatusCode})
	case t.method != "":
		// Slack answers a response URL with a plain "ok".
		end(nil)
	default:
		res.Body = &answerBody{ReadCloser: res.Body, end: end}
	}
	return res, err
}

// maxRefusal bounds what answerBody keeps. A refusal is a code and a few details.
const maxRefusal = 16 << 10

// answerBody finds out from what its reader reads whether Slack did what a call asked, and reads
// nothing itself. The call's span can end before the body closes, so it looks after each read.
type answerBody struct {
	io.ReadCloser
	// end gets the call's error once.
	end  func(error)
	head []byte
	// long says that the answer is too long to be a refusal.
	long, done bool
}

func (b *answerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	switch {
	case b.done:
	case b.long:
		if err != nil && !errors.Is(err, io.EOF) {
			b.finish(err)
		}
	default:
		b.head = append(b.head, p[:n]...)
		b.look(err)
		if len(b.head) > maxRefusal {
			b.long, b.head = true, nil
		}
	}
	return n, err
}

func (b *answerBody) look(err error) {
	var answer struct {
		OK    *bool
		Error string
	}
	head := bytes.TrimSpace(b.head)
	switch whole := json.NewDecoder(bytes.NewReader(head)).Decode(&answer) == nil; {
	case whole && answer.OK != nil && *answer.OK:
		b.finish(nil)
	case whole && answer.OK != nil:
		b.finish(slack.SlackErrorResponse{Err: answer.Error})
	case whole, len(head) > 0 && head[0] != '{', errors.Is(err, io.EOF):
		b.finish(errBadAnswer)
	case err != nil:
		b.finish(err)
	}
}

func (b *answerBody) finish(err error) {
	b.done, b.head = true, nil
	b.end(err)
}

// Close ends a call whose answer never said how it went.
func (b *answerBody) Close() error {
	switch {
	case b.done:
	case b.long:
		b.finish(nil)
	default:
		b.finish(errBadAnswer)
	}
	return b.ReadCloser.Close()
}
