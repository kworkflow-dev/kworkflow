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

// denied is the outcome of a call that Slack refused with one of accessCodes.
const denied = "denied"

// accessCodes are Slack's errors that last until someone changes the app, its token or the channel.
var accessCodes = []string{"access_denied", "account_inactive", "channel_not_found", "ekm_access_denied", "feature_disabled", "invalid_auth",
	"invalid_origin_link", "is_archived", "missing_scope", "no_permission", "not_allowed_token_type", "not_authed", "not_authorized", "not_in_channel",
	"org_login_required", "origin_channel_externally_shared", "origin_channel_is_file_channel", "restricted_action", "team_access_not_granted",
	"token_expired", "token_revoked", "user_not_enabled"}

// labelCodes are the errors of Slack that kw_slack_calls_total names. Any other is "other" there, since
// a proxy can answer with anything, and the call's span has it.
var labelCodes = slices.Concat(accessCodes, contentRefusals, unsureCodes, []string{"already_reacted", "cannot_reply_to_message",
	"cant_update_message", "edit_window_closed", "invite_failed", metadataTooLarge, "message_not_found", "no_reaction", "open_failed", "ratelimited", "request_timeout", "thread_not_found", "too_many_views", "user_not_in_channel"})

// metadataTooLarge is Slack's error about the metadata of a message.
const metadataTooLarge = "metadata_too_large"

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
		if slices.Contains(accessCodes, e.Err) {
			return denied, e.Err
		}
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
var webhook = &http.Client{Timeout: 30 * time.Second, Transport: toSlack{method: "response_url"}}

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
		// slack-go doesn't read this answer.
		if err := hookAnswer(res.Body); err != nil {
			end(err)
			return nil, err
		}
		end(nil)
	default:
		res.Body = &answerBody{ReadCloser: res.Body, end: end}
	}
	return res, err
}

// hookAnswer reads the answer of a response URL. Slack says a plain "ok", or answers as the Web API does.
func hookAnswer(body io.ReadCloser) error {
	var err error
	answer := &answerBody{ReadCloser: body, end: func(e error) { err = e }}
	text, _ := io.ReadAll(io.LimitReader(answer, maxRefusal))
	_ = answer.Close()
	if string(bytes.TrimSpace(text)) == "ok" {
		return nil
	}
	return err
}

// maxRefusal is how much of an answer answerBody looks through after each read. It looks through a
// longer one once, at its end.
const maxRefusal = 16 << 10

// answerBody finds out from what its reader reads whether Slack did what a call asked, and reads
// nothing itself. The call's span can end before the body closes, so it looks after each read.
type answerBody struct {
	io.ReadCloser
	// end gets the call's error once.
	end    func(error)
	answer []byte
	done   bool
}

func (b *answerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if !b.done {
		b.answer = append(b.answer, p[:n]...)
		if err != nil || len(b.answer) <= maxRefusal {
			b.look(err)
		}
	}
	return n, err
}

func (b *answerBody) look(err error) {
	var answer struct {
		OK    *bool
		Error string
	}
	text := bytes.TrimSpace(b.answer)
	switch whole := json.NewDecoder(bytes.NewReader(text)).Decode(&answer) == nil; {
	case whole && answer.OK != nil && *answer.OK:
		b.finish(nil)
	case whole && answer.OK != nil:
		b.finish(slack.SlackErrorResponse{Err: answer.Error})
	case whole, len(text) > 0 && text[0] != '{', errors.Is(err, io.EOF):
		b.finish(errBadAnswer)
	case err != nil:
		b.finish(err)
	}
}

func (b *answerBody) finish(err error) {
	b.done, b.answer = true, nil
	b.end(err)
}

func (b *answerBody) Close() error {
	if !b.done {
		b.look(io.EOF)
	}
	return b.ReadCloser.Close()
}
