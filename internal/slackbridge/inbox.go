package slackbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Inbox calls the inbox API as the bridge, acting for a person.
type Inbox struct {
	// URL is the inbox's base URL, such as http://kworkflow-server:8080.
	URL string
	// TokenFile holds the bridge's bearer token. It is read on every call, so a projected
	// ServiceAccount token the kubelet rotates takes effect at once.
	TokenFile string
	HTTP      *http.Client
}

// inboxError is a refusal from the inbox, with the message the inbox gave.
type inboxError struct {
	status  int
	message string
	// reason is what the inbox's httpx.ReasonHeader had.
	reason string
}

func (e *inboxError) Error() string { return fmt.Sprintf("inbox: %d %s", e.status, e.message) }

// reasonOf is the reason that the inbox gave for refusing a call, if it gave one.
func reasonOf(err error) string {
	e, _ := errors.AsType[*inboxError](err)
	if e == nil {
		return ""
	}
	return e.reason
}

// accountNote is what a person hears whose account the inbox refuses, whatever they tried. It is empty for any
// other refusal.
func accountNote(err error) string {
	return map[string]string{inbox.NoRecord: runUnmapped, inbox.PersonRefused: personRefusedNote}[reasonOf(err)]
}

// noAnswer says that err tells nothing of the person: the inbox didn't answer, or it refused the bridge.
func noAnswer(err error) bool {
	status := statusOf(err)
	return err != nil && (status == 0 || status == http.StatusUnauthorized || status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError)
}

// statusOf is the status the inbox refused a call with, or 0 when err is no answer from it.
func statusOf(err error) int {
	if ie, ok := errors.AsType[*inboxError](err); ok {
		return ie.status
	}
	return 0
}

// actor is whom a call acts for: an account, or a channel's Reader.
type actor interface{ headers(http.Header) }

// account is a Slack account as <team>/<user>, which the inbox looks for in the Person records. The empty account
// is the bridge itself.
type account string

func (a account) headers(h http.Header) {
	if a != "" {
		h.Set(inbox.AccountHeader, service+":"+string(a))
	}
	// An empty name keeps a server that doesn't know the account header from taking the bridge's own token for
	// the person (TestNoAnswerIsNotUnmapped).
	h.Set("Impersonate-User", "")
}

func (r Reader) headers(h http.Header) {
	h.Set("Impersonate-User", r.User)
	for _, g := range r.Groups {
		h.Add("Impersonate-Group", g)
	}
}

// call sends body as JSON to path, acting for as, who did something in Slack, and decodes the answer
// into out.
func (c *Inbox) call(ctx context.Context, method, path string, as account, body, out any) error {
	err := c.send(ctx, method, path, as, body, out)
	countCall(ctx, inboxCalls, err, attribute.String("acting_for", "person"))
	return err
}

// read decodes what ch's reader sees at path into out.
func (c *Inbox) read(ctx context.Context, path string, ch Channel, out any) error {
	err := c.send(ctx, http.MethodGet, path, ch.Reader, nil, out)
	countCall(ctx, inboxCalls, err, attribute.String("acting_for", "reader"))
	return err
}

// requests are the phrases of the Workflows in namespace that person may start. There are none in a
// namespace that the person may not read. A 403 with a reason is an
// error, because it is about the person (TestWhyAPersonCanStartNothing).
func (c *Inbox) requests(ctx context.Context, namespace string, person account) ([]inbox.RequestItem, error) {
	var out struct{ Requests []inbox.RequestItem }
	err := c.call(ctx, http.MethodGet, "/v1/requests/"+url.PathEscape(namespace), person, nil, &out)
	if status := statusOf(err); status == http.StatusForbidden && reasonOf(err) == "" || status == http.StatusNotFound {
		return nil, nil
	}
	return out.Requests, err
}

// errNotTheAnswer is a 2xx whose body isn't the JSON that the caller asked for.
var errNotTheAnswer = errors.New("the inbox's answer isn't what the route gives")

// lookup is what the inbox last said of an account.
type lookup struct {
	known bool
	at    time.Time
}

const (
	// whoFor is how long a process keeps the inbox's answer about an account. The answer decides only what
	// the bridge tries, and the inbox decides again on each call (TestAStaleAnswerLetsNobodyAct).
	whoFor = 5 * time.Second
	// whoWait is how long the bridge waits for that answer, out of the 3 seconds that Slack gives it.
	whoWait = time.Second
	// writersWait is how long all questions about the writers of what a call reads may take together, out of the
	// 45 seconds that a thread's workflow waits for the call.
	writersWait = 10 * time.Second
)

// who is whom the bridge acts for when the Slack user of team does something, and whether it tries at all.
// It asks the inbox whether a record lists the account. Without an
// answer the person passes, and the inbox decides on the call (TestNoAnswerIsNotUnmapped).
func (b *apis) who(ctx context.Context, team, user string) (account, bool) {
	p := account(team + "/" + user)
	if k, hit := b.known.Load(p); hit && time.Since(k.(lookup).at) < whoFor {
		return p, k.(lookup).known
	}
	ctx, cancel := context.WithTimeout(ctx, whoWait)
	defer cancel()
	who, err := b.inbox.ask(ctx, p)
	if noAnswer(err) {
		return p, true
	}
	b.unasked(ctx, err)
	ok := err != nil && reasonOf(err) != inbox.NoRecord || who.Source == inbox.SourceRecord
	b.known.Store(p, lookup{known: ok, at: time.Now()})
	return p, ok
}

// unasked logs, once in a process, that the inbox refused to say who an account is.
func (b *apis) unasked(ctx context.Context, err error) {
	if err != nil && reasonOf(err) == "" {
		b.noGrant.Do(func() {
			b.logger.ErrorContext(ctx, "the inbox doesn't say who a Slack account is, so nobody acts with a Person record alone. Check the bridge's grant on chataccounts and that the server is as new as the bridge", "error", causeOf(err))
		})
	}
}

// ask is whom the inbox takes person for. A 200 with another body, such as a proxy's login page, is an error
// with that status (TestWhatTheInboxSaysOfAWriter).
func (c *Inbox) ask(ctx context.Context, person account) (who inbox.Admitted, err error) {
	err = c.call(ctx, http.MethodGet, "/v1/admitted", person, nil, &who)
	if errors.Is(err, errNotTheAnswer) {
		err = &inboxError{status: http.StatusOK, message: err.Error()}
	}
	return who, err
}

// start starts r as person, for the thread at. The same key gets the same run.
func (c *Inbox) start(ctx context.Context, r request, at place, person account) (started inbox.Started, err error) {
	body := map[string]any{"input": r.Input, "id": r.Key, "version": r.Version, "thread": at.String()}
	err = c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(r.Namespace)+"/"+url.PathEscape(r.Workflow), person, body, &started)
	return started, err
}

// find is the run that r's key names, or false when there is none. It starts nothing.
func (c *Inbox) find(ctx context.Context, r request, person account) (started inbox.Started, found bool, err error) {
	body := map[string]any{"input": map[string]any{}, "id": r.Key, "find": true}
	err = c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(r.Namespace)+"/"+url.PathEscape(r.Workflow), person, body, &started)
	if statusOf(err) == http.StatusNotFound && reasonOf(err) == inbox.NoRun {
		return started, false, nil
	}
	return started, err == nil, err
}

func (c *Inbox) send(ctx context.Context, method, path string, as actor, body, out any) error {
	token, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return err
	}
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(c.URL, "/")+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Content-Type", "application/json")
	as.headers(req.Header)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		var refusal struct{ Error string }
		_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&refusal)
		return &inboxError{status: resp.StatusCode, message: refusal.Error, reason: resp.Header.Get(httpx.ReasonHeader)}
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("%w: %w", errNotTheAnswer, err)
	}
	return nil
}
