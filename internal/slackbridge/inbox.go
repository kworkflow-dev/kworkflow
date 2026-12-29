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

// statusOf is the status the inbox refused a call with, or 0 when err is no answer from it.
// namesDiffer says that the inbox refused a person whom slack.people names otherwise than their record does.
func namesDiffer(err error) bool {
	e, ok := errors.AsType[*inboxError](err)
	return ok && e.reason == inbox.NamesDiffer
}

func statusOf(err error) int {
	if ie, ok := errors.AsType[*inboxError](err); ok {
		return ie.status
	}
	return 0
}

// call sends body as JSON to path, acting for as, who did something in Slack, and decodes the answer
// into out.
func (c *Inbox) call(ctx context.Context, method, path string, as Person, body, out any) error {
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
// namespace that the person may not read.
func (c *Inbox) requests(ctx context.Context, namespace string, person Person) ([]inbox.RequestItem, error) {
	var out struct{ Requests []inbox.RequestItem }
	err := c.call(ctx, http.MethodGet, "/v1/requests/"+url.PathEscape(namespace), person, nil, &out)
	if status := statusOf(err); status == http.StatusForbidden || status == http.StatusNotFound {
		return nil, nil
	}
	return out.Requests, err
}

// errNotTheAnswer is a 2xx whose body isn't the JSON that the caller asked for.
var errNotTheAnswer = errors.New("the inbox's answer isn't what the route gives")

// refuses says that the inbox refuses person as a person. The error is any other answer but the route's 200. A
// 200 with another body, such as a proxy's login page, is one with that status (TestWhatTheInboxSaysOfAWriter).
func (c *Inbox) refuses(ctx context.Context, person Person) (bool, error) {
	err := c.call(ctx, http.MethodGet, "/v1/admitted", person, nil, &struct{}{})
	if e, ok := errors.AsType[*inboxError](err); ok && (e.reason == inbox.PersonRefused || e.reason == inbox.NamesDiffer) {
		return true, nil
	}
	if errors.Is(err, errNotTheAnswer) {
		return false, &inboxError{status: http.StatusOK, message: err.Error()}
	}
	return false, err
}

// start starts r as person, for the thread at. The same key gets the same run.
func (c *Inbox) start(ctx context.Context, r request, at place, person Person) (started inbox.Started, err error) {
	body := map[string]any{"input": r.Input, "id": r.Key, "version": r.Version, "thread": at.String()}
	err = c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(r.Namespace)+"/"+url.PathEscape(r.Workflow), person, body, &started)
	return started, err
}

func (c *Inbox) send(ctx context.Context, method, path string, as Person, body, out any) error {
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
	if as.account != "" {
		req.Header.Set(inbox.AccountHeader, service+":"+as.account)
	}
	req.Header.Set("Impersonate-User", as.User)
	for _, g := range as.Groups {
		req.Header.Add("Impersonate-Group", g)
	}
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
