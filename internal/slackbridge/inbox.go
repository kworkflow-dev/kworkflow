package slackbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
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
}

func (e *inboxError) Error() string { return fmt.Sprintf("inbox: %d %s", e.status, e.message) }

// statusOf is the status the inbox refused a call with, or 0 when err is no answer from it.
func statusOf(err error) int {
	if ie, ok := errors.AsType[*inboxError](err); ok {
		return ie.status
	}
	return 0
}

// call sends body as JSON to path, acting for as, and decodes the answer into out.
func (c *Inbox) call(ctx context.Context, method, path string, as Person, body, out any) (err error) {
	defer func() { countCall(ctx, inboxCalls, err) }()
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
		return &inboxError{status: resp.StatusCode, message: refusal.Error}
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
