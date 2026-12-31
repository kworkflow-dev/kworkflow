package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
)

// text is a string from the server that is safe to print: agents and issues write much of it, and an
// escape sequence in it could rewrite the screen or the clipboard (TestTextIsSafeToPrint).
type text string

func (t *text) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	*t = visible(s)
	return nil
}

// visible writes each character that a terminal acts on or hides as <U+XXXX>, as the inbox page does, so
// that nobody approves what they can't see.
func visible(s string) text {
	var out strings.Builder
	for _, r := range plain(s) {
		if unsafe(r) {
			fmt.Fprintf(&out, "<U+%04X>", r)
		} else {
			out.WriteRune(r)
		}
	}
	return text(out.String())
}

// clean drops those characters, for what a person types or pastes and for errors.
func clean(s string) text {
	return text(strings.Map(func(r rune) rune {
		if unsafe(r) {
			return -1
		}
		return r
	}, plain(s)))
}

var newlines = strings.NewReplacer("\r\n", "\n", "\u2028", "\n", "\u2029", "\n", "\t", "    ")

func plain(s string) string { return newlines.Replace(s) }

// unsafe is whether a terminal acts on r or shows nothing for it.
func unsafe(r rune) bool {
	switch r {
	case '\n', '\u200c', '\u200d', '\ufe0e', '\ufe0f': // Emoji and Persian need the last four.
		return false
	case '\u2800': // Braille without dots
		return true
	}
	return unicode.In(r, unicode.Cc, unicode.Cf, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}

// choice keeps the inbox's text too, because an answer must repeat it exactly.
type choice struct {
	raw   string
	shown text
}

func (c *choice) UnmarshalJSON(b []byte) error {
	err := json.Unmarshal(b, &c.raw)
	c.shown = visible(c.raw)
	return err
}

// These types have the fields of the inbox's answers that kw reads. TestTypesMatchTheInbox compares them
// with internal/inbox, which would bring the server's dependencies into this program.

type task struct {
	ID          text       `json:"id"`
	Kind        text       `json:"kind"`
	Title       text       `json:"title"`
	Body        text       `json:"body"`
	Namespace   text       `json:"namespace"`
	Workflow    text       `json:"workflow"`
	Step        text       `json:"step"`
	Item        *int       `json:"item"`
	Questions   []question `json:"questions"`
	Tools       []tool     `json:"tools"`
	CreatedAt   time.Time  `json:"createdAt"`
	DeadlineAt  *time.Time `json:"deadlineAt"`
	DiscussWith text       `json:"discussWith"`
}

type question struct {
	Question text     `json:"question"`
	Choices  []choice `json:"choices"`
	Multiple bool     `json:"multiple"`
}

type tool struct {
	Name text            `json:"name"`
	Args json.RawMessage `json:"args"`
}

type run struct {
	ID     text `json:"id"`
	Status text `json:"status"`
	Start  text `json:"start"`
}

type runDetail struct {
	ID          text       `json:"id"`
	Status      text       `json:"status"`
	Start       time.Time  `json:"start"`
	Close       *time.Time `json:"close"`
	Title       text       `json:"title"`
	About       text       `json:"about"`
	Steps       []step     `json:"steps"`
	Result      *result    `json:"result"`
	Messages    int        `json:"messages"`
	Waiting     []int      `json:"waiting"`
	FailedStep  text       `json:"failedStep"`
	FailureType text       `json:"failureType"`
	Stopping    bool       `json:"stopping"`
	Tasks       []task     `json:"tasks"`
	Truncated   bool       `json:"truncated"`
	Elsewhere   bool       `json:"elsewhere"`
}

type step struct {
	Name       text       `json:"name"`
	Kind       text       `json:"kind"`
	Status     text       `json:"status"`
	Since      *time.Time `json:"since"`
	Of         int        `json:"of"`
	Done       int        `json:"done"`
	Failed     int        `json:"failed"`
	MessagesTo text       `json:"messagesTo"`
	Report     text       `json:"report"`
	Asks       text       `json:"asks"`
	Now        text       `json:"now"`
}

type result struct {
	Text  text   `json:"text"`
	Links []link `json:"links"`
	Quote text   `json:"quote"`
}

type link struct {
	Text text `json:"text"`
	URL  text `json:"url"`
}

type sent struct {
	Number    int  `json:"number"`
	Discussed bool `json:"discussed"`
}

type taskList struct {
	User struct {
		User text `json:"user"`
	} `json:"user"`
	Tasks []task `json:"tasks"`
}

type runList struct {
	Runs      []run `json:"runs"`
	Truncated bool  `json:"truncated"`
}

const (
	// The inbox answers within 20 seconds, or says that it can't.
	requestTimeout = 25 * time.Second
	maxResponse    = 16 << 20
)

type inboxClient struct {
	server *url.URL
	token  string
	signIn *signIn // replaces token if set
	http   *http.Client
}

// refusal is an answer of the inbox that isn't a success.
type refusal struct {
	status int
	reason text
}

func (r refusal) Error() string { return fmt.Sprintf("the inbox answered %d: %s", r.status, r.reason) }

func newInboxClient(server, token string, allowHTTP bool) (*inboxClient, error) {
	u, err := url.Parse(server)
	if err != nil {
		return nil, fmt.Errorf("read the server's address: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
		return nil, fmt.Errorf("the server's address must be a URL such as https://inbox.example.com, not %q", server)
	}
	if !allowHTTP && !private(u) {
		return nil, fmt.Errorf("http would send your token to %s unencrypted. Use https, or -allow-http on a network that you trust", u.Hostname())
	}
	return &inboxClient{server: u, token: token, http: &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("the server sent a redirect, as a login proxy does. Use the address of the inbox itself")
		},
	}}, nil
}

// private is whether nobody on the network can read what goes to u.
func private(u *url.URL) bool {
	return u.Scheme == "https" || u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
}

func (c *inboxClient) tasks(ctx context.Context) (taskList, error) {
	var out taskList
	return out, c.do(ctx, http.MethodGet, "v1/tasks", nil, &out)
}

func (c *inboxClient) runs(ctx context.Context) (runList, error) {
	var out runList
	return out, c.do(ctx, http.MethodGet, "v1/runs", nil, &out)
}

// run reads the run id, such as run/team-a/release/abc.
func (c *inboxClient) run(ctx context.Context, id text) (runDetail, error) {
	var out runDetail
	return out, c.do(ctx, http.MethodGet, runPath(id), nil, &out)
}

// send sends a message to a run. The inbox delivers a retry with the same key once.
func (c *inboxClient) send(ctx context.Context, id text, key, message string) (sent, error) {
	var out sent
	return out, c.do(ctx, http.MethodPost, runPath(id)+"/messages", map[string]string{"id": key, "text": message}, &out)
}

// respond answers a task. A retry with the same body counts once.
func (c *inboxClient) respond(ctx context.Context, body response) (decision, error) {
	var out decision
	return out, c.do(ctx, http.MethodPost, "v1/tasks/respond", body, &out)
}

func runPath(id text) string {
	parts := strings.Split(strings.TrimPrefix(string(id), "run/"), "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return "v1/runs/" + strings.Join(parts, "/")
}

func (c *inboxClient) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(c.server.String(), "/")+"/"+path, body)
	if err != nil {
		return err
	}
	token := c.token
	if c.signIn != nil {
		if token, err = c.signIn.token(ctx); err != nil {
			return unsentError{err}
		}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		// A url.Error repeats the method and the whole URL.
		if u, ok := errors.AsType[*url.Error](err); ok {
			err = u.Err
		}
		return fmt.Errorf("reach the inbox: %w", err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil {
		return fmt.Errorf("read the inbox's answer: %w", err)
	}
	if len(b) > maxResponse {
		return errors.New("the inbox's answer is too long")
	}
	if res.StatusCode/100 != 2 {
		var refused struct {
			Error text `json:"error"`
		}
		if json.Unmarshal(b, &refused) != nil || refused.Error == "" {
			refused.Error = text(http.StatusText(res.StatusCode))
		}
		return refusal{status: res.StatusCode, reason: refused.Error}
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("the answer isn't the inbox's: %w", err)
	}
	return nil
}
