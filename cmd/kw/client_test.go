package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

func decode[T any](t *testing.T, v any) T {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	var out T
	require.NoError(t, json.Unmarshal(b, &out))
	return out
}

func TestTypesMatchTheInbox(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	item := 2
	theirs := inbox.TaskItem{ID: "run/team-a/ship/1/approve",
		Kind: engine.KindApproval, Title: "Ship it?", Body: "The plan", Namespace: "team-a", Workflow: "ship", Step: "approve", Item: &item,
		Questions: []kagent.Question{{Question: "Which?", Choices: []string{"a", "b\u202e"}, Multiple: true}},
		Tools:     []kagent.Tool{{Name: "delete", Args: kagent.Object{"n": json.Number("12345678901234567890")}}},
		CreatedAt: at, DeadlineAt: &at, DiscussWith: "planner"}
	mine := task{
		ID: "run/team-a/ship/1/approve", Kind: "approval", Title: "Ship it?", Body: "The plan", Namespace: "team-a", Workflow: "ship", Step: "approve", Item: &item,
		Questions: []question{{Question: "Which?", Choices: []choice{{"a", "a"}, {"b\u202e", "b<U+202E>"}}, Multiple: true}},
		Tools:     []tool{{Name: "delete", Args: json.RawMessage(`{"n":12345678901234567890}`)}},
		CreatedAt: at, DeadlineAt: &at, DiscussWith: "planner",
	}
	require.Equal(t, mine, decode[task](t, theirs))

	require.Equal(t, run{ID: "run/team-a/ship/1", Status: "Running", Start: "2026-01-02 03:04:05Z"},
		decode[run](t, inbox.RunItem{ID: "run/team-a/ship/1", Status: engine.ExecutionRunning, Start: "2026-01-02 03:04:05Z", Close: "2026-01-02 03:05:05Z"}))

	require.Equal(t, runDetail{
		ID: "run/team-a/ship/1", Status: "Failed", Start: at, Close: &at, Title: "Ship 7", About: "Why",
		Steps:  []step{{Name: "plan", Kind: "approval", Status: "running", Since: &at, Of: 3, Done: 1, Failed: 1, MessagesTo: "planner", Report: "r", Asks: "a", Now: "n"}},
		Result: &result{Text: "Merged", Links: []link{{Text: "PR", URL: "https://example.com"}}, Quote: "q"}, Messages: 2, Waiting: []int{2},
		FailedStep: "plan", FailureType: "Boom", Stopping: true, Tasks: []task{mine}, Truncated: true, Elsewhere: true,
	}, decode[runDetail](t, inbox.RunDetail{
		ID: "run/team-a/ship/1", Status: "Failed", Start: at, Close: &at, FailedStep: "plan", FailureType: "Boom",
		Workflow: "ship", Title: "Ship 7", About: "Why", Messages: 2, Waiting: []int{2}, Stopping: true,
		Steps:  []engine.StepState{{Name: "plan", Kind: ir.KindApproval, Status: engine.StatusRunning, Since: &at, Of: 3, Done: 1, Failed: 1, MessagesTo: "planner", Report: "r", Asks: "a", Now: "n"}},
		Result: &ir.Result{Text: "Merged", Links: []ir.Link{{Text: "PR", URL: "https://example.com"}}, Quote: "q"},
		Tasks:  []inbox.TaskItem{theirs}, Truncated: true, Elsewhere: true,
	}))

	require.Equal(t, sent{Number: 3, Discussed: true}, decode[sent](t, inbox.AskedMessage{ID: "x", Number: 3, Discussed: true}))

	require.Equal(t, decision{Approved: true}, decode[decision](t, engine.Decision{Approved: true}))

	who := decode[taskList](t, map[string]any{"user": inbox.Admitted{Identity: inbox.Identity{User: "alice"}}})
	require.Equal(t, text("alice"), who.User.User)
}

func TestTextIsSafeToPrint(t *testing.T) {
	for in, want := range map[string][2]text{ // what the server says, and what a person types
		"plain\r\nlines\tand tabs": {"plain\nlines    and tabs", "plain\nlines    and tabs"},
		"\x1b[2Jcleared":           {"<U+001B>[2Jcleared", "[2Jcleared"},
		"\u009b31mred":             {"<U+009B>31mred", "31mred"},
		"over\rwritten\b\x00\x7f":  {"over<U+000D>written<U+0008><U+0000><U+007F>", "overwritten"},
		"\u202egnp.exe\u2066":      {"<U+202E>gnp.exe<U+2066>", "gnp.exe"},
		"a\u3164b\u115f\u1160\uffa0\u2800\u034f\u2065\U000e0100c": {"a<U+3164>b<U+115F><U+1160><U+FFA0><U+2800><U+034F><U+2065><U+E0100>c", "abc"},
		"\u2764\ufe0f":             {"\u2764\ufe0f", "\u2764\ufe0f"},
		"two\u2028lines\u2029more": {"two\nlines\nmore", "two\nlines\nmore"},
		"\U0001f469\u200d\U0001f4bb \u0645\u06cc\u200c\u062e": {"\U0001f469\u200d\U0001f4bb \u0645\u06cc\u200c\u062e", "\U0001f469\u200d\U0001f4bb \u0645\u06cc\u200c\u062e"},
	} {
		b, err := json.Marshal(in)
		require.NoError(t, err)
		var got text
		require.NoError(t, json.Unmarshal(b, &got))
		require.Equal(t, want[0], got, "%q", in)
		require.Equal(t, want[1], clean(in), "%q", in)
	}
}

func FuzzClean(f *testing.F) {
	f.Add("\x1b\x1b]\x1b[31m\u009b")
	f.Fuzz(func(t *testing.T, s string) {
		for _, r := range string(clean(s) + visible(s)) {
			require.False(t, r < ' ' && r != '\n' || r >= 0x7f && r < 0xa0, "%q leaves %q", s, r)
		}
	})
}

func testClient(t *testing.T, h http.HandlerFunc) *inboxClient {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := newInboxClient(srv.URL+"/", "secret", false)
	require.NoError(t, err)
	return c
}

func TestSendAsksForTheRun(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/runs/team-a/ship/1/messages" || r.Header.Get("Authorization") != "Bearer secret" || string(b) != `{"id":"key","text":"go on"}` {
			t.Errorf("%s %s %s", r.Method, r.URL.Path, b)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"x","number":4}`)
	})
	got, err := c.send(t.Context(), "run/team-a/ship/1", "key", "go on")
	require.NoError(t, err)
	require.Equal(t, sent{Number: 4}, got)
}

func TestARunsIDCantLeaveItsPath(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"title":"`+r.URL.EscapedPath()+"?"+r.URL.RawQuery+`"}`)
	})
	got, err := c.run(t.Context(), "run/team-a/a?b=c#d/%2e")
	require.NoError(t, err)
	require.Equal(t, text("/v1/runs/team-a/a%3Fb=c%23d/%252e?"), got.Title)
}

func TestARefusalSaysWhy(t *testing.T) {
	for name, c := range map[string]struct {
		answer http.HandlerFunc
		want   string
	}{
		"refused": {func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":"you may \u001b[2Jnot"}`)
		}, "the inbox answered 403: you may <U+001B>[2Jnot"},
		"no body": {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }, "the inbox answered 502: Bad Gateway"},
		"a login proxy": {func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/login", http.StatusFound) },
			"reach the inbox: the server sent a redirect, as a login proxy does. Use the address of the inbox itself"},
		"a web page": {func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "<html>") }, "the answer isn't the inbox's: invalid character '<' looking for beginning of value"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := testClient(t, c.answer).tasks(t.Context())
			require.EqualError(t, err, c.want)
		})
	}
}

func TestATooLongAnswerIsRefused(t *testing.T) {
	_, err := testClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(append([]byte(`{}`), bytes.Repeat([]byte(" "), maxResponse)...))
	}).tasks(t.Context())
	require.EqualError(t, err, "the inbox's answer is too long")
}

func TestAnInboxThatNeverAnswers(t *testing.T) {
	c := testClient(t, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	require.Equal(t, requestTimeout, c.http.Timeout)
	c.http.Timeout = 10 * time.Millisecond
	_, err := c.tasks(t.Context())
	require.ErrorContains(t, err, "reach the inbox: ")
}

func TestHTTPNeedsAFlagOffThisMachine(t *testing.T) {
	for server, ok := range map[string]bool{
		"https://inbox.example.com": true, "http://localhost:8080": true, "http://127.0.0.1:8080": true, "http://[::1]:8080": true,
		"http://inbox.example.com": false, "http://localhost.example.com": false, "http://10.0.0.1": false,
	} {
		_, err := newInboxClient(server, "secret", false)
		require.Equal(t, ok, err == nil, server)
		_, err = newInboxClient(server, "secret", true)
		require.NoError(t, err)
	}
}

func TestConfigure(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".config", "kworkflow")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	saved, open, empty := filepath.Join(dir, "token"), filepath.Join(home, "open"), filepath.Join(home, "empty")
	require.NoError(t, os.WriteFile(saved, []byte("saved\n"), 0o600))
	require.NoError(t, os.WriteFile(open, []byte("open"), 0o600))
	require.NoError(t, os.Chmod(open, 0o640))
	require.NoError(t, os.WriteFile(empty, nil, 0o600))
	for name, c := range map[string]struct {
		args    []string
		env     map[string]string
		token   string
		signsIn bool
		err     string
	}{
		"the saved token":            {args: []string{"-server", "https://inbox"}, token: "saved"},
		"the server from the env":    {env: map[string]string{"KWORKFLOW_SERVER": "https://inbox"}, token: "saved"},
		"the token from the env":     {args: []string{"-server", "https://inbox"}, env: map[string]string{"KWORKFLOW_TOKEN": "env"}, token: "env"},
		"a file beats the env":       {args: []string{"-server", "https://inbox", "-token-file", saved}, env: map[string]string{"KWORKFLOW_TOKEN": "env"}, token: "saved"},
		"a sign-in":                  {args: []string{"-server", "https://inbox"}, env: map[string]string{"KWORKFLOW_OIDC_ISSUER": "https://idp", "KWORKFLOW_OIDC_CLIENT_ID": "kw"}, signsIn: true},
		"a token beats the sign-in":  {args: []string{"-server", "https://inbox", "-oidc-issuer", "https://idp"}, env: map[string]string{"KWORKFLOW_TOKEN": "env"}, token: "env"},
		"a file beats the sign-in":   {args: []string{"-server", "https://inbox", "-oidc-issuer", "https://idp", "-token-file", saved}, token: "saved"},
		"a sign-in without a client": {args: []string{"-server", "https://inbox", "-oidc-issuer", "https://idp"}, err: "-oidc-client-id"},
		"a sign-in over http":        {args: []string{"-server", "https://inbox", "-oidc-issuer", "http://idp", "-oidc-client-id", "kw"}, err: "must be an https URL"},
		"no HOME":                    {args: []string{"-server", "https://inbox", "-oidc-issuer", "https://idp", "-oidc-client-id", "kw"}, env: map[string]string{"HOME": "-"}, err: "set HOME"},
		"a client without a sign-in": {args: []string{"-server", "https://inbox", "-oidc-client-id", "kw"}, err: "-oidc-issuer"},
		"no server":                  {err: "say where the inbox is"},
		"http":                       {args: []string{"-server", "http://inbox"}, err: "-allow-http"},
		"http that is allowed":       {args: []string{"-server", "http://inbox", "-allow-http"}, token: "saved"},
		"not a URL":                  {args: []string{"-server", "inbox:8080"}, err: "must be a URL"},
		"a file that others read":    {args: []string{"-server", "https://inbox", "-token-file", open}, err: "other users can read"},
		"an empty file":              {args: []string{"-server", "https://inbox", "-token-file", empty}, err: "is empty"},
		"no file":                    {args: []string{"-server", "https://inbox", "-token-file", home + "/none"}, err: "read your token"},
		"too often":                  {args: []string{"-server", "https://inbox", "-refresh", "1s"}, err: "at least 5s"},
		"something else on the line": {args: []string{"-server", "https://inbox", "tasks"}, err: `unknown argument "tasks"`},
	} {
		t.Run(name, func(t *testing.T) {
			client, _, err := configure(c.args, func(k string) string {
				if k == "HOME" {
					if c.env[k] == "-" {
						return ""
					}
					return home
				}
				return c.env[k]
			}, io.Discard)
			if c.err != "" {
				require.ErrorContains(t, err, c.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.token, client.token)
			require.Equal(t, c.signsIn, client.signIn != nil)
		})
	}
}
