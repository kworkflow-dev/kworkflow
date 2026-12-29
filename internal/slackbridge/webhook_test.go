package slackbridge

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// signed is a request with body that Slack signed with secret at the time at.
func signed(secret string, at time.Time, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, RequestsPath, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	fakeslack.Sign(r.Header, secret, at, []byte(body))
	return r
}

func stubWithSecret(t *testing.T) (*Bridge, string) {
	_, b, _, logs := newStub(t)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	return b, filepath.Join(t.TempDir(), "secret")
}

const challenge = `{"type":"url_verification","challenge":"c0ffee","token":"old"}`

// TestARequestThatSlackDidNotSign gets no answer that tells it anything, reaches no code behind the check, and
// leaves neither its body nor the secret in the log.
func TestARequestThatSlackDidNotSign(t *testing.T) {
	_, b, _, logs := newStub(t)
	secretFile := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret), 0o600))
	h := b.Requests(secretFile)
	now := time.Now()
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	const limit = 1 << 20
	changed := httptest.NewRequest(http.MethodPost, RequestsPath, strings.NewReader(strings.Replace(challenge, "c0ffee", "decaf0", 1)))
	changed.Header = signed(webhookSecret, now, challenge).Header
	unsigned := httptest.NewRequest(http.MethodPost, RequestsPath, strings.NewReader(challenge))
	garbled := signed(webhookSecret, now, challenge)
	garbled.Header.Set("X-Slack-Signature", "v0=zz")
	get := signed(webhookSecret, now, challenge)
	get.Method = http.MethodGet
	for name, c := range map[string]struct {
		r      *http.Request
		status int
		reason string
		// spans is how many spans the request makes. One that nobody signed makes none.
		spans int
	}{
		"another secret":   {signed("another", now, challenge), http.StatusUnauthorized, "bad_signature", 0},
		"a changed body":   {changed, http.StatusUnauthorized, "bad_signature", 0},
		"no signature":     {unsigned, http.StatusUnauthorized, "no_signature", 0},
		"no hex":           {garbled, http.StatusUnauthorized, "no_signature", 0},
		"six minutes old":  {signed(webhookSecret, now.Add(-6*time.Minute), challenge), http.StatusUnauthorized, "stale", 0},
		"six minutes soon": {signed(webhookSecret, now.Add(6*time.Minute), challenge), http.StatusUnauthorized, "stale", 0},
		"too large":        {signed(webhookSecret, now, strings.Repeat("x", limit+1)), http.StatusRequestEntityTooLarge, "too_large", 0},
		"a GET":            {get, http.StatusMethodNotAllowed, "method", 0},
		"at the limit":     {signed(webhookSecret, now, strings.Repeat("x", limit)), http.StatusBadRequest, "malformed", 1},
		"no JSON":          {signed(webhookSecret, now, "{"), http.StatusBadRequest, "malformed", 1},
		"no type":          {signed(webhookSecret, now, "{}"), http.StatusBadRequest, "malformed", 1},
		"null":             {signed(webhookSecret, now, "null"), http.StatusBadRequest, "malformed", 1},
		"another type":     {signed(webhookSecret, now, `{"type":"app_rate_limited"}`), http.StatusBadRequest, "malformed", 1},
	} {
		t.Run(name, func(t *testing.T) {
			// What anyone can cause has an outcome of its own, which no critical alert counts.
			outcome := "unsigned"
			if c.spans == 1 {
				outcome = refused
			}
			before, spans := series(t, "kw_slack_requests_total", "outcome", outcome, "reason", c.reason), len(rec.Ended())
			w := httptest.NewRecorder()
			h.ServeHTTP(w, c.r)
			require.Equal(t, c.status, w.Code)
			require.Len(t, rec.Ended(), spans+c.spans)
			require.Equal(t, c.reason == "malformed", w.Header().Get("X-Slack-No-Retry") == "1")
			require.Empty(t, w.Body.String())
			require.InDelta(t, before+1, series(t, "kw_slack_requests_total", "outcome", outcome, "reason", c.reason), 0)
		})
	}
	require.NotContains(t, logs.String(), webhookSecret)
	require.NotContains(t, logs.String(), "c0ffee")
	require.Contains(t, logs.String(), "reason=bad_signature")
}

// TestSlackChecksTheURL with a challenge, which the bridge answers once the signature is right.
func TestSlackChecksTheURL(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret+"\n"), 0o600))
	w := httptest.NewRecorder()
	b.Requests(secretFile).ServeHTTP(w, signed(webhookSecret, time.Now(), challenge))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "c0ffee", w.Body.String())

	// Slack checks the certificate of a command's URL in this way.
	check := signed(webhookSecret, time.Now(), "ssl_check=1&token=old")
	check.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w = httptest.NewRecorder()
	b.Requests(secretFile).ServeHTTP(w, check)
	require.Equal(t, http.StatusOK, w.Code)
	require.Empty(t, w.Body.String())
}

// TestASigningSecretThatChanges on disk works for the next request. A file that is empty or gone takes nobody's
// signature, not even one made with an empty secret.
func TestASigningSecretThatChanges(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	h := b.Requests(secretFile)
	status := func(secret string) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, signed(secret, time.Now(), challenge))
		return w.Code
	}
	require.Equal(t, http.StatusServiceUnavailable, status(""), "no file")
	require.NoError(t, os.WriteFile(secretFile, []byte(" \n"), 0o600))
	require.Equal(t, http.StatusServiceUnavailable, status(""), "an empty file")
	require.NoError(t, os.WriteFile(secretFile, []byte("first"), 0o600))
	require.Equal(t, http.StatusOK, status("first"))
	require.NoError(t, os.WriteFile(secretFile, []byte("second"), 0o600))
	require.Equal(t, http.StatusOK, status("second"))
	require.Equal(t, http.StatusUnauthorized, status("first"))
}

// TestARequestWhileNoBridgeRuns gets a 503 inside Slack's three seconds, so Slack sends the event again.
func TestARequestWhileNoBridgeRuns(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret), 0o600))
	event := map[string]any{"type": "event_callback", "team_id": "T1",
		"event": map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": "hello", "ts": "1700000000.000001"}}
	r, err := fakeslack.Request(t.Context(), RequestsPath, webhookSecret, "events_api", event, 0)
	require.NoError(t, err)
	count := func(reason string) float64 {
		return series(t, "kw_slack_requests_total", "kind", eventKind, "outcome", failed, "reason", reason)
	}
	before := count("not_running")
	began := time.Now()
	w := httptest.NewRecorder()
	b.Requests(secretFile).ServeHTTP(w, r)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Less(t, time.Since(began), answerWithin+testutil.Scale(time.Second))
	require.InDelta(t, before+1, count("not_running"), 0)

	// A bridge that takes the event and doesn't answer in time.
	go func() { <-b.incoming }()
	before = count("timeout")
	w = httptest.NewRecorder()
	r, err = fakeslack.Request(t.Context(), RequestsPath, webhookSecret, "events_api", event, 0)
	require.NoError(t, err)
	b.Requests(secretFile).ServeHTTP(w, r)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.InDelta(t, before+1, count("timeout"), 0)
}

// TestSlowBodiesDontKeepSlackOut holds 100 connections open whose bodies stall, small and large. Slack's requests
// still get their answer, also when a body comes 100 ms after its headers, and a stalled body loses its place after
// three seconds.
func TestSlowBodiesDontKeepSlackOut(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret), 0o600))
	srv := httptest.NewServer(b.Requests(secretFile))
	defer srv.Close()
	send := func(headers http.Header, length int, body string) net.Conn {
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: slack\r\nContent-Type: application/json\r\nContent-Length: %d\r\nX-Slack-Request-Timestamp: %s\r\nX-Slack-Signature: %s\r\n\r\n%s",
			RequestsPath, length, headers.Get("X-Slack-Request-Timestamp"), headers.Get("X-Slack-Signature"), body)
		require.NoError(t, err)
		return conn
	}
	cut := func() float64 { return series(t, "kw_slack_requests_total", "outcome", "unsigned", "reason", "body") }
	before, began := cut(), time.Now()
	forged := signed("another", time.Now(), "").Header
	for i := range 100 {
		if i%5 == 0 {
			send(forged, maxRequest, strings.Repeat("x", smallBody+1))
		} else {
			send(forged, 100, strings.Repeat("x", 99))
		}
	}
	for range 20 {
		conn := send(signed(webhookSecret, time.Now(), challenge).Header, len(challenge), "")
		time.Sleep(100 * time.Millisecond)
		_, err := io.WriteString(conn, challenge)
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(testutil.Scale(5*time.Second))))
		status, err := bufio.NewReader(conn).ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, status, "200 OK")
	}
	require.Eventually(t, func() bool { return cut() >= before+80 }, readWithin+testutil.Scale(10*time.Second), 20*time.Millisecond, "the stalled bodies are cut off")
	require.GreaterOrEqual(t, time.Since(began), readWithin, "a small body that stalls keeps its place for three seconds")
}

// TestTheSameRequestAtTwoBridges has one effect, whether Slack sends it twice or someone replays it inside the five
// minutes: one run for a mention, one answer for a click and one run for a command.
func TestTheSameRequestAtTwoBridges(t *testing.T) {
	p := newWebhookPath(t)
	defer p.serve()()
	bridge, stopFirst := p.connect()
	defer stopFirst()
	first := p.reach()
	_, stopSecond := p.connect()
	defer stopSecond()
	second := p.reach()
	require.NotEqual(t, first, second)
	defer p.work(bridge)()
	// toBoth sends one signed request, byte for byte, to each bridge.
	toBoth := func(kind string, payload any) {
		t.Helper()
		r, err := fakeslack.Request(t.Context(), first.url, webhookSecret, kind, payload, 0)
		require.NoError(t, err)
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		for _, to := range []reach{first, second} {
			again, err := http.NewRequestWithContext(t.Context(), http.MethodPost, to.url, bytes.NewReader(raw))
			require.NoError(t, err)
			again.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(again)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, http.StatusOK, resp.StatusCode, "%s at %s", kind, to.url)
		}
	}
	p.issue++
	ts := p.fs.Add(fakeslack.Post{Channel: "CREVIEW", User: "UALICE", Text: fmt.Sprintf("<@%s> ship %d", fakeslack.BotUser, p.issue), Bot: fakeslack.Human})
	msg := fakeslack.Message(p.fs.Sent(func(q fakeslack.Post) bool { return q.TS == ts })[0], false)
	msg["channel"] = "CREVIEW"
	toBoth("events_api", map[string]any{"type": "event_callback", "team_id": "T1", "event": msg})
	m := humanSaid{ts: ts}
	card := p.shown(m)
	p.handled(m, 2, "the message from both bridges")

	toBoth("interactive", pressed(t, card, "UALICE", "Approve"))
	p.eventually("the end of the run", func() bool { return len(p.in(ts, "I'm done.")) > 0 })
	require.Len(t, p.in(ts, "I'm done."), 1)

	toBoth("slash_commands", map[string]any{"command": "/kw", "text": `start team-a/` + p.workflow + ` {"issue": 7}`, "team_id": "T1",
		"user_id": "UALICE", "trigger_id": "one-trigger", "response_url": p.fs.URL + "/response"})
	p.eventually("two answers to the command", func() bool { return len(p.fs.CommandReplies()) == 2 })
	replies := p.fs.CommandReplies()
	require.Contains(t, replies[0], "Started run `")
	require.Equal(t, replies[0], replies[1], "both name the same run")
}

// TestARetryStartsALook for missed messages, because Slack sends again what it failed to deliver. A second retry
// within a minute starts none.
func TestARetryStartsALook(t *testing.T) {
	p := newWebhookPath(t)
	defer p.serve()()
	_, stop := p.connect()
	defer stop()
	p.eventually("the look at the start", func() bool { return p.looks() == 1 })
	var first int64
	for _, id := range []string{"a-retry", "another"} {
		m := p.ask()
		p.untilAcked(m)
		p.again(m, id, 1)
		p.eventually("an answer to "+id, func() bool { return p.fs.Acked(id) })
		if first == 0 {
			first = p.bridge.retryLook.Load()
			require.NotZero(t, first)
		}
	}
	require.Equal(t, first, p.bridge.retryLook.Load(), "the second retry starts no look")
	p.eventually("the look after the retry", func() bool { return p.looks() == 2 })
}

// TestAQuietBridgeLooksForMissedMessages after Slack reached no bridge with a reply and gave up, while no other
// request comes. The bridge runs all the while, and the thread still gets the reply.
func TestAQuietBridgeLooksForMissedMessages(t *testing.T) {
	p := newWebhookPath(t)
	p.lookEvery = 500 * time.Millisecond
	defer p.serve()()
	bridge, stop := p.connect()
	defer stop()
	defer p.work(bridge)()
	opens := len(p.agent.Opens())
	p.ready.Store(true)
	m := p.sayIn("CTALK", "", "UALICE", "<@"+fakeslack.BotUser+"> why is it red?")
	p.untilAcked(m)
	p.soon("the answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
	p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: m.ts, User: "UALICE", Text: "And now?", Bot: fakeslack.Human})
	p.soon("the agent's next turn", func() bool { return len(p.agent.Opens()) == opens+2 })
	require.Contains(t, fmt.Sprint(p.agent.Opens()[opens+1]), "And now?")
}

// TestABridgeInWebhookModeCountsFromItsStart has kw_slack_requests_total before Slack sends anything, which is how
// KworkflowSlackDisconnected tells such a bridge. A process of its own shows it, because other tests count too.
func TestABridgeInWebhookModeCountsFromItsStart(t *testing.T) {
	counts := func() bool {
		families, err := metrics.Registry.Gather()
		require.NoError(t, err)
		return slices.ContainsFunc(families, func(f *dto.MetricFamily) bool { return f.GetName() == "kw_slack_requests_total" })
	}
	if os.Getenv("KW_TEST_COUNTS_FROM_START") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestABridgeInWebhookModeCountsFromItsStart$")
		cmd.Env = append(os.Environ(), "KW_TEST_COUNTS_FROM_START=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return
	}
	require.False(t, counts())
	b, _ := stubWithSecret(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = b.takeRequests(ctx) }()
	require.Eventually(t, counts, testutil.Scale(10*time.Second), 10*time.Millisecond)
}

// TestBothManifestsAskForTheSame scopes, events and command, so an app works the same in either mode.
func TestBothManifestsAskForTheSame(t *testing.T) {
	read := func(name string) (m map[string]any) {
		data, err := os.ReadFile("../../docs/" + name)
		require.NoError(t, err)
		require.NoError(t, yaml.Unmarshal(data, &m))
		return m
	}
	socket, webhook := read("slack-app-manifest.yaml"), read("slack-app-manifest-webhook.yaml")
	require.Equal(t, true, socket["settings"].(map[string]any)["socket_mode_enabled"])
	settings := webhook["settings"].(map[string]any)
	require.Equal(t, false, settings["socket_mode_enabled"])
	const url = "https://slack.example.com" + RequestsPath
	require.Equal(t, url, settings["event_subscriptions"].(map[string]any)["request_url"])
	require.Equal(t, url, settings["interactivity"].(map[string]any)["request_url"])
	command := webhook["features"].(map[string]any)["slash_commands"].([]any)[0].(map[string]any)
	require.Equal(t, url, command["url"])
	// Without what only one mode has, the two are the same.
	delete(settings["event_subscriptions"].(map[string]any), "request_url")
	delete(settings["interactivity"].(map[string]any), "request_url")
	delete(command, "url")
	settings["socket_mode_enabled"] = true
	require.Equal(t, socket, webhook)
}
