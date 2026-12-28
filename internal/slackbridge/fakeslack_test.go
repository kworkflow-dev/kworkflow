package slackbridge

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

// fakeSlack serves the Web API methods the bridge calls and a Socket Mode connection the
// test sends events on.
type fakeSlack struct {
	t      *testing.T
	server *httptest.Server

	mu      sync.Mutex
	conn    *websocket.Conn
	posts   []post
	replies []string
	acks    map[string]bool
	next    int
	// fail, when set, makes each Web API call it returns true for answer ok:false.
	fail func(post) bool
	// refusal, when set, is the error each Web API call gets, or "" to take it.
	refusal func(post) string
	// shows, when set, changes the bridge's own messages as the thread's read returns them.
	shows func(map[string]any)
	// limited, when set, makes each Web API call it returns true for answer 429 with a
	// Retry-After of one second.
	limited func(post) bool
	// stuck, when set, runs before the answer to each read of the thread at ts.
	stuck func(ts string)
	// calls counts the history and replies calls, by path, and pageCap caps their pages.
	calls   map[string]int
	pageCap int
	// reacted are the messages with the bot's reaction, by channel and ts.
	reacted map[string]bool
	// statuses holds the status Slack shows in each thread, by talkKey, and statusCalls how
	// many calls Slack took. stuckStatus, when set, runs before the answer to such a call.
	statuses    map[string]string
	statusCalls int
	stuckStatus func()
	// stuckPost, when set, runs before Slack answers any other call.
	stuckPost func(post)
	// updates counts the changes to messages that Slack took.
	updates int
	// before holds each changed message as it was, for a click from a screen that still shows it.
	before []post
	// gone has the fake answer thread_not_found for a thread without messages.
	gone bool
	// rootAgain has each page of a thread begin with its first message.
	rootAgain bool
	// read holds the channel and the thread of each replies call.
	read [][2]string
	// scopes are the app's, from docs/slack-app-manifest.yaml unless a test sets them.
	scopes []string
	// traceparents holds the header of each Web API call but the one that opens a socket, by
	// path. openError, when set, is Slack's refusal of that one.
	traceparents []string
	openError    string
	// methods counts the calls by Web API method, or response_url. broken, when set, answers a call
	// in Slack's place, unless it returns false.
	methods  map[string]int
	patience time.Duration
	broken   func(method string, w http.ResponseWriter, r *http.Request) bool
}

// manifestScopes are the bot scopes in the manifest docs/slack.md has people use.
func manifestScopes(t *testing.T) []string {
	data, err := os.ReadFile("../../docs/slack-app-manifest.yaml")
	require.NoError(t, err)
	var m struct {
		OAuthConfig struct {
			Scopes struct{ Bot []string }
		} `json:"oauth_config"`
	}
	require.NoError(t, yaml.Unmarshal(data, &m))
	require.NotEmpty(t, m.OAuthConfig.Scopes.Bot)
	return m.OAuthConfig.Scopes.Bot
}

// allowed says whether the app has the scope method needs in channel. The caller holds f.mu.
func (f *fakeSlack) allowed(method, channel string) bool {
	need := "chat:write"
	switch {
	case strings.HasPrefix(method, "reactions."):
		need = "reactions:write"
	case strings.HasPrefix(method, "conversations.") && direct(channel):
		need = "im:history"
	case strings.HasPrefix(method, "conversations."):
		need = "channels:history"
	}
	return slices.Contains(f.scopes, need)
}

// post is a message the bridge sent: in a channel, in a thread, only to user, or a
// reaction to the message at ts. Another app's message has bot set, and a person's has human.
type post struct {
	method                    string
	channel, thread, user, ts string
	text                      string
	blocks                    slack.Blocks
	reaction                  string
	metadata                  slack.SlackMetadata
	bot                       string
	// plain says that Slack shows text without formatting it.
	plain bool
	// more holds other fields of the message in Slack's JSON.
	more map[string]any
}

// fakeBot is the bridge's bot ID in the fake, and fakeBotUser its user ID.
const (
	fakeBot     = "BKWORKFLOW"
	fakeBotUser = "UKWORKFLOW"
	human       = "a person"
	tombstone   = "a deleted message"
)

func newFakeSlack(t *testing.T) *fakeSlack {
	f := &fakeSlack{t: t, acks: map[string]bool{}, statuses: map[string]string{}, reacted: map[string]bool{}, calls: map[string]int{}, methods: map[string]int{}, patience: time.Minute, pageCap: 1000, scopes: manifestScopes(t)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/apps.connections.open", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		refusal := f.openError
		f.mu.Unlock()
		if refusal != "" {
			writeJSON(w, map[string]any{"ok": false, "error": refusal})
			return
		}
		writeJSON(w, map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(f.server.URL, "http") + "/ws"})
	})
	mux.HandleFunc("GET /ws", f.socket)
	mux.HandleFunc("POST /api/auth.test", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "bot_id": fakeBot, "user_id": fakeBotUser, "team_id": "T1", "url": "https://team.slack.com/"})
	})
	mux.HandleFunc("POST /api/conversations.history", f.history)
	mux.HandleFunc("POST /api/conversations.replies", f.threadReplies)
	mux.HandleFunc("POST /api/{method}", f.api)
	mux.HandleFunc("POST /response", func(w http.ResponseWriter, r *http.Request) {
		var msg slack.WebhookMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode a command reply: %v", err)
		}
		if msg.UnfurlLinks == nil || *msg.UnfurlLinks || msg.UnfurlMedia == nil || *msg.UnfurlMedia {
			t.Errorf("a command's reply lets Slack show link previews: %s", msg.Text)
		}
		f.mu.Lock()
		f.replies = append(f.replies, msg.Text)
		f.mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	})
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			method, api := strings.CutPrefix(r.URL.Path, "/api/")
			if !api {
				method = "response_url"
			}
			f.mu.Lock()
			f.methods[method]++
			if api && method != "apps.connections.open" {
				f.traceparents = append(f.traceparents, r.URL.Path+" "+r.Header.Get("traceparent"))
			}
			broken := f.broken
			f.mu.Unlock()
			if broken != nil && broken(method, w, r) {
				return
			}
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(f.server.Close)
	return f
}

// web is a client of the fake that waits for an answer as long as f.patience.
func (f *fakeSlack) web() *slack.Client {
	return slack.New("xoxb-hunter", slack.OptionAppLevelToken("xapp-hunter"), slack.OptionAPIURL(f.server.URL+"/api/"), slack.OptionHTTPClient(SlackClient(f.patience)))
}

// client is a Socket Mode client of the fake.
func (f *fakeSlack) client() *socketmode.Client { return socketmode.New(f.web()) }

// connects is how many Socket Mode connections the bridge has asked for.
func (f *fakeSlack) connects() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.methods["apps.connections.open"]
}

func (f *fakeSlack) socket(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock() // Whoever sees the socket open finds it in f.conn.
	conn, err := (&websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}).Upgrade(w, r, nil)
	if err != nil {
		f.mu.Unlock()
		f.t.Errorf("upgrade: %v", err)
		return
	}
	defer func() { _ = conn.Close() }()
	f.conn = conn
	err = conn.WriteJSON(map[string]any{"type": "hello"})
	f.mu.Unlock()
	if err != nil {
		return
	}
	for {
		var ack struct {
			EnvelopeID string `json:"envelope_id"`
		}
		if err := conn.ReadJSON(&ack); err != nil {
			return
		}
		f.mu.Lock()
		f.acks[ack.EnvelopeID] = true
		f.mu.Unlock()
	}
}

func (f *fakeSlack) api(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	p := post{method: r.PathValue("method"), channel: cmp.Or(r.Form.Get("channel"), r.Form.Get("channel_id")), thread: r.Form.Get("thread_ts"),
		user: r.Form.Get("user"), text: cmp.Or(r.Form.Get("text"), r.Form.Get("status")), reaction: r.Form.Get("name"), ts: cmp.Or(r.Form.Get("timestamp"), r.Form.Get("ts"))}
	p.plain = r.Form.Get("mrkdwn") == "false"
	changes := p.method == "chat.update"
	if strings.HasPrefix(p.method, "chat.") && !changes && (r.Form.Get("unfurl_links") != "false" || r.Form.Get("unfurl_media") != "false") {
		f.t.Errorf("%s lets Slack show link previews: %s", p.method, p.text)
	}
	// chat.update looks for names unless parse says none, unlike the methods that post.
	if parse := r.Form.Get("parse"); parse != "" && !changes || parse != "none" && changes || r.Form.Get("link_names") != "" {
		f.t.Errorf("%s asks Slack to look for names in its text", p.method)
	}
	if r.Form.Has("thread_ts") && p.thread == "" {
		f.t.Errorf("%s names a thread with no timestamp", p.method)
	}
	if blocks := r.Form.Get("blocks"); blocks != "" {
		if err := json.Unmarshal([]byte(blocks), &p.blocks); err != nil {
			f.t.Errorf("blocks: %v", err)
		}
		// Slack answers invalid_blocks to a block with an empty text.
		if strings.Contains(blocks, `"text":""`) {
			f.t.Errorf("%s has an empty text in a block: %s", p.method, blocks)
		}
		var raw any
		_ = json.Unmarshal([]byte(blocks), &raw)
		if text := parsed(raw); text != "" {
			f.t.Errorf("%s lets Slack look for names in a block: %s", p.method, text)
		}
	}
	if metadata := r.Form.Get("metadata"); metadata != "" {
		if err := json.Unmarshal([]byte(metadata), &p.metadata); err != nil {
			f.t.Errorf("metadata: %v", err)
		}
	}
	if key, _ := p.metadata.EventPayload["key"].(string); strings.HasPrefix(key, replyPrefix) && len(p.blocks.BlockSet) > 0 {
		if found := harm(p.blocks.BlockSet); found != "" {
			f.t.Errorf("a reply has %s: %q", found, p.text)
		}
	}
	if p.method == setStatus && f.stuckStatus != nil {
		f.stuckStatus()
	}
	if f.stuckPost != nil {
		f.stuckPost(p)
	}
	f.mu.Lock()
	f.next++
	if p.ts == "" {
		p.ts = f.stamp()
	}
	if f.limited != nil && f.limited(p) {
		f.mu.Unlock()
		tooMany(w)
		return
	}
	if f.fail != nil && f.fail(p) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	if f.refusal != nil {
		if refusal := f.refusal(p); refusal != "" {
			f.mu.Unlock()
			writeJSON(w, map[string]any{"ok": false, "error": refusal})
			return
		}
	}
	if !f.allowed(p.method, p.channel) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "missing_scope"})
		return
	}
	if on := p.method == "reactions.add"; on || p.method == "reactions.remove" {
		key := p.channel + "/" + p.ts
		if f.reacted[key] == on {
			f.mu.Unlock()
			writeJSON(w, map[string]any{"ok": false, "error": map[bool]string{true: "already_reacted", false: "no_reaction"}[on]})
			return
		}
		f.reacted[key] = on
	}
	switch thread := talkKey(p.channel, p.thread); p.method {
	case setStatus:
		f.statuses[thread] = p.text
		f.statusCalls++
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": true})
		return
	case "chat.postMessage":
		// Slack takes the status away when the app posts in the thread.
		delete(f.statuses, thread)
	}
	if changes {
		i := slices.IndexFunc(f.posts, func(q post) bool {
			return q.method == "chat.postMessage" && q.channel == p.channel && q.ts == p.ts && q.bot == ""
		})
		if i < 0 {
			f.mu.Unlock()
			writeJSON(w, map[string]any{"ok": false, "error": "message_not_found"})
			return
		}
		f.updates++
		f.before = append(f.before, f.posts[i])
		f.posts[i].text, f.posts[i].blocks = p.text, p.blocks
		if p.metadata.EventType != "" {
			f.posts[i].metadata = p.metadata
		}
	} else {
		f.posts = append(f.posts, p)
	}
	f.mu.Unlock()
	writeJSON(w, map[string]any{"ok": true, "channel": p.channel, "ts": p.ts, "message_ts": p.ts})
}

const setStatus = "assistant.threads.setStatus"

// shownStatuses are the statuses Slack shows, of all threads.
func (f *fakeSlack) shownStatuses() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.DeleteFunc(slices.Sorted(maps.Values(f.statuses)), func(s string) bool { return s == "" })
}

// calledStatus is how many calls set or cleared a status.
func (f *fakeSlack) calledStatus() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.statusCalls
}

// tooMany refuses a call as Slack does past a rate limit.
func tooMany(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	w.WriteHeader(http.StatusTooManyRequests)
	writeJSON(w, map[string]any{"ok": false, "error": "ratelimited"})
}

// parsed is the text of a mrkdwn object anywhere in block that Slack would look for names
// and URLs in, or "".
func parsed(block any) string {
	var in []any
	switch v := block.(type) {
	case []any:
		in = v
	case map[string]any:
		if v["type"] == "mrkdwn" && v["verbatim"] != true {
			return fmt.Sprint(v["text"])
		}
		in = slices.Collect(maps.Values(v))
	}
	for _, v := range in {
		if text := parsed(v); text != "" {
			return text
		}
	}
	return ""
}

// remove deletes the message at ts. Slack keeps a tombstone in place of one with replies, until the last of
// those is gone.
func (f *fakeSlack) remove(ts string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := slices.IndexFunc(f.posts, func(p post) bool { return p.method == "chat.postMessage" && p.ts == ts })
	if slices.ContainsFunc(f.posts, func(p post) bool { return p.thread == ts }) {
		f.posts[i] = post{method: "chat.postMessage", channel: f.posts[i].channel, ts: ts, text: "This message was deleted.", bot: tombstone}
		return
	}
	root := f.posts[i].thread
	f.posts = slices.Delete(f.posts, i, i+1)
	if !slices.ContainsFunc(f.posts, func(p post) bool { return p.thread == root }) {
		f.posts = slices.DeleteFunc(f.posts, func(p post) bool { return p.ts == root && p.bot == tombstone })
	}
}

// stamp is a new message timestamp. The caller holds f.mu.
func (f *fakeSlack) stamp() string {
	return fmt.Sprintf("%d.%06d", time.Now().Unix(), f.next)
}

// add stores a message another app or a person posted, and returns its timestamp.
func (f *fakeSlack) add(p post) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	p.method, p.ts = "chat.postMessage", cmp.Or(p.ts, f.stamp())
	f.posts = append(f.posts, p)
	return p.ts
}

// message is p as the Web API returns it, with its metadata only when withMetadata is set.
// Slack's reference doesn't say what a history call returns to an app without
// metadata.message:read, so the fake leaves the metadata out.
func message(p post, withMetadata bool) map[string]any {
	m := map[string]any{"type": "message", "ts": p.ts, "text": p.text}
	switch p.bot {
	case human:
		m["user"] = p.user
	case tombstone:
		m["user"], m["subtype"] = "USLACKBOT", "tombstone"
	default:
		m["bot_id"] = cmp.Or(p.bot, fakeBot)
	}
	if p.thread != "" {
		m["thread_ts"] = p.thread
	}
	if len(p.blocks.BlockSet) > 0 {
		m["blocks"] = p.blocks
	}
	maps.Copy(m, p.more)
	if withMetadata && p.metadata.EventType != "" {
		m["metadata"] = p.metadata
	}
	return m
}

// history answers conversations.history as Slack does: the channel's top-level messages
// after oldest, newest first, a page of limit at a time.
func (f *fakeSlack) history(w http.ResponseWriter, r *http.Request) {
	f.listed(w, r, func(p post) bool {
		return p.channel == r.Form.Get("channel") && p.thread == "" && p.ts > r.Form.Get("oldest")
	}, true)
}

// threadReplies answers conversations.replies: the thread's first message and its replies
// oldest first, a page of limit at a time.
func (f *fakeSlack) threadReplies(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	ts := r.Form.Get("ts")
	f.mu.Lock()
	f.read = append(f.read, [2]string{r.Form.Get("channel"), ts})
	f.mu.Unlock()
	if f.stuck != nil {
		f.stuck(ts)
	}
	here := func(p post) bool {
		return p.channel == r.Form.Get("channel") && (p.ts == ts && p.thread == "" || p.thread == ts)
	}
	if len(f.sent(here)) == 0 && f.gone {
		writeJSON(w, map[string]any{"ok": false, "error": "thread_not_found"})
		return
	}
	f.listed(w, r, func(p post) bool { return here(p) && (p.ts == ts || p.ts > r.Form.Get("oldest")) }, false)
}

func (f *fakeSlack) listed(w http.ResponseWriter, r *http.Request, keep func(post) bool, newestFirst bool) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	f.mu.Lock()
	f.calls[r.URL.Path]++
	if f.limited != nil && f.limited(post{method: strings.TrimPrefix(r.URL.Path, "/api/"), channel: r.Form.Get("channel")}) {
		f.mu.Unlock()
		tooMany(w)
		return
	}
	if f.fail != nil && f.fail(post{method: strings.TrimPrefix(r.URL.Path, "/api/"), channel: r.Form.Get("channel")}) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	if !f.allowed(strings.TrimPrefix(r.URL.Path, "/api/"), r.Form.Get("channel")) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "missing_scope"})
		return
	}
	var all []map[string]any
	for _, p := range f.posts {
		if p.method == "chat.postMessage" && keep(p) {
			m := message(p, r.Form.Get("include_all_metadata") == "1" && slices.Contains(f.scopes, "metadata.message:read"))
			if f.shows != nil && p.bot == "" {
				f.shows(m)
			}
			all = append(all, m)
		}
	}
	f.mu.Unlock()
	if newestFirst {
		slices.Reverse(all)
	}
	start, _ := strconv.Atoi(r.Form.Get("cursor"))
	limit, err := strconv.Atoi(r.Form.Get("limit"))
	if err != nil || limit <= 0 {
		f.t.Errorf("%s without a limit", r.URL.Path)
	}
	limit = min(limit, f.pageCap)
	end := min(start+limit, len(all))
	page := all[start:end]
	if f.rootAgain && !newestFirst && start > 0 {
		page = slices.Concat(all[:1], page)
	}
	resp := map[string]any{"ok": true, "messages": page, "has_more": end < len(all)}
	if end < len(all) {
		resp["response_metadata"] = map[string]any{"next_cursor": strconv.Itoa(end)}
	}
	writeJSON(w, resp)
}

// send delivers a Socket Mode envelope of kind with payload, and returns its ID.
func (f *fakeSlack) send(kind string, payload any) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	id := fmt.Sprintf("envelope-%d", f.next)
	if f.conn == nil {
		f.t.Fatal("the bridge isn't connected")
	}
	f.push(f.conn, id, kind, payload, 0)
	return id
}

// push sends an envelope on conn, again when attempt isn't 0. The caller holds f.mu.
func (f *fakeSlack) push(conn *websocket.Conn, id, kind string, payload any, attempt int) {
	if err := conn.WriteJSON(map[string]any{"envelope_id": id, "type": kind, "payload": payload, "retry_attempt": attempt}); err != nil {
		f.t.Fatalf("send %s: %v", kind, err)
	}
}

func (f *fakeSlack) connected() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conn != nil
}

func (f *fakeSlack) acked(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acks[id]
}

// sent returns the posts that match keep.
func (f *fakeSlack) sent(keep func(post) bool) []post {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []post
	for _, p := range f.posts {
		if keep(p) {
			out = append(out, p)
		}
	}
	return out
}

func (f *fakeSlack) commandReplies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.replies...)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
