package slackbridge

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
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
	// calls counts the history and replies calls, by path, and pageCap caps their pages.
	calls   map[string]int
	pageCap int
}

// post is a message the bridge sent: in a channel, in a thread, only to user, or a
// reaction to the message at ts. Another app's message has bot set.
type post struct {
	method                    string
	channel, thread, user, ts string
	text                      string
	blocks                    slack.Blocks
	reaction                  string
	metadata                  slack.SlackMetadata
	bot                       string
}

// fakeBot is the bridge's bot ID in the fake.
const fakeBot = "BKWORKFLOW"

func newFakeSlack(t *testing.T) *fakeSlack {
	f := &fakeSlack{t: t, acks: map[string]bool{}, calls: map[string]int{}, pageCap: 1000}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/apps.connections.open", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(f.server.URL, "http") + "/ws"})
	})
	mux.HandleFunc("GET /ws", f.socket)
	mux.HandleFunc("POST /api/auth.test", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "bot_id": fakeBot})
	})
	mux.HandleFunc("POST /api/conversations.history", f.history)
	mux.HandleFunc("POST /api/conversations.replies", f.threadReplies)
	mux.HandleFunc("POST /api/{method}", f.api)
	mux.HandleFunc("POST /response", func(w http.ResponseWriter, r *http.Request) {
		var msg slack.WebhookMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode a command reply: %v", err)
		}
		f.mu.Lock()
		f.replies = append(f.replies, msg.Text)
		f.mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

// client is a Socket Mode client of the fake.
func (f *fakeSlack) client() *socketmode.Client {
	return socketmode.New(slack.New("xoxb-test", slack.OptionAppLevelToken("xapp-test"), slack.OptionAPIURL(f.server.URL+"/api/")))
}

func (f *fakeSlack) socket(w http.ResponseWriter, r *http.Request) {
	conn, err := (&websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}).Upgrade(w, r, nil)
	if err != nil {
		f.t.Errorf("upgrade: %v", err)
		return
	}
	defer func() { _ = conn.Close() }()
	f.mu.Lock()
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
	p := post{method: r.PathValue("method"), channel: r.Form.Get("channel"), thread: r.Form.Get("thread_ts"),
		user: r.Form.Get("user"), text: r.Form.Get("text"), reaction: r.Form.Get("name"), ts: r.Form.Get("timestamp")}
	if blocks := r.Form.Get("blocks"); blocks != "" {
		if err := json.Unmarshal([]byte(blocks), &p.blocks); err != nil {
			f.t.Errorf("blocks: %v", err)
		}
	}
	if metadata := r.Form.Get("metadata"); metadata != "" {
		if err := json.Unmarshal([]byte(metadata), &p.metadata); err != nil {
			f.t.Errorf("metadata: %v", err)
		}
	}
	f.mu.Lock()
	if f.fail != nil && f.fail(p) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	f.next++
	if p.method != "reactions.add" {
		p.ts = f.stamp()
	}
	f.posts = append(f.posts, p)
	f.mu.Unlock()
	writeJSON(w, map[string]any{"ok": true, "channel": p.channel, "ts": p.ts, "message_ts": p.ts})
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
	p.method, p.ts = "chat.postMessage", f.stamp()
	f.posts = append(f.posts, p)
	return p.ts
}

// message is p as the Web API returns it, with its metadata only when the caller asked for
// it.
func message(p post, withMetadata bool) map[string]any {
	m := map[string]any{"type": "message", "ts": p.ts, "text": p.text, "bot_id": cmp.Or(p.bot, fakeBot)}
	if p.thread != "" {
		m["thread_ts"] = p.thread
	}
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

// threadReplies answers conversations.replies: the thread's first message and its replies,
// oldest first, a page of limit at a time.
func (f *fakeSlack) threadReplies(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	ts := r.Form.Get("ts")
	f.listed(w, r, func(p post) bool {
		return p.channel == r.Form.Get("channel") && (p.ts == ts && p.thread == "" || p.thread == ts)
	}, false)
}

func (f *fakeSlack) listed(w http.ResponseWriter, r *http.Request, keep func(post) bool, newestFirst bool) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	f.mu.Lock()
	f.calls[r.URL.Path]++
	if f.fail != nil && f.fail(post{method: strings.TrimPrefix(r.URL.Path, "/api/"), channel: r.Form.Get("channel")}) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	var all []map[string]any
	for _, p := range f.posts {
		if p.method == "chat.postMessage" && keep(p) {
			all = append(all, message(p, r.Form.Get("include_all_metadata") == "1"))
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
	resp := map[string]any{"ok": true, "messages": all[start:end], "has_more": end < len(all)}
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
	if err := f.conn.WriteJSON(map[string]any{"envelope_id": id, "type": kind, "payload": payload}); err != nil {
		f.t.Fatalf("send %s: %v", kind, err)
	}
	return id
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
