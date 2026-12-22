package slackbridge

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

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
}

// post is a message the bridge sent: in a channel, in a thread, only to user, or a
// reaction to the message at ts.
type post struct {
	method                    string
	channel, thread, user, ts string
	text                      string
	blocks                    slack.Blocks
	reaction                  string
}

func newFakeSlack(t *testing.T) *fakeSlack {
	f := &fakeSlack{t: t, acks: map[string]bool{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/apps.connections.open", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(f.server.URL, "http") + "/ws"})
	})
	mux.HandleFunc("GET /ws", f.socket)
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
	f.mu.Lock()
	if f.fail != nil && f.fail(p) {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	f.next++
	if p.method != "reactions.add" {
		p.ts = fmt.Sprintf("1700000000.%06d", f.next)
	}
	f.posts = append(f.posts, p)
	f.mu.Unlock()
	writeJSON(w, map[string]any{"ok": true, "channel": p.channel, "ts": p.ts, "message_ts": p.ts})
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
