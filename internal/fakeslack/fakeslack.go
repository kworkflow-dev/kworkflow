// Package fakeslack is an in-memory Slack for the Slack bridge's tests, with the Web API methods that the bridge
// calls and a Socket Mode connection. It also fails a test for some calls that Slack would take, such as one
// that lets Slack show link previews.
package fakeslack

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// T is the part of testing.T that the fake reports to.
type T interface {
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// Server serves the Web API methods the bridge calls and a Socket Mode connection the
// test sends events on.
type Server struct {
	*httptest.Server
	t T

	Mu   sync.Mutex
	Conn *websocket.Conn
	// RequestURL, when set, is where the fake posts what it sends, as Slack does in webhook mode, signed with
	// SigningSecret.
	RequestURL, SigningSecret string
	Posts                     []Post
	replies                   []string
	// ReplyBlocks are the blocks of each command reply, in the order of CommandReplies.
	ReplyBlocks []slack.Blocks
	Acks        map[string]bool
	Next        int
	// Wrong, when set, says what is wrong with a message the bridge sends, or "". That fails the test.
	Wrong func(Post) string
	// Fail, when set, makes each Web API call it returns true for answer ok:false.
	Fail func(Post) bool
	// Refusal, when set, is the error each Web API call gets, or "" to take it.
	Refusal func(Post) string
	// Shows, when set, changes the bridge's own messages as the thread's read returns them.
	Shows func(map[string]any)
	// Limited, when set, makes each Web API call it returns true for answer 429 with a
	// Retry-After of one second.
	Limited func(Post) bool
	// Stuck, when set, runs before the answer to each read of the thread at ts.
	Stuck func(ts string)
	// Calls counts the history and replies calls, by path, and PageCap caps their pages.
	Calls   map[string]int
	PageCap int
	// reacted are the messages with the bot's reaction, by channel and ts.
	reacted map[string]bool
	// statuses holds the status Slack shows in each thread, by channel and thread, and statusCalls how
	// many calls Slack took. StuckStatus, when set, runs before the answer to such a call.
	statuses    map[string]string
	statusCalls int
	StuckStatus func()
	// StuckPost, when set, runs before Slack answers any other call.
	StuckPost func(Post)
	// Updates counts the changes to messages that Slack took.
	Updates int
	// Before holds each changed message as it was, for a click from a screen that still shows it.
	Before []Post
	// Gone has the fake answer thread_not_found for a thread without messages.
	Gone bool
	// RootAgain has each page of a thread begin with its first message.
	RootAgain bool
	// Read holds the channel and the thread of each replies call.
	Read [][2]string
	// Scopes are the app's.
	Scopes []string
	// Traceparents holds the header of each Web API call but the one that opens a socket, by
	// path. OpenError, when set, is Slack's refusal of that one.
	Traceparents []string
	OpenError    string
	// Methods counts the calls by Web API method, or response_url. Broken, when set, answers a call
	// in Slack's place, unless it returns false.
	Methods map[string]int
	Broken  func(method string, w http.ResponseWriter, r *http.Request) bool
	// Channels holds what conversations.info says of each channel that isn't a public one. A post to an archived
	// one gets is_archived.
	Channels map[string]map[string]any
	// StuckCreate, when set, runs while agents.conversations.create makes a channel. LoseCreate loses the answer
	// after it did.
	StuckCreate func()
	LoseCreate  bool
	// opened is the channel of each session ID, opening the session IDs whose channel is being made, and origins
	// the message that each channel was made for.
	opened  map[string]string
	opening map[string]bool
	origins map[string]Post
	// users are the members that users.info knows, by ID. A field that a map lacks is missing from Slack's answer, as
	// is_stranger is for a member.
	users map[string]map[string]any
	// Views are the tabs of each channel, by channel and key, and Bars the links over each channel's message box.
	Views map[string]map[string]View
	Bars  map[string][]slack.AgentContextBarItem
}

// View is a tab as setView left it.
type View struct {
	Name   string
	Blocks slack.Blocks
}

// SetUser makes users.info know the member id, with fields as Slack's user object has them. Slack leaves out
// profile.email and is_email_confirmed unless the app has the scope users:read.email.
func (f *Server) SetUser(id string, fields map[string]any) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.users == nil {
		f.users = map[string]map[string]any{}
	}
	f.users[id] = fields
}

func (f *Server) usersInfo(w http.ResponseWriter, r *http.Request) {
	f.Mu.Lock()
	user, known := f.users[r.FormValue("user")]
	scopes := f.Scopes
	f.Mu.Unlock()
	switch {
	case !slices.Contains(scopes, "users:read"):
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "missing_scope", "needed": "users:read"})
	case !known:
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "user_not_found"})
	default:
		out := maps.Clone(user)
		if !slices.Contains(scopes, "users:read.email") {
			delete(out, "is_email_confirmed")
			if profile, ok := out["profile"].(map[string]any); ok {
				profile = maps.Clone(profile)
				delete(profile, "email")
				out["profile"] = profile
			}
		}
		out["id"] = r.FormValue("user")
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "user": out})
	}
}

// allowed says whether the app has the scope method needs in channel. The caller holds f.Mu.
func (f *Server) allowed(method, channel string) bool {
	need := "chat:write"
	switch {
	case strings.HasPrefix(method, "reactions."):
		need = "reactions:write"
	case strings.HasPrefix(method, "conversations.") && strings.HasPrefix(channel, "D"):
		need = "im:history"
	case strings.HasPrefix(method, "conversations."):
		need = "channels:history"
	}
	return slices.Contains(f.Scopes, need)
}

// Post is a message the bridge sent: in a channel, in a thread, only to user, or a
// reaction to the message at ts. Another app's message has Bot set, and a person's Bot is Human.
type Post struct {
	Method                    string
	Channel, Thread, User, TS string
	Text                      string
	Blocks                    slack.Blocks
	Reaction                  string
	Metadata                  slack.SlackMetadata
	Bot                       string
	// Plain says that Slack shows text without formatting it.
	Plain bool
	// More holds other fields of the message in Slack's JSON.
	More map[string]any
}

// Bot is the bridge's bot ID in the fake, and BotUser its user ID. Human and Tombstone are the Bot of a
// person's message and of a deleted one.
const (
	Bot       = "BKWORKFLOW"
	BotUser   = "UKWORKFLOW"
	Human     = "a person"
	Tombstone = "a deleted message"
)

// New starts a Slack whose app has scopes. It reports a wrong call to t. The caller closes it,
// because a command without a test can't use Cleanup.
func New(t T, scopes []string) *Server {
	f := &Server{t: t, Acks: map[string]bool{}, statuses: map[string]string{}, reacted: map[string]bool{}, Calls: map[string]int{}, Methods: map[string]int{}, PageCap: 1000, Scopes: scopes,
		Channels: map[string]map[string]any{}, opened: map[string]string{}, opening: map[string]bool{}, origins: map[string]Post{}, Views: map[string]map[string]View{}, Bars: map[string][]slack.AgentContextBarItem{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/apps.connections.open", func(w http.ResponseWriter, _ *http.Request) {
		f.Mu.Lock()
		refusal := f.OpenError
		f.Mu.Unlock()
		if refusal != "" {
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": refusal})
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(f.URL, "http") + "/ws"})
	})
	mux.HandleFunc("GET /ws", f.socket)
	mux.HandleFunc("POST /api/auth.test", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "bot_id": Bot, "user_id": BotUser, "team_id": "T1", "team": "Acme", "url": "https://team.slack.com/"})
	})
	mux.HandleFunc("POST /api/conversations.history", f.history)
	mux.HandleFunc("POST /api/conversations.replies", f.threadReplies)
	mux.HandleFunc("POST /api/conversations.info", f.info)
	mux.HandleFunc("POST /api/agents.conversations.create", f.create)
	mux.HandleFunc("POST /api/agents.conversations.setView", f.setView)
	mux.HandleFunc("POST /api/agents.conversations.setProperties", f.setProperties)
	mux.HandleFunc("POST /api/users.info", f.usersInfo)
	mux.HandleFunc("POST /api/{method}", f.api)
	mux.HandleFunc("POST /response", func(w http.ResponseWriter, r *http.Request) {
		var msg slack.WebhookMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode a command reply: %v", err)
		}
		if msg.UnfurlLinks == nil || *msg.UnfurlLinks || msg.UnfurlMedia == nil || *msg.UnfurlMedia {
			t.Errorf("a command's reply lets Slack show link previews: %s", msg.Text)
		}
		if msg.ResponseType != slack.ResponseTypeEphemeral {
			t.Errorf("a command's reply shows to the whole channel: %s", msg.Text)
		}
		f.Mu.Lock()
		f.replies = append(f.replies, msg.Text)
		var blocks slack.Blocks
		if msg.Blocks != nil {
			blocks = *msg.Blocks
		}
		f.ReplyBlocks = append(f.ReplyBlocks, blocks)
		f.Mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	})
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			method, api := strings.CutPrefix(r.URL.Path, "/api/")
			if !api {
				method = "response_url"
			}
			f.Mu.Lock()
			f.Methods[method]++
			if api && method != "apps.connections.open" {
				f.Traceparents = append(f.Traceparents, r.URL.Path+" "+r.Header.Get("traceparent"))
			}
			broken := f.Broken
			f.Mu.Unlock()
			if broken != nil && broken(method, w, r) {
				return
			}
		}
		mux.ServeHTTP(w, r)
	}))
	return f
}

// Connects is how many Socket Mode connections the bridge has asked for.
func (f *Server) Connects() int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Methods["apps.connections.open"]
}

func (f *Server) socket(w http.ResponseWriter, r *http.Request) {
	f.Mu.Lock() // Whoever sees the socket open finds it in f.conn.
	conn, err := (&websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}).Upgrade(w, r, nil)
	if err != nil {
		f.Mu.Unlock()
		f.t.Errorf("upgrade: %v", err)
		return
	}
	defer func() { _ = conn.Close() }()
	f.Conn = conn
	err = conn.WriteJSON(map[string]any{"type": "hello"})
	f.Mu.Unlock()
	if err != nil {
		return
	}
	go ping(conn)
	for {
		var ack struct {
			EnvelopeID string `json:"envelope_id"`
		}
		if err := conn.ReadJSON(&ack); err != nil {
			return
		}
		f.Mu.Lock()
		f.Acks[ack.EnvelopeID] = true
		f.Mu.Unlock()
	}
}

// ping pings conn as Slack does until it closes, because the client gives up a connection after 30 seconds without a
// ping.
func ping(conn *websocket.Conn) {
	for conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)) == nil {
		time.Sleep(5 * time.Second)
	}
}

func (f *Server) api(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	p := Post{Method: r.PathValue("method"), Channel: cmp.Or(r.Form.Get("channel"), r.Form.Get("channel_id")), Thread: r.Form.Get("thread_ts"),
		User: r.Form.Get("user"), Text: cmp.Or(r.Form.Get("text"), r.Form.Get("status")), Reaction: r.Form.Get("name"), TS: cmp.Or(r.Form.Get("timestamp"), r.Form.Get("ts"))}
	p.Plain = r.Form.Get("mrkdwn") == "false"
	changes := p.Method == "chat.update"
	if strings.HasPrefix(p.Method, "chat.") && !changes && (r.Form.Get("unfurl_links") != "false" || r.Form.Get("unfurl_media") != "false") {
		f.t.Errorf("%s lets Slack show link previews: %s", p.Method, p.Text)
	}
	// chat.update looks for names unless parse says none, unlike the methods that post.
	if parse := r.Form.Get("parse"); parse != "" && !changes || parse != "none" && changes || r.Form.Get("link_names") != "" {
		f.t.Errorf("%s asks Slack to look for names in its text", p.Method)
	}
	if r.Form.Has("thread_ts") && p.Thread == "" {
		f.t.Errorf("%s names a thread with no timestamp", p.Method)
	}
	if blocks := r.Form.Get("blocks"); blocks != "" {
		if err := json.Unmarshal([]byte(blocks), &p.Blocks); err != nil {
			f.t.Errorf("blocks: %v", err)
		}
		// Slack answers invalid_blocks to a block with an empty text.
		if strings.Contains(blocks, `"text":""`) {
			f.t.Errorf("%s has an empty text in a block: %s", p.Method, blocks)
		}
		var raw any
		_ = json.Unmarshal([]byte(blocks), &raw)
		if text := parsed(raw); text != "" {
			f.t.Errorf("%s lets Slack look for names in a block: %s", p.Method, text)
		}
	}
	if metadata := r.Form.Get("metadata"); metadata != "" {
		if err := json.Unmarshal([]byte(metadata), &p.Metadata); err != nil {
			f.t.Errorf("metadata: %v", err)
		}
	}
	if f.Wrong != nil {
		if found := f.Wrong(p); found != "" {
			f.t.Errorf("%s has %s: %q", p.Method, found, p.Text)
		}
	}
	if p.Method == SetStatus && f.StuckStatus != nil {
		f.StuckStatus()
	}
	if f.StuckPost != nil {
		f.StuckPost(p)
	}
	f.Mu.Lock()
	f.Next++
	if p.TS == "" {
		p.TS = f.Stamp()
	}
	if f.Limited != nil && f.Limited(p) {
		f.Mu.Unlock()
		TooMany(w)
		return
	}
	if f.Fail != nil && f.Fail(p) {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	if f.Refusal != nil {
		if refusal := f.Refusal(p); refusal != "" {
			f.Mu.Unlock()
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": refusal})
			return
		}
	}
	if !f.allowed(p.Method, p.Channel) {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "missing_scope"})
		return
	}
	if strings.HasPrefix(p.Method, "chat.") && f.Channels[p.Channel]["is_archived"] == true {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "is_archived"})
		return
	}
	if on := p.Method == "reactions.add"; on || p.Method == "reactions.remove" {
		key := p.Channel + "/" + p.TS
		if f.reacted[key] == on {
			f.Mu.Unlock()
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": map[bool]string{true: "already_reacted", false: "no_reaction"}[on]})
			return
		}
		f.reacted[key] = on
	}
	switch thread := p.Channel + "/" + p.Thread; p.Method {
	case SetStatus:
		f.statuses[thread] = p.Text
		f.statusCalls++
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
		return
	case "chat.postMessage":
		// Slack takes the status away when the app posts in the thread.
		delete(f.statuses, thread)
	}
	if changes {
		i := slices.IndexFunc(f.Posts, func(q Post) bool {
			return q.Method == "chat.postMessage" && q.Channel == p.Channel && q.TS == p.TS && q.Bot == ""
		})
		if i < 0 {
			f.Mu.Unlock()
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "message_not_found"})
			return
		}
		f.Updates++
		f.Before = append(f.Before, f.Posts[i])
		f.Posts[i].Text, f.Posts[i].Blocks = p.Text, p.Blocks
		if p.Metadata.EventType != "" {
			f.Posts[i].Metadata = p.Metadata
		}
	} else {
		f.Posts = append(f.Posts, p)
	}
	f.Mu.Unlock()
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "channel": p.Channel, "ts": p.TS, "message_ts": p.TS})
}

const SetStatus = "assistant.threads.setStatus"

// ShownStatuses are the statuses Slack shows, of all threads.
func (f *Server) ShownStatuses() []string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return slices.DeleteFunc(slices.Sorted(maps.Values(f.statuses)), func(s string) bool { return s == "" })
}

// CalledStatus is how many calls set or cleared a status.
func (f *Server) CalledStatus() int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.statusCalls
}

// TooMany refuses a call as Slack does past a rate limit.
func TooMany(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	httpx.WriteJSON(w, http.StatusTooManyRequests, map[string]any{"ok": false, "error": "ratelimited"})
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

// Remove deletes the message at ts. Slack keeps a tombstone in place of one with replies, until the last of
// those is gone.
func (f *Server) Remove(ts string) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	i := slices.IndexFunc(f.Posts, func(p Post) bool { return p.Method == "chat.postMessage" && p.TS == ts })
	if slices.ContainsFunc(f.Posts, func(p Post) bool { return p.Thread == ts }) {
		f.Posts[i] = Post{Method: "chat.postMessage", Channel: f.Posts[i].Channel, TS: ts, Text: "This message was deleted.", Bot: Tombstone}
		return
	}
	root := f.Posts[i].Thread
	f.Posts = slices.Delete(f.Posts, i, i+1)
	if !slices.ContainsFunc(f.Posts, func(p Post) bool { return p.Thread == root }) {
		f.Posts = slices.DeleteFunc(f.Posts, func(p Post) bool { return p.TS == root && p.Bot == Tombstone })
	}
}

// Stamp is a new message timestamp. The caller holds f.Mu.
func (f *Server) Stamp() string {
	return fmt.Sprintf("%d.%06d", time.Now().Unix(), f.Next)
}

// Add stores a message another app or a person posted, and returns its timestamp.
func (f *Server) Add(p Post) string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	f.Next++
	p.Method, p.TS = "chat.postMessage", cmp.Or(p.TS, f.Stamp())
	f.Posts = append(f.Posts, p)
	return p.TS
}

// Message is p as the Web API returns it, with its metadata only when withMetadata is set.
// Slack's reference doesn't say what a history call returns to an app without
// metadata.message:read, so the fake leaves the metadata out.
func Message(p Post, withMetadata bool) map[string]any {
	m := map[string]any{"type": "message", "ts": p.TS, "text": p.Text}
	switch p.Bot {
	case Human:
		m["user"] = p.User
	case Tombstone:
		m["user"], m["subtype"] = "USLACKBOT", "tombstone"
	default:
		m["bot_id"] = cmp.Or(p.Bot, Bot)
	}
	if p.Thread != "" {
		m["thread_ts"] = p.Thread
	}
	if len(p.Blocks.BlockSet) > 0 {
		m["blocks"] = p.Blocks
	}
	maps.Copy(m, p.More)
	if withMetadata && p.Metadata.EventType != "" {
		m["metadata"] = p.Metadata
	}
	return m
}

// history answers conversations.history as Slack does: the channel's top-level messages after oldest and before
// latest, or at it with inclusive, a page of limit at a time and newest first in a page. Without oldest, or with 0,
// the pages go from the newest message back. With oldest, the first page is the one nearest to it, and the cursor
// goes on to newer messages (TestHistoryPagesAsSlackDoes).
func (f *Server) history(w http.ResponseWriter, r *http.Request) {
	oldest, latest := r.FormValue("oldest"), r.FormValue("latest")
	f.listed(w, r, func(p Post) bool {
		before := latest == "" || p.TS < latest || p.TS == latest && r.Form.Get("inclusive") == "1"
		return p.Channel == r.Form.Get("channel") && p.Thread == "" && p.TS > oldest && before
	}, cmp.Or(oldest, "0") == "0")
}

// threadReplies answers conversations.replies: the thread's first message and its replies
// oldest first, a page of limit at a time.
func (f *Server) threadReplies(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	ts := r.Form.Get("ts")
	f.Mu.Lock()
	f.Read = append(f.Read, [2]string{r.Form.Get("channel"), ts})
	f.Mu.Unlock()
	if f.Stuck != nil {
		f.Stuck(ts)
	}
	here := func(p Post) bool {
		return p.Channel == r.Form.Get("channel") && (p.TS == ts && p.Thread == "" || p.Thread == ts)
	}
	if len(f.Sent(here)) == 0 && f.Gone {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "thread_not_found"})
		return
	}
	f.listed(w, r, func(p Post) bool { return here(p) && (p.TS == ts || p.TS > r.Form.Get("oldest")) }, false)
}

func (f *Server) listed(w http.ResponseWriter, r *http.Request, keep func(Post) bool, newestFirst bool) {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	f.Mu.Lock()
	f.Calls[r.URL.Path]++
	if f.Limited != nil && f.Limited(Post{Method: strings.TrimPrefix(r.URL.Path, "/api/"), Channel: r.Form.Get("channel")}) {
		f.Mu.Unlock()
		TooMany(w)
		return
	}
	if f.Fail != nil && f.Fail(Post{Method: strings.TrimPrefix(r.URL.Path, "/api/"), Channel: r.Form.Get("channel"), TS: r.Form.Get("ts")}) {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "internal_error"})
		return
	}
	if !f.allowed(strings.TrimPrefix(r.URL.Path, "/api/"), r.Form.Get("channel")) {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "missing_scope"})
		return
	}
	var all []map[string]any
	for _, p := range f.Posts {
		if p.Method == "chat.postMessage" && keep(p) {
			m := Message(p, r.Form.Get("include_all_metadata") == "1" && slices.Contains(f.Scopes, "metadata.message:read"))
			if f.Shows != nil && p.Bot == "" {
				f.Shows(m)
			}
			all = append(all, m)
		}
	}
	f.Mu.Unlock()
	if newestFirst {
		slices.Reverse(all)
	}
	start, _ := strconv.Atoi(r.Form.Get("cursor"))
	limit, err := strconv.Atoi(r.Form.Get("limit"))
	if err != nil || limit <= 0 {
		f.t.Errorf("%s without a limit", r.URL.Path)
	}
	limit = min(limit, f.PageCap)
	end := min(start+limit, len(all))
	page := all[start:end]
	if f.RootAgain && !newestFirst && start > 0 {
		page = slices.Concat(all[:1], page)
	}
	if r.URL.Path == "/api/conversations.history" && !newestFirst {
		slices.Reverse(page)
	}
	resp := map[string]any{"ok": true, "messages": page, "has_more": end < len(all)}
	if end < len(all) {
		resp["response_metadata"] = map[string]any{"next_cursor": strconv.Itoa(end)}
	}
	httpx.WriteJSON(w, http.StatusOK, resp)
}

// Send delivers an envelope of kind with payload, over Socket Mode or to RequestURL, and returns its ID.
func (f *Server) Send(kind string, payload any) string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	f.Next++
	id := fmt.Sprintf("envelope-%d", f.Next)
	if f.Conn == nil && f.RequestURL == "" {
		f.t.Fatalf("the bridge isn't connected")
	}
	f.Push(f.Conn, id, kind, payload, 0)
	return id
}

// Push sends an envelope on conn, or to RequestURL when that is set, again when attempt isn't 0. The caller holds
// f.Mu.
func (f *Server) Push(conn *websocket.Conn, id, kind string, payload any, attempt int) {
	if f.RequestURL != "" {
		go f.Post(f.RequestURL, f.SigningSecret, id, kind, payload, attempt)
		return
	}
	if err := conn.WriteJSON(map[string]any{"envelope_id": id, "type": kind, "payload": payload, "retry_attempt": attempt}); err != nil {
		f.t.Fatalf("send %s: %v", kind, err)
	}
}

// Sign puts Slack's signature of body with secret at the time at on h.
func Sign(h http.Header, secret string, at time.Time, body []byte) {
	ts := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("v0:" + ts + ":"))
	mac.Write(body)
	h.Set("X-Slack-Request-Timestamp", ts)
	h.Set("X-Slack-Signature", "v0="+hex.EncodeToString(mac.Sum(nil)))
}

// Request is the HTTP request that Slack sends to to in webhook mode for an envelope of kind.
func Request(ctx context.Context, to, secret, kind string, payload any, attempt int) (*http.Request, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	contentType := "application/json"
	if kind != "events_api" {
		contentType = "application/x-www-form-urlencoded"
		form := url.Values{"payload": {string(body)}}
		if kind == "slash_commands" {
			var fields map[string]string
			if err := json.Unmarshal(body, &fields); err != nil {
				return nil, err
			}
			form = url.Values{}
			for k, v := range fields {
				form.Set(k, v)
			}
		}
		body = []byte(form.Encode())
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, to, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", contentType)
	if attempt > 0 {
		r.Header.Set("X-Slack-Retry-Num", strconv.Itoa(attempt))
		r.Header.Set("X-Slack-Retry-Reason", "http_error")
	}
	Sign(r.Header, secret, time.Now(), body)
	return r, nil
}

// Post sends an envelope to the bridge at to as a signed request, and returns the status, or 0 when nobody
// answered. A 200 acknowledges the envelope.
func (f *Server) Post(to, secret, id, kind string, payload any, attempt int) int {
	r, err := Request(context.Background(), to, secret, kind, payload, attempt)
	if err != nil {
		f.t.Errorf("send %s: %v", kind, err)
		return 0
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		f.Mu.Lock()
		f.Acks[id] = true
		f.Mu.Unlock()
	}
	return resp.StatusCode
}

func (f *Server) Connected() bool {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Conn != nil || f.RequestURL != ""
}

func (f *Server) Acked(id string) bool {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Acks[id]
}

// Sent returns the posts that match keep.
func (f *Server) Sent(keep func(Post) bool) []Post {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	var out []Post
	for _, p := range f.Posts {
		if keep(p) {
			out = append(out, p)
		}
	}
	return out
}

func (f *Server) CommandReplies() []string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return append([]string(nil), f.replies...)
}
