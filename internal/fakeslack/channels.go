package fakeslack

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// originBlock is the block ID of the first block of Slack's copy of the message that a code channel was made for.
const originBlock = "agent_channel_origin_context"

// channel is what conversations.info says of the channel id: its entry in Channels, or a public channel. The caller
// holds f.Mu.
func (f *Server) channel(id string) map[string]any {
	if c, ok := f.Channels[id]; ok {
		return c
	}
	return map[string]any{"id": id, "is_channel": true}
}

// info answers conversations.info as Slack does, with the fields of Channels.
func (f *Server) info(w http.ResponseWriter, r *http.Request) {
	p := f.parsed(r, "conversations.info")
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.refuses(w, p, "channels:read") {
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "channel": f.channel(p.Channel)})
}

// create answers agents.conversations.create as Slack did. The same session ID gives the same channel, whatever the
// name and also when it is archived. A second call while the first with a new session ID is open gets open_failed.
// Without an origin Slack makes a public channel. With one, the new channel begins with Slack's copy of the origin
// message, and Slack sends message_changed for the origin. LoseCreate makes the channel and then loses the answer.
func (f *Server) create(w http.ResponseWriter, r *http.Request) {
	p := f.parsed(r, "agents.conversations.create")
	session, channel, ts := r.Form.Get("session_id"), r.Form.Get("origin_channel_id"), r.Form.Get("origin_message_ts")
	f.Mu.Lock()
	if f.refuses(w, p, "code_channels:manage") {
		f.Mu.Unlock()
		return
	}
	if id, ok := f.opened[session]; ok {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "channel_id": id})
		return
	}
	if f.opening[session] {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "open_failed"})
		return
	}
	i := slices.IndexFunc(f.Posts, func(q Post) bool { return q.Method == "chat.postMessage" && q.Channel == channel && q.TS == ts })
	if channel != "" && i < 0 {
		f.Mu.Unlock()
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "invalid_origin_link"})
		return
	}
	f.opening[session] = true
	stuck := f.StuckCreate
	f.Mu.Unlock()
	if stuck != nil {
		stuck()
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	delete(f.opening, session)
	f.Next++
	// Each fake has channel IDs of its own, as Slack's are unique, so that threads that a Temporal server keeps from
	// an earlier test never share one.
	id := fmt.Sprintf("CC%s%d", strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, f.URL), f.Next)
	f.Channels[id] = map[string]any{"id": id, "is_channel": true, "name": r.Form.Get("name")}
	f.opened[session] = id
	if i >= 0 {
		origin := f.Posts[i]
		f.Posts = append(f.Posts, Post{Method: "chat.postMessage", Channel: id, User: origin.User, Bot: Human, TS: f.Stamp(), Text: fmt.Sprintf("<https://team.slack.com/archives/%s/p%s|Context> from <#%s>:\n> %s", origin.Channel, strings.ReplaceAll(origin.TS, ".", ""), origin.Channel, origin.Text),
			Blocks: slack.Blocks{BlockSet: []slack.Block{slack.NewContextBlock(originBlock, slack.NewTextBlockObject(slack.MarkdownType, "Context:", false, false))}}})
		f.origins[id] = origin
		f.changed(origin)
	}
	if f.LoseCreate {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true, "channel_id": id})
}

// Archive archives channel. Slack then sends message_changed for the message it was made for, if any.
func (f *Server) Archive(channel string) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	c := maps.Clone(f.channel(channel))
	c["is_archived"] = true
	f.Channels[channel] = c
	if origin, ok := f.origins[channel]; ok {
		f.changed(origin)
	}
}

// changed sends message_changed for p with its text as it was, when the bridge is connected. The caller holds f.Mu.
func (f *Server) changed(p Post) {
	if f.Conn == nil && f.RequestURL == "" {
		return
	}
	m := Message(p, false)
	event := map[string]any{"type": "message", "subtype": "message_changed", "channel": p.Channel, "message": m, "previous_message": m}
	f.Next++
	f.Push(f.Conn, fmt.Sprintf("envelope-%d", f.Next), "events_api", map[string]any{"type": "event_callback", "team_id": "T1", "event": event}, 0)
}

// parsed is the call r to method as a Post, for Fail and Refusal.
func (f *Server) parsed(r *http.Request, method string) Post {
	if err := r.ParseForm(); err != nil {
		f.t.Errorf("parse %s: %v", r.URL.Path, err)
	}
	return Post{Method: method, Channel: r.Form.Get("channel")}
}

// refuses answers a call that Limited, Fail, Refusal or a missing scope refuses. The caller holds f.Mu.
func (f *Server) refuses(w http.ResponseWriter, p Post, scope string) bool {
	if f.Limited != nil && f.Limited(p) {
		TooMany(w)
		return true
	}
	refusal := ""
	switch {
	case f.Fail != nil && f.Fail(p):
		refusal = "internal_error"
	case f.Refusal != nil:
		refusal = f.Refusal(p)
	}
	if refusal == "" && !slices.Contains(f.Scopes, scope) {
		refusal = "missing_scope"
	}
	if refusal != "" {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": false, "error": refusal})
	}
	return refusal != ""
}

// setView answers agents.conversations.setView: the view with the same key takes the new name and blocks.
func (f *Server) setView(w http.ResponseWriter, r *http.Request) {
	p := f.parsed(r, "agents.conversations.setView")
	channel := r.Form.Get("channel_id")
	var blocks slack.Blocks
	if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blocks); err != nil {
		f.t.Errorf("setView blocks: %v", err)
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.refuses(w, p, "code_channels:manage") {
		return
	}
	if f.Views[channel] == nil {
		f.Views[channel] = map[string]View{}
	}
	f.Views[channel][r.Form.Get("view_key")] = View{Name: r.Form.Get("name"), Blocks: blocks}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// setProperties answers agents.conversations.setProperties: the bar takes the new links.
func (f *Server) setProperties(w http.ResponseWriter, r *http.Request) {
	p := f.parsed(r, "agents.conversations.setProperties")
	var props slack.AgentCodeChannelProperties
	if err := json.Unmarshal([]byte(r.Form.Get("code_channel")), &props); err != nil {
		f.t.Errorf("setProperties code_channel: %v", err)
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.refuses(w, p, "code_channels:manage") {
		return
	}
	f.Bars[r.Form.Get("channel_id")] = props.ContextBarItems
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}
