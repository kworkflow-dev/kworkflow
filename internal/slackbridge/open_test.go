package slackbridge

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const title = "Fix the flaky build"

// opening is a bridge whose app may open code channels, and the first message of a thread in C1.
func opening(t *testing.T) (*traced, *Chat, chat.Place) {
	e, c, place := chatting(t)
	e.slack.Scopes = append(slices.Clone(e.slack.Scopes), "code_channels:manage", "channels:read")
	return e, c, place
}

func (e *traced) creates() int {
	e.slack.Mu.Lock()
	defer e.slack.Mu.Unlock()
	return e.slack.Methods["agents.conversations.create"]
}

func openedAt(channel string) chat.Opened {
	return chat.Opened{Outcome: chat.Done, Place: chat.Place{Service: service, Workspace: "T1", Channel: channel, Thread: channel}}
}

// TestAnOpenNeedsItsOrigin calls Slack for no home without a message, for no call without a title, and for no home
// in a channel that the config doesn't serve.
func TestAnOpenNeedsItsOrigin(t *testing.T) {
	e, c, place := opening(t)
	for name, call := range map[string]chat.OpenCall{
		"a channel":       {Home: chat.Place{Service: service, Workspace: "T1", Channel: "C1"}, Run: "r1", Title: title},
		"a whole channel": {Home: chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}, Run: "r1", Title: title},
		"no title":        {Home: place, Run: "r1"},
		"no run":          {Home: place, Title: title},
	} {
		require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}, c.OpenChannel(t.Context(), call).Result, name)
	}
	elsewhere := e.slack.Add(fakeslack.Post{Channel: "C7", User: "UALICE", Text: "hello", Bot: fakeslack.Human})
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, c.OpenChannel(t.Context(), chat.OpenCall{Home: chat.Place{Service: service, Workspace: "T1", Channel: "C7", Thread: elsewhere}, Run: "r1", Title: title}).Result,
		"a channel that the config doesn't serve")
	e.slack.Mu.Lock()
	require.Zero(t, e.slack.Methods["conversations.info"]+e.slack.Methods["agents.conversations.create"])
	e.slack.Mu.Unlock()
	require.Contains(t, e.logs.String(), "no code channel")
}

// TestAHomeThatGetsNoChannel opens a channel only from a public channel of this workspace alone. A channel that Slack
// doesn't call a channel gets none. The channel is the same for the same run, whatever its title.
func TestAHomeThatGetsNoChannel(t *testing.T) {
	e, c, place := opening(t)
	for _, flags := range []map[string]any{
		{"id": "C1"},
		{"id": "C1", "is_channel": true, "is_private": true},
		{"id": "C1", "is_channel": true, "is_im": true},
		{"id": "C1", "is_channel": true, "is_mpim": true},
		{"id": "C1", "is_channel": true, "is_archived": true},
		{"id": "C1", "is_channel": true, "is_shared": true},
		{"id": "C1", "is_channel": true, "is_ext_shared": true},
		{"id": "C1", "is_channel": true, "is_pending_ext_shared": true},
		{"id": "C1", "is_channel": true, "is_org_shared": true},
	} {
		e.slack.Mu.Lock()
		e.slack.Channels["C1"] = flags
		e.slack.Mu.Unlock()
		require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, c.OpenChannel(t.Context(), chat.OpenCall{Home: place, Run: "r1", Title: title}).Result, flags)
	}
	require.Zero(t, e.creates())
	require.NotContains(t, e.logs.String(), title)

	e.slack.Mu.Lock()
	delete(e.slack.Channels, "C1")
	e.slack.Mu.Unlock()
	opened := c.OpenChannel(t.Context(), chat.OpenCall{Home: place, Run: "r1", Title: title})
	require.Equal(t, openedAt(opened.Place.Channel), opened)
	require.Equal(t, opened, c.OpenChannel(t.Context(), chat.OpenCall{Home: place, Run: "r1", Title: "Another name"}))
	require.NotEqual(t, opened.Place, c.OpenChannel(t.Context(), chat.OpenCall{Home: place, Run: "r2", Title: title}).Place)

	// Slack's copy of the message, which the channel begins with, is nobody's message.
	copies := e.slack.Sent(func(p fakeslack.Post) bool { return p.Channel == opened.Place.Channel })
	require.Len(t, copies, 1)
	require.True(t, originCopy(slack.Msg{Blocks: copies[0].Blocks}))
}

// TestAnOpenWhoseAnswerGotLost tries again after Slack made the channel and lost its answer, and gets that channel.
// A channel that was archived since comes back too. The run's first post there finds out.
func TestAnOpenWhoseAnswerGotLost(t *testing.T) {
	e, c, place := opening(t)
	call := chat.OpenCall{Home: place, Run: "r1", Title: title}
	e.slack.LoseCreate = true
	require.Equal(t, chat.Later, c.OpenChannel(t.Context(), call).Outcome)
	e.slack.LoseCreate = false
	opened := c.OpenChannel(t.Context(), call)
	require.Equal(t, chat.Done, opened.Outcome)
	require.Len(t, e.slack.Sent(func(p fakeslack.Post) bool { return p.Channel == opened.Place.Channel }), 1, "one channel")

	e.slack.Archive(opened.Place.Channel)
	require.Equal(t, opened, c.OpenChannel(t.Context(), call))
	there := opened.Place
	there.Home = chat.Home{Channel: place.Channel, Message: place.Thread}
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, c.Post(t.Context(), chat.PostCall{Place: there, Post: chat.Post{Key: "a", Parts: []chat.Part{lineOf("Hi")}}}, nil).Result)
	require.Contains(t, e.logs.String(), "is_archived")
}

// TestTwoOpensAtOnce ends with one channel. Slack answers open_failed to the second call while it makes the channel
// for the first, and the second gets the channel when it tries again.
func TestTwoOpensAtOnce(t *testing.T) {
	e, c, place := opening(t)
	call := chat.OpenCall{Home: place, Run: "r1", Title: title}
	first, making, release := make(chan chat.Opened, 1), make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	e.slack.Mu.Lock()
	e.slack.StuckCreate = func() {
		close(making)
		<-release
	}
	e.slack.Mu.Unlock()
	go func() { first <- c.OpenChannel(t.Context(), call) }()
	select {
	case <-making:
	case <-time.After(testutil.Scale(10 * time.Second)):
		t.Fatal("the first call didn't reach Slack")
	}
	e.slack.Mu.Lock()
	e.slack.StuckCreate = nil
	e.slack.Mu.Unlock()
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, c.OpenChannel(t.Context(), call).Result)
	once.Do(func() { close(release) })
	var opened chat.Opened
	select {
	case opened = <-first:
	case <-time.After(testutil.Scale(10 * time.Second)):
		t.Fatal("the first call didn't end")
	}
	require.Equal(t, openedAt(opened.Place.Channel), opened)
	require.Equal(t, opened, c.OpenChannel(t.Context(), call))
}

// TestWhatSlackRefusesAnOpen has Slack refuse a code channel. A refusal that lasts until someone changes Slack is
// Refused, and counts as denied. An answer that Slack couldn't give, or an error the bridge doesn't know, is Later.
func TestWhatSlackRefusesAnOpen(t *testing.T) {
	e, c, place := opening(t)
	call := chat.OpenCall{Home: place, Run: "r1", Title: title}
	refuse := func(method, code string) {
		e.slack.Mu.Lock()
		e.slack.Refusal = func(p fakeslack.Post) string { return map[bool]string{true: code}[p.Method == method] }
		e.slack.Mu.Unlock()
	}
	for _, code := range []string{"feature_disabled", "user_not_enabled", "restricted_action", "missing_scope", "no_permission",
		"origin_channel_externally_shared", "origin_channel_is_file_channel", "invalid_origin_link"} {
		refuse("agents.conversations.create", code)
		require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, c.OpenChannel(t.Context(), call).Result, code)
		outcome, _ := labelsOf(slack.SlackErrorResponse{Err: code})
		require.Equal(t, denied, outcome, code)
	}
	for code, want := range map[string]chat.Result{
		"open_failed":    {Outcome: chat.Later, Reason: chat.Unavailable},
		"invite_failed":  {Outcome: chat.Later, Reason: chat.Unavailable},
		"internal_error": {Outcome: chat.Later, Reason: chat.Unavailable},
		"not_a_code_yet": {Outcome: chat.Later, Reason: chat.Other},
	} {
		refuse("agents.conversations.create", code)
		require.Equal(t, want, c.OpenChannel(t.Context(), call).Result, code)
	}
	refuse("conversations.info", "missing_scope")
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, c.OpenChannel(t.Context(), call).Result, "no permission to look at home")
	refuse("conversations.info", "internal_error")
	require.Equal(t, chat.Later, c.OpenChannel(t.Context(), call).Outcome)
	e.slack.Mu.Lock()
	e.slack.Refusal = nil
	e.slack.Limited = func(p fakeslack.Post) bool { return p.Method == "conversations.info" }
	e.slack.Mu.Unlock()
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: 1e9}, c.OpenChannel(t.Context(), call).Result)
	require.Equal(t, 12, e.creates(), "each refusal of a create came from Slack")
	require.Contains(t, e.logs.String(), `"error":"missing_scope"`, "the log says which scope a run lacked, as docs/operations.md promises")
	require.NotContains(t, e.logs.String(), title)
}

// TestAnAnswerWithoutAChannel takes an ok answer of Slack that names no channel as one that Slack didn't give, so the
// opener tries again.
func TestAnAnswerWithoutAChannel(t *testing.T) {
	for name, tt := range map[string]struct{ method, body string }{
		"home without a channel":  {"conversations.info", `{"ok":true,"channel":null}`},
		"home with an empty one":  {"conversations.info", `{"ok":true,"channel":{}}`},
		"a channel without an ID": {"agents.conversations.create", `{"ok":true}`},
	} {
		t.Run(name, func(t *testing.T) {
			e, c, place := opening(t)
			e.slack.Mu.Lock()
			e.slack.Broken = func(method string, w http.ResponseWriter, _ *http.Request) bool {
				if method != tt.method {
					return false
				}
				writeJSON(w, json.RawMessage(tt.body))
				return true
			}
			e.slack.Mu.Unlock()
			require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, c.OpenChannel(t.Context(), chat.OpenCall{Home: place, Run: "r1", Title: title}).Result)
		})
	}
}

// TestAChannelsNameIsCut to 200 characters, whatever the run's title.
func TestAChannelsNameIsCut(t *testing.T) {
	e, c, place := opening(t)
	long := strings.Repeat("ä", 250)
	opened := c.OpenChannel(t.Context(), chat.OpenCall{Home: place, Run: "r1", Title: long})
	require.Equal(t, chat.Done, opened.Outcome)
	e.slack.Mu.Lock()
	name, _ := e.slack.Channels[opened.Place.Channel]["name"].(string)
	e.slack.Mu.Unlock()
	require.Equal(t, strings.Repeat("ä", maxChannelName), name)
}
