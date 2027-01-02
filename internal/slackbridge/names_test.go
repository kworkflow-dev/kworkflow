package slackbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestAnAgentSeesAPersonByTheirRecord has erin, who has only a record, write in a thread from both of its Slack
// accounts and ask an agent. The agent gets the names of the records of those who wrote there or behind her link. A
// stranger and people whom their record refuses keep their Slack IDs. Gina wrote nothing, and a post of the bridge
// mentions her, so she gets her name too, also in the message of the person who mentions her. The bridge asks once
// about each account that wrote or that a post of its own mentions, and about no other. Without an answer about one of
// them the message waits, and nobody becomes a stranger. It waits too while the bridge may not ask, which the bridge
// logs once.
func TestAnAgentSeesAPersonByTheirRecord(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	_, stopBridge := p.connect()
	// A connected bridge also gets the posts below as events, and asks about their writers while the test counts.
	stopBridge()
	c := p.bridge.Chat()
	account := func(user string) v1alpha1.Account {
		return v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/" + user}
	}
	erin, refused := record("erin", erinsAccount, account("UPHONE")), people.Answer{Refused: "the Person is suspended"}
	p.accounts.Store(&map[v1alpha1.Account]people.Answer{
		erinsAccount: erin, account("UPHONE"): erin, account("UFRANK"): refused, account("UDORA"): refused,
		account("UHANA"): record("hana", account("UHANA")), account("UGINA"): record("gina", account("UGINA")),
	})

	says := func(thread, user, text string) string {
		return p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: thread, User: user, Text: text, Bot: fakeslack.Human})
	}
	const text = "ask <@UPHONE>, <@UHANA>, <@UGINA> or <@UEVE>"
	linked := says("", "UHANA", "the runbook")
	root := says("", "UALICE", "it is red")
	for _, user := range []string{"UERIN", "UPHONE", "UERIN", "UFRANK", "UDORA", "UEVE"} {
		says(root, user, "from "+user)
	}
	place := chat.Place{Service: service, Workspace: "T1", Channel: "CTALK", Thread: root}
	merge := chat.Post{Key: "task/1", Kind: engine.KindDecision, Parts: []chat.Part{lineOf("Merge it?")}, Note: []chat.Piece{{Person: "UPHONE"}, {Text: ", "}, {Person: "UHANA"}, {Text: ", "}, {Person: "UDORA"}, {Text: " and "}, {Person: "UGINA"}, {Text: " approved."}}}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: merge}, nil).Outcome)
	last := says(root, "UERIN", text+" about "+permalink("CTALK", "", linked))

	type request struct {
		Text    string
		Context *engine.MessageContext
	}
	var mu sync.Mutex
	var sent []request
	asked := map[string]int{}
	var admitted func(http.ResponseWriter, *http.Request) bool
	p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
		mu.Lock()
		answer := admitted
		if r.URL.Path == "/v1/admitted" {
			asked[r.Header.Get(inbox.AccountHeader)]++
			mu.Unlock()
			return answer != nil && answer(w, r)
		}
		defer mu.Unlock()
		if !strings.HasSuffix(r.URL.Path, "/messages") {
			return false
		}
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var m request
		_ = json.Unmarshal(body, &m)
		sent = append(sent, m)
		writeJSON(w, map[string]any{"turn": 1, "number": 1})
		return true
	}))
	defer p.broken.Store(nil)
	toAgent := func() chat.Result {
		return c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UERIN", Message: last, Text: text}).Result
	}
	toRun := func() chat.Result {
		return c.MessageRun(t.Context(), chat.RunMessageCall{Place: place, Person: "UERIN", Message: last, Text: text, Run: stubRun, Context: true}).Result
	}
	want := []string{
		"hana person message: the runbook",
		"alice person: it is red",
		"erin person: from UERIN",
		"erin person: from UPHONE",
		"erin person: from UERIN",
		"UFRANK unmapped: from UFRANK",
		"UDORA unmapped: from UDORA",
		"UEVE unmapped: from UEVE",
		"kworkflow decision: Merge it? => erin, hana, <@UDORA> and gina approved.",
	}
	sends := map[string]func() chat.Result{"agent": toAgent, "run": toRun}
	for name, send := range sends {
		sent = nil
		clear(asked)
		p.bridge.known.Clear()
		require.Equal(t, chat.Result{Outcome: chat.Done}, send(), name)
		require.Len(t, sent, 1)
		require.Equal(t, want, brief(sent[0].Context), name)
		require.Equal(t, "ask erin, hana, gina or <@UEVE>", sent[0].Text, name)
		require.Equal(t, map[string]int{"slack:T1/UALICE": 1, "slack:T1/UERIN": 2, "slack:T1/UPHONE": 1, "slack:T1/UFRANK": 1, "slack:T1/UDORA": 1, "slack:T1/UEVE": 1, "slack:T1/UHANA": 1, "slack:T1/UGINA": 1}, asked,
			"one question about each account that wrote or that a post of the bridge mentions, and one before about erin, who acts: "+name)
	}
	// These come after both counts, because a question that the bridge gave up can still reach the server.
	for name, send := range sends {
		for _, silent := range []string{"UFRANK", "UHANA", "UGINA"} {
			mu.Lock()
			sent, admitted = nil, func(w http.ResponseWriter, r *http.Request) bool {
				about := r.Header.Get(inbox.AccountHeader) == "slack:T1/"+silent
				if about {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return about
			}
			mu.Unlock()
			require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, send(), "%s: no answer about %s", name, silent)
			require.Empty(t, sent, "%s: no answer about %s", name, silent)
		}
		mu.Lock()
		sent, admitted = nil, func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(http.StatusForbidden); return true }
		mu.Unlock()
		require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, send(), "a bridge that may not ask: %s", name)
		require.Empty(t, sent)
		mu.Lock()
		admitted = nil
		mu.Unlock()
	}
	require.Equal(t, 1, strings.Count(p.logs.String(), "the inbox doesn't say who a Slack account is"), "the bridge says once that it may not ask")

	mu.Lock()
	sent, admitted = nil, func(_ http.ResponseWriter, r *http.Request) bool { <-r.Context().Done(); return true }
	mu.Unlock()
	// p's own client gives up sooner.
	patient := New(p.fs.web(), &Inbox{URL: p.bridge.inbox.URL, TokenFile: p.token, HTTP: HTTPClient(time.Minute)}, p.bridge.config, p.logger())
	began := time.Now()
	hung := patient.Chat().MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UERIN", Message: last, Text: text})
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, hung.Result, "a server that hangs")
	require.Less(t, time.Since(began), whoWait+writersWait+testutil.Scale(3*time.Second), "a call to the bridge ends in time for the worker to hear of it")
	require.Empty(t, sent)
}

// TestAPostThatMentionsACrowdAsksAboutTwenty has a post of the bridge mention 30 people and the one who wrote, and
// a person and another app mention one more each. The bridge asks the inbox about 20 of the 30 and about the one who
// wrote, so that the post can't use up the writers' time. It doesn't ask about the other two, so that nobody learns
// whose account an ID is.
func TestAPostThatMentionsACrowdAsksAboutTwenty(t *testing.T) {
	var mu sync.Mutex
	asked := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked[r.Header.Get(inbox.AccountHeader)] = true
		mu.Unlock()
		w.Header().Set(httpx.ReasonHeader, inbox.NoRecord)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	b := &apis{inbox: &Inbox{URL: srv.URL, TokenFile: tokenFile(t), HTTP: srv.Client()}, logger: slog.New(slog.DiscardHandler)}
	b.me.Store(&slack.AuthTestResponse{BotID: "BME", UserID: "UME", URL: "https://example.slack.com/"})
	crowd := []string{"<@UAWRITER>"}
	for i := range 30 {
		crowd = append(crowd, fmt.Sprintf("<@UC%02d>", i))
	}
	thread := []slack.Message{{Timestamp: "1.0", BotID: "BME", Text: strings.Join(crowd, " ")}, {Timestamp: "1.1", ThreadTimestamp: "1.0", BotID: "BOTHER", Text: "<@UBBB>"}}
	msg := slack.Msg{Timestamp: "2.0", ThreadTimestamp: "1.0", User: "UAWRITER", Text: "hi <@UAAA>"}
	_, known, _, err := b.around(t.Context(), "T1", spot{channel: "C1", ts: "1.0"}, msg, thread, nil, aimed{})
	require.NoError(t, err)
	require.Len(t, known, maxMentions+1)
	require.Len(t, asked, maxMentions+1)
	require.True(t, asked["slack:T1/UAWRITER"])
	require.True(t, asked["slack:T1/UC00"], "the first by ID")
	require.True(t, asked["slack:T1/UC19"], "the writer, whom the post mentions too, takes nobody's place")
	require.False(t, asked["slack:T1/UC25"])
	require.False(t, asked["slack:T1/UBBB"], "another app can repeat what a person wrote")
	require.False(t, asked["slack:T1/UAAA"], "a person's own mention asks nobody, so nobody learns whose account an ID is")
}
