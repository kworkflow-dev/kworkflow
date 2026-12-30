package slackbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// TestAnAgentSeesAPersonByTheirRecord has erin, who has only a record, write in a thread from both of its Slack
// accounts and ask an agent. The agent gets the record's name wherever it would get a name from slack.people, and the
// thread behind her link. A stranger and people whom their record refuses keep their Slack IDs, dora's entry in
// slack.people included. The bridge asks about each account in the thread once. Without an answer from the server the message waits,
// and nobody becomes a stranger. A bridge that may not ask sends the message without her name, and logs that once.
func TestAnAgentSeesAPersonByTheirRecord(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	_, stopBridge := p.connect()
	defer stopBridge()
	c := p.bridge.Chat()
	account := func(user string) v1alpha1.Account {
		return v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/" + user}
	}
	erin, refused := record("erin", erinsAccount, account("UPHONE")), people.Answer{Refused: "the Person is suspended"}
	p.accounts.Store(&map[v1alpha1.Account]people.Answer{erinsAccount: erin, account("UPHONE"): erin, account("UFRANK"): refused, account("UDORA"): refused})

	says := func(thread, user, text string) string {
		return p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: thread, User: user, Text: text, Bot: fakeslack.Human})
	}
	linked := says("", "UERIN", "the runbook")
	root := says("", "UALICE", "it is red")
	for _, user := range []string{"UERIN", "UPHONE", "UERIN", "UFRANK", "UDORA", "UEVE"} {
		says(root, user, "from "+user)
	}
	place := chat.Place{Service: service, Workspace: "T1", Channel: "CTALK", Thread: root}
	merge := chat.Post{Key: "task/1", Kind: engine.KindDecision, Parts: []chat.Part{lineOf("Merge it?")}, Note: []chat.Piece{{Person: "UPHONE"}, {Text: " approved."}}}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: merge}, nil).Outcome)
	last := says(root, "UERIN", "ask <@UPHONE> or <@UEVE> about "+permalink("CTALK", "", linked))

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
	const text = "ask <@UPHONE> or <@UEVE>"
	toAgent := func(ctx context.Context) chat.Result {
		return c.MessageAgent(ctx, chat.AgentMessageCall{Place: place, Person: "UERIN", Message: last, Text: text}).Result
	}
	toRun := func(ctx context.Context) chat.Result {
		return c.MessageRun(ctx, chat.RunMessageCall{Place: place, Person: "UERIN", Message: last, Text: text, Run: stubRun, Context: true}).Result
	}
	want := []string{
		"erin person message: the runbook",
		"alice person: it is red",
		"erin person: from UERIN",
		"erin person: from UPHONE",
		"erin person: from UERIN",
		"UFRANK unmapped: from UFRANK",
		"UDORA unmapped: from UDORA",
		"UEVE unmapped: from UEVE",
		"kworkflow decision: Merge it? => erin approved.",
	}
	for name, send := range map[string]func(context.Context) chat.Result{"agent": toAgent, "run": toRun} {
		sent = nil
		clear(asked)
		p.bridge.known.Clear()
		require.Equal(t, chat.Result{Outcome: chat.Done}, send(t.Context()), name)
		require.Len(t, sent, 1)
		require.Equal(t, want, brief(sent[0].Context), name)
		require.Equal(t, "ask erin or <@UEVE>", sent[0].Text, name)
		require.Equal(t, map[string]int{"slack:T1/UALICE": 1, "slack:T1/UERIN": 2, "slack:T1/UPHONE": 2, "slack:T1/UFRANK": 1, "slack:T1/UDORA": 1, "slack:T1/UEVE": 2}, asked,
			"one question about each account in the thread, one before about erin, who acts, and one about each whom she mentions")

		for status, answer := range map[string]func(http.ResponseWriter, *http.Request) bool{
			"a server that is away": func(w http.ResponseWriter, _ *http.Request) bool {
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			},
			"a server that hangs": func(_ http.ResponseWriter, r *http.Request) bool { <-r.Context().Done(); return true },
		} {
			mu.Lock()
			sent, admitted = nil, answer
			mu.Unlock()
			ctx, cancel := context.WithTimeout(t.Context(), 3*whoWait/2)
			began := time.Now()
			require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, send(ctx), "%s: %s", name, status)
			require.Less(t, time.Since(began), 3*whoWait)
			cancel()
			require.Empty(t, sent, fmt.Sprintf("%s: %s", name, status))
		}
		mu.Lock()
		sent, admitted = nil, func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(http.StatusForbidden); return true }
		mu.Unlock()
		require.Equal(t, chat.Result{Outcome: chat.Done}, send(t.Context()), "a bridge that may not ask still sends: %s", name)
		require.Equal(t, []string{"UERIN unmapped message: the runbook", "alice person: it is red"}, brief(sent[0].Context)[:2])
		mu.Lock()
		admitted = nil
		mu.Unlock()
	}
	require.Equal(t, 1, strings.Count(p.logs.String(), "the inbox doesn't say who a Slack account is"), "the bridge says once that it may not ask")
}
