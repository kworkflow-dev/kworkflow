package slackbridge

import (
	"bytes"
	"encoding/json"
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
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestAnAgentSeesAPersonByTheirRecord has erin, who has only a record, write in a thread from both of its Slack
// accounts and ask an agent. The agent gets the names of the records of those who wrote there or behind her link. A
// stranger and people whom their record refuses keep their Slack IDs, and so does gina, whom only mentions name. The
// bridge asks once about each account that wrote, and about no other. Without an answer about one of them the message
// waits, and nobody becomes a stranger. A bridge that may not ask sends the message without the names, and logs that
// once, though the first refusal is about alice, whom slack.people names.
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
		"kworkflow decision: Merge it? => erin, hana, dora and <@UGINA> approved.",
	}
	for name, send := range map[string]func() chat.Result{"agent": toAgent, "run": toRun} {
		sent = nil
		clear(asked)
		p.bridge.known.Clear()
		require.Equal(t, chat.Result{Outcome: chat.Done}, send(), name)
		require.Len(t, sent, 1)
		require.Equal(t, want, brief(sent[0].Context), name)
		require.Equal(t, "ask erin, hana, <@UGINA> or <@UEVE>", sent[0].Text, name)
		require.Equal(t, map[string]int{"slack:T1/UALICE": 1, "slack:T1/UERIN": 2, "slack:T1/UPHONE": 1, "slack:T1/UFRANK": 1, "slack:T1/UDORA": 1, "slack:T1/UEVE": 1, "slack:T1/UHANA": 1}, asked,
			"one question about each account that wrote, and one before about erin, who acts")

		for _, silent := range []string{"UFRANK", "UHANA"} {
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
		warnings := func() int { return strings.Count(p.logs.String(), "the inbox doesn't say whether it takes a writer") }
		before := warnings()
		sent, admitted = nil, func(w http.ResponseWriter, r *http.Request) bool {
			for r.Header.Get(inbox.AccountHeader) != "slack:T1/UALICE" && warnings() == before && r.Context().Err() == nil {
				time.Sleep(time.Millisecond)
			}
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		mu.Unlock()
		require.Equal(t, chat.Result{Outcome: chat.Done}, send(), "a bridge that may not ask still sends: %s", name)
		require.Equal(t, []string{"UHANA unmapped message: the runbook", "alice person: it is red"}, brief(sent[0].Context)[:2])
		mu.Lock()
		admitted = nil
		mu.Unlock()
	}
	require.Equal(t, 1, strings.Count(p.logs.String(), "the inbox doesn't say who a Slack account is"), "the bridge says once that it may not ask")

	mu.Lock()
	sent, admitted = nil, func(_ http.ResponseWriter, r *http.Request) bool { <-r.Context().Done(); return true }
	mu.Unlock()
	// p's own client gives up sooner.
	patient := New(p.fs.web(), &Inbox{URL: p.bridge.inbox.URL, TokenFile: p.token, HTTP: HTTPClient(time.Minute)}, p.bridge.config, time.Second, p.logger())
	began := time.Now()
	hung := patient.Chat().MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UERIN", Message: last, Text: text})
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, hung.Result, "a server that hangs")
	require.Less(t, time.Since(began), whoWait+writersWait+testutil.Scale(3*time.Second), "a call to the bridge ends in time for the worker to hear of it")
	require.Empty(t, sent)
}
