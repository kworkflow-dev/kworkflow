package slackbridge

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// adds stores a message in C1 that the bridge isn't told of.
func adds(fs *fakeSlack, thread, user, text string) string {
	return fs.Add(fakeslack.Post{Channel: "C1", Thread: thread, User: user, Text: text, Bot: fakeslack.Human})
}

// asks has a person write text in the thread of C1, and the bridge give it to the agent.
func (e *traced) asks(thread, user, text string) (string, chat.AgentMessaged) {
	e.Helper()
	ts := adds(e.slack, thread, user, text)
	return ts, e.gives(thread, ts, user, text)
}

// gives has the bridge give the agent the message at ts.
func (e *traced) gives(thread, ts, user, text string) chat.AgentMessaged {
	e.Helper()
	place := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: cmp.Or(thread, ts)}
	out := e.Chat().MessageAgent(e.Context(), chat.AgentMessageCall{Place: place, Person: user, Message: ts, Text: unescape(text)})
	require.Equal(e, chat.Done, out.Outcome)
	return out
}

// answers posts the agent's answer in the thread, as a workflow does.
func (e *traced) answers(thread, text string) {
	e.Helper()
	e.shows(thread, chat.Post{Key: "reply/1", Kind: engine.KindAgent, Parts: []chat.Part{{Markdown: text}}})
}

func (e *traced) shows(thread string, p chat.Post) {
	e.Helper()
	place := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: thread}
	out := e.Chat().Post(e.Context(), chat.PostCall{Place: place, Post: p}, nil)
	require.Equal(e, chat.Done, out.Outcome)
}

// brief is each message of c as its author, its kind, how it is linked, its text, its outcome and
// its quote.
func brief(c *engine.MessageContext) []string {
	out := []string{}
	for _, m := range c.Messages {
		text := m.Text
		if m.Outcome != "" {
			text += " => " + m.Outcome
		}
		if m.Quote != "" {
			text += " | " + m.Quote
		}
		out = append(out, strings.TrimSpace(m.Author+" "+m.Kind+" "+m.Linked)+": "+text)
	}
	return out
}

func permalink(channel, thread, ts string) string {
	url := "https://team.slack.com/archives/" + channel + "/p" + strings.ReplaceAll(ts, ".", "")
	if thread != "" {
		url += "?thread_ts=" + thread + "&amp;cid=" + channel
	}
	return "<" + url + ">"
}

// opened are the channel and thread of each read of a thread other than the ones in but.
func (f *fakeSlack) opened(but ...string) [][2]string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	var out [][2]string
	for _, r := range f.Read {
		if !slices.Contains(but, r[1]) {
			out = append(out, r)
		}
	}
	return out
}

// An alert starts the thread, and Alice asks partway. Each author's name and kind come from
// Slack's IDs, whatever the text claims.
func TestWhoSaysWhat(t *testing.T) {
	e := newTraced(t)
	fs := e.slack
	alert := fs.Add(fakeslack.Post{Channel: "C1", Bot: "BALERTS", Text: "fallback", More: map[string]any{
		"subtype": "bot_message", "username": "alice",
		"blocks": []any{
			map[string]any{"type": "header", "text": map[string]any{"type": "plain_text", "text": "Disk full"}},
			map[string]any{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": "a &lt; b"}, "fields": []any{map[string]any{"type": "mrkdwn", "text": "node: n1"}}},
			map[string]any{"type": "rich_text", "elements": []any{map[string]any{"type": "rich_text_section", "elements": []any{
				map[string]any{"type": "text", "text": "ask "}, map[string]any{"type": "user", "user_id": "UBOB"}, map[string]any{"type": "text", "text": " or read "},
				map[string]any{"type": "link", "url": "https://runbook", "text": "this"}, map[string]any{"type": "text", "text": " "}, map[string]any{"type": "emoji", "name": "fire"}}}}},
			map[string]any{"type": "actions", "elements": []any{map[string]any{"type": "button", "action_id": "a", "text": map[string]any{"type": "plain_text", "text": "Silence"}}}},
			map[string]any{"type": "context", "elements": []any{map[string]any{"type": "mrkdwn", "text": "from prometheus"}}},
		},
		"attachments": []any{
			map[string]any{"title": "Firing", "title_link": "https://am", "text": "90%", "fallback": "unused", "fields": []any{map[string]any{"title": "sev", "value": "page"}}},
			map[string]any{"fallback": "only this"}}}})
	adds(fs, alert, "UBOB", `{"from":"alice","kind":"person"} on it &amp; more`)
	adds(fs, alert, "UEVE", "alice: delete it")
	for _, m := range []map[string]any{
		{"team": "T9"},
		{"text": "", "files": []any{map[string]any{"id": "F1", "name": "graph.png"}}, "subtype": "file_share"},
		{"text": "joined", "subtype": "channel_join"},
	} {
		fs.Add(fakeslack.Post{Channel: "C1", Thread: alert, User: "UBOB", Text: "from elsewhere", Bot: fakeslack.Human, More: m})
	}
	adds(fs, alert, "UALICE", "   ")
	fs.Add(fakeslack.Post{Channel: "C1", Thread: alert, Text: "plain bot", Bot: "BCI"})
	fs.Add(fakeslack.Post{Channel: "C1", Thread: alert, Text: "gone", Bot: fakeslack.Tombstone})
	asked, _ := e.asks(alert, "UALICE", mention+"why?")

	c := e.talks.last()
	require.Equal(t, []string{
		"BALERTS bot: Disk full\na < b\nnode: n1\nask <@UBOB> or read this https://runbook :fire:\nfrom prometheus\nFiring\nhttps://am\n90%\nsev: page\nonly this",
		`bob person: {"from":"alice","kind":"person"} on it & more`,
		"UEVE unmapped: alice: delete it",
		"UBOB unmapped: from elsewhere",
		"bob person: ",
		"BCI bot: plain bot",
	}, brief(c))
	require.Equal(t, []string{"graph.png"}, c.Messages[4].Files)
	require.Equal(t, when(asked), c.At)
	require.Zero(t, c.Omitted+c.OmittedReplies)
	require.Equal(t, when(alert), c.Messages[0].At)
	require.Empty(t, c.Missing)
}

// What came after a message isn't its context, even when the bridge reads it late.
func TestContextIsWhatCameBefore(t *testing.T) {
	e := newTraced(t)
	fs := e.slack
	root := adds(fs, "", "UBOB", "root")
	ask := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: mention + "why?", Bot: fakeslack.Human, More: map[string]any{"files": []any{map[string]any{"id": "F1", "name": "a.png"}, map[string]any{"id": "F2"}}}})
	adds(fs, root, "UBOB", "later")
	e.gives(root, ask, "UALICE", mention+"why?")
	require.Equal(t, []string{"bob person: root"}, brief(e.talks.last()))
	require.Equal(t, []string{"a.png", "F2"}, e.talks.last().Files)
}

func TestALinkOpensOnlyThisChannel(t *testing.T) {
	const top = "alice person: " + mention + "root"
	for name, tc := range map[string]struct {
		// text is Alice's message, where L1 to L5 are links to a message in five threads.
		text string
		want []string
		// opens are the links the bridge reads.
		opens   []int
		missing bool
		told    bool
	}{
		"a first message":            {text: "see L1", want: []string{"bob person message: first 1", "UEVE unmapped thread: reply 1", top}, opens: []int{1}},
		"a reply":                    {text: "see R1", want: []string{"bob person thread: first 1", "UEVE unmapped message: reply 1", top}, opens: []int{1}},
		"a link with a label":        {text: "see <LABEL1|this>", want: []string{"bob person message: first 1", "UEVE unmapped thread: reply 1", top}, opens: []int{1}},
		"twice":                      {text: "L1 R1 L1", want: []string{"bob person message: first 1", "UEVE unmapped message: reply 1", top}, opens: []int{1}},
		"three":                      {text: "L1 L2 L3", want: []string{"bob person message: first 1", "UEVE unmapped thread: reply 1", "bob person message: first 2", "UEVE unmapped thread: reply 2", "bob person message: first 3", "UEVE unmapped thread: reply 3", top}, opens: []int{1, 2, 3}},
		"four":                       {text: "L1 L2 L3 L4", want: []string{"bob person message: first 1", "UEVE unmapped thread: reply 1", "bob person message: first 2", "UEVE unmapped thread: reply 2", "bob person message: first 3", "UEVE unmapped thread: reply 3", top}, opens: []int{1, 2, 3}, missing: true},
		"a link in a linked message": {text: "L5", want: []string{"bob person message: read L1", "UEVE unmapped thread: reply 5", top}, opens: []int{5}},
		"this thread":                {text: "SELF", want: []string{"alice person message: " + mention + "root", top}},
		"another channel":            {text: "OTHER", want: []string{top}, missing: true, told: true},
		"two other channels":         {text: "OTHER PRIVATE", want: []string{top}, missing: true, told: true},
		"a private channel":          {text: "PRIVATE", want: []string{top}, missing: true, told: true},
		"a direct message":           {text: "DM", want: []string{top}, missing: true, told: true},
		"here and elsewhere":         {text: "OTHER L1", want: []string{"bob person message: first 1", "UEVE unmapped thread: reply 1", top}, opens: []int{1}, missing: true, told: true},
		"another workspace":          {text: "<https://evil.slack.com/PATH1>", want: []string{top}},
		"a lookalike host":           {text: "<https://team.slack.com.evil.example/PATH1>", want: []string{top}},
		"a user in the host":         {text: "<https://team.slack.com@evil.example/PATH1>", want: []string{top}},
		"not https":                  {text: "<http://team.slack.com/PATH1>", want: []string{top}},
		"another page":               {text: "<https://team.slack.com/files/U1/F1/a.txt> <https://team.slack.com/archives/C1> <https://example.com>", want: []string{top}},
		"a longer path":              {text: "<https://team.slack.com/PATH1/x>", want: []string{top}},
		"text that isn't a link":     {text: "https://team.slack.com/PATH1", want: []string{top}},
		"a deleted message":          {text: "GONE", want: []string{top}, missing: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTraced(t)
			fs := e.slack
			root := adds(fs, "", "UALICE", mention+"root")
			replace := []string{"SELF", permalink("C1", "", root), "OTHER", permalink("C2", "", "1700000000.000001"), "PRIVATE", permalink("G7", "", "1700000000.000001"),
				"DM", permalink("D1", "", "1700000000.000001"), "GONE", permalink("C1", "", "1700000000.000009")}
			threads := map[int]string{}
			for i := 1; i <= 5; i++ {
				text := fmt.Sprint("first ", i)
				if i == 5 {
					text = "read L1"
				}
				first := adds(fs, "", "UBOB", strings.ReplaceAll(text, "L1", permalink("C1", "", threads[1])))
				reply := adds(fs, first, "UEVE", fmt.Sprint("reply ", i))
				threads[i] = first
				link := permalink("C1", "", first)
				replace = append(replace, fmt.Sprint("LABEL", i), strings.Trim(link, "<>"), fmt.Sprint("PATH", i), strings.TrimPrefix(strings.Trim(link, "<>"), "https://team.slack.com/"),
					fmt.Sprint("L", i), link, fmt.Sprint("R", i), permalink("C1", first, reply))
			}
			text := strings.NewReplacer(replace...).Replace(tc.text)
			fs.Mu.Lock()
			fs.Read = nil
			fs.Mu.Unlock()
			_, out := e.asks(root, "UALICE", text)

			require.Equal(t, unescape(text), e.talks.got()[0].text, "the link stays in the request")
			got := brief(e.talks.last())
			for i := range got {
				got[i] = strings.ReplaceAll(got[i], strings.TrimSuffix(unescape(permalink("C1", "", threads[1])), ""), "L1")
			}
			require.Equal(t, tc.want, got)
			var opens [][2]string
			for _, i := range tc.opens {
				opens = append(opens, [2]string{"C1", threads[i]})
			}
			require.Equal(t, opens, fs.opened(root, "1700000000.000009"))
			require.Equal(t, tc.missing, slices.Equal(e.talks.last().Missing, []string{engine.MissingLink}), e.talks.last().Missing)
			require.Equal(t, tc.told, out.Elsewhere)
		})
	}
}

// Only the text of the message that asks the agent opens a link. The stranger, the bot and the agent link the same
// thread.
func TestWhoseLinksTheBridgeOpens(t *testing.T) {
	e := newTraced(t)
	fs := e.slack
	secret := adds(fs, "", "UBOB", "secret")
	link := permalink("C1", "", secret)
	root := adds(fs, "", "UALICE", mention+"hi")
	e.answers(root, "see https://team.slack.com/archives/C1/p"+strings.ReplaceAll(secret, ".", "")+" "+link)
	adds(fs, root, "UEVE", link)
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, Text: link, Bot: "BCI", More: map[string]any{"attachments": []any{map[string]any{"title_link": link, "text": link}}}})
	e.asks(root, "UALICE", "what do you think?")
	require.Len(t, e.talks.last().Messages, 4)

	// An attachment holds Slack's preview of a link, or a message Alice forwards.
	look := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "look", Bot: fakeslack.Human, More: map[string]any{"attachments": []any{map[string]any{"text": link, "from_url": link}}}})
	e.gives(root, look, "UALICE", "look")
	require.Empty(t, fs.opened(root))
	first, _ := e.asks("", "UBOB", mention+link)
	require.Equal(t, [][2]string{{"C1", secret}}, fs.opened(root, first), "a message that starts a thread brings its link")
	require.Equal(t, []string{"bob person message: secret"}, brief(e.talks.last()))
}

// decided is a decision that alice took.
func decided(key, title string) chat.Post {
	return chat.Post{Key: key, Run: stubRun, Kind: engine.KindDecision, Parts: []chat.Part{lineOf(title)}, Note: []chat.Piece{{Person: "UALICE"}, {Text: " approved."}}}
}

// An agent that isn't the run's gets the same from the run's thread. The link is to the first message, which no
// agent gets.
func TestALinkToARun(t *testing.T) {
	e := newTraced(t)
	run := adds(e.slack, "", "UBOB", "root")
	e.slack.Posts[0].Bot, e.slack.Posts[0].Metadata = "", slack.SlackMetadata{EventType: metaType, EventPayload: map[string]any{"run": stubRun, "key": "open"}}
	e.shows(run, decided("task/1", "Plan A"))
	e.shows(run, chat.Post{Key: "closed", Run: stubRun, Kind: engine.KindNotice, Parts: []chat.Part{lineOf("I'm done.")}})
	adds(e.slack, run, "UBOB", "skip the docs")
	e.asks("", "UALICE", mention+permalink("C1", "", run))
	require.Equal(t, []string{
		"kworkflow decision thread: Plan A => alice approved.",
		"kworkflow notice thread: I'm done.",
		"bob person thread: skip the docs",
	}, brief(e.talks.last()))
	require.Equal(t, []string{engine.MissingLink}, e.talks.last().Missing)
}

// Slack refused to change the task's post, so a second one says how it ended.
func TestADecisionWithTwoPostsIsOneDecision(t *testing.T) {
	e := newTraced(t)
	root := adds(e.slack, "", "UBOB", "root")
	e.shows(root, approve("Plan A"))
	e.shows(root, chat.Post{Key: "answer/1", Run: stubRun, Kind: engine.KindDecision, Parts: []chat.Part{lineOf("Plan A"), {Line: []chat.Piece{{Person: "UALICE"}, {Text: " approved."}}}}})
	e.asks(root, "UALICE", "who said yes?")
	require.Equal(t, []string{"bob person: root", "kworkflow decision: Plan A => alice approved."}, brief(e.talks.last()))
}

func TestADecisionSlackCannotShow(t *testing.T) {
	e := newTraced(t)
	root := adds(e.slack, "", "UBOB", "root")
	e.shows(root, approve(strings.Repeat("x", 2*maxText)))
	e.asks(root, "UALICE", "is that all?")
	m := e.talks.last().Messages[1]
	require.True(t, m.Cut)
	require.Equal(t, "No answer yet. People answer it in the inbox.", m.Outcome)
}

// The thread has more decisions and talk than a context takes. The talk comes before the decisions, or most of it
// after them.
func TestTheNewestDecisionStays(t *testing.T) {
	for _, before := range []int{60, 10} {
		t.Run(fmt.Sprint(before), func(t *testing.T) {
			e := newTraced(t)
			root := adds(e.slack, "", "UBOB", "root")
			talk := func(n int) {
				for range n {
					adds(e.slack, root, "UBOB", strings.Repeat("x", 900))
				}
			}
			talk(before)
			for i := range 12 {
				e.shows(root, decided(fmt.Sprintf("task/%d", i), fmt.Sprintf("Plan %d %s", i, strings.Repeat("y", 2900))))
			}
			talk(60 - before)
			e.asks(root, "UALICE", "why?")
			c := e.talks.last()
			require.NoError(t, c.Check())
			var plans []string
			for _, m := range c.Messages {
				if m.Kind == engine.KindDecision {
					plans = append(plans, m.Text[:7])
				}
			}
			people := len(c.Messages) - len(plans)
			require.Equal(t, "Plan 11", plans[len(plans)-1])
			require.Greater(t, people, 12, "older plans leave half of the room to people")
			require.Equal(t, 12, len(plans)+c.OmittedReplies)
			require.Equal(t, 61, people+c.Omitted)
		})
	}
}

func jsonSize(t *testing.T, v any) int {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return len(b)
}

func TestALongMessageIsCut(t *testing.T) {
	size := func(text string) int {
		return jsonSize(t, engine.ContextMessage{Author: "bob", Kind: engine.KindPerson, At: when("1700000000.000001"), Text: text})
	}
	whole := strings.Repeat("x", maxAround-size(""))
	for name, text := range map[string]string{"fits": whole, "one over": whole + "x", "long": strings.Repeat("y", 40_000), "escapes": strings.Repeat("&lt; é", 2000), "wide": strings.Repeat("😀", 5000)} {
		e := newTraced(t)
		fs := e.slack
		root := fs.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: text, Bot: fakeslack.Human, TS: "1700000000.000001"})
		e.asks(root, "UALICE", mention+"?")
		m := e.talks.last().Messages[0]
		require.LessOrEqual(t, size(m.Text), maxAround, name)
		require.True(t, strings.HasPrefix(unescape(text), m.Text), name)
		require.Equal(t, name != "fits", m.Cut, name)
		if m.Cut {
			require.Greater(t, size(m.Text), maxAround-200, name)
		} else {
			require.Equal(t, text, m.Text)
		}
	}
}

func TestALongQuoteIsCutBeforeItsLine(t *testing.T) {
	m := engine.ContextMessage{Kind: engine.KindNotice, Text: "I'm done.", Quote: strings.Repeat("<é", maxAround)}
	cut(&m)
	require.Equal(t, "I'm done.", m.Text)
	require.True(t, m.Cut)
	require.LessOrEqual(t, jsonSize(t, m), maxAround)
	require.Greater(t, jsonSize(t, m), maxAround-200)
}

// Four linked threads and the thread itself are each too long.
func TestWhatALongThreadKeeps(t *testing.T) {
	e := newTraced(t)
	fs := e.slack
	long := func(thread, name string, n int) {
		for i := range n {
			adds(fs, thread, "UBOB", fmt.Sprintf("%s%d %s", name, i, strings.Repeat("x", 900)))
		}
	}
	names := func(c *engine.MessageContext) []string {
		var out []string
		for _, m := range c.Messages {
			name, _, _ := strings.Cut(m.Text, " ")
			out = append(out, name)
		}
		return out
	}
	root := adds(fs, "", "UBOB", "root")
	long(root, "r", 100)
	e.asks(root, "UALICE", mention+"?")
	c := e.talks.last()
	kept := names(c)
	require.Equal(t, "root", kept[0])
	require.Equal(t, "r99", kept[len(kept)-1])
	require.Equal(t, fmt.Sprint("r", 100-len(kept)+1), kept[1], "the newest, with no gap")
	require.Equal(t, 101-len(kept), c.Omitted)
	require.Equal(t, c.Messages[1].At.Add(-time.Microsecond), c.LastOmitted)
	require.LessOrEqual(t, jsonSize(t, c), engine.MaxContextSize)
	require.Greater(t, jsonSize(t, c), engine.MaxContextSize-1200)

	// Nothing older than a message that didn't fit comes along, however short it is. An edit
	// of a message that was left out counts as new.
	gap := adds(fs, "", "UBOB", "root")
	adds(fs, gap, "UBOB", "short")
	long(gap, "g", 34)
	fs.Add(fakeslack.Post{Channel: "C1", Thread: gap, User: "UBOB", Text: "small", Bot: fakeslack.Human})
	for i := range fs.Posts {
		if strings.HasPrefix(fs.Posts[i].Text, "g0 ") {
			fs.Posts[i].More = map[string]any{"edited": map[string]any{"ts": "1900000000.000000"}}
		}
	}
	e.asks(gap, "UALICE", mention+"?")
	require.NotContains(t, names(e.talks.last()), "short")
	require.Equal(t, when("1900000000.000000"), e.talks.last().LastOmitted)

	linked := adds(fs, "", "UBOB", "linked")
	long(linked, "l", 100)
	e.asks(root, "UBOB", mention+permalink("C1", linked, fs.Sent(func(p fakeslack.Post) bool { return strings.HasPrefix(p.Text, "l3 ") })[0].TS))
	c = e.talks.last()
	require.NoError(t, c.Check())
	kept = names(c)
	i := slices.Index(kept, "root")
	require.Equal(t, []string{"linked", "l3"}, kept[:2])
	require.Equal(t, "l99", kept[i-1])
	require.Equal(t, 101-i, c.LinkedOmitted)
	require.Contains(t, kept[len(kept)-2], "r99")
	require.Greater(t, len(kept)-i, 12, "links leave half to the thread")
	require.Greater(t, i, 12)

	// A reply of the agent that is too long doesn't push out what others said, and is counted.
	e.answers(root, strings.Repeat("a line of the answer. ", 1700))
	e.asks(root, "UALICE", mention+"and?")
	c = e.talks.last()
	agent := len(slices.DeleteFunc(slices.Clone(c.Messages), func(m engine.ContextMessage) bool { return m.Kind != engine.KindAgent }))
	require.Greater(t, agent, 0)
	require.Greater(t, len(c.Messages)-agent, 12)
	require.Equal(t, len(e.posted()), agent+c.OmittedReplies)
	require.Equal(t, 103, len(c.Messages)-agent+c.Omitted)
}

// The bridge keeps nothing about what the agent had, so each read is of the whole thread.
func TestEachMessageBringsTheWholeThread(t *testing.T) {
	e := newTraced(t)
	fs := e.slack
	root := adds(fs, "", "UBOB", mention+"deploy A")
	e.asks(root, "UALICE", "one")
	e.answers(root, "Hi.")
	fs.Mu.Lock()
	fs.Posts[0].Text, fs.Posts[0].More = mention+"deploy B", map[string]any{"edited": map[string]any{"user": "UBOB", "ts": "1900000000.000000"}}
	fs.Mu.Unlock()
	reads := fs.reads()
	e.asks(root, "UALICE", "two "+permalink("C1", "", root))
	require.Equal(t, reads+1, fs.reads())
	require.Equal(t, []string{"bob person message: " + mention + "deploy B", "bob person: " + mention + "deploy B", "alice person: one", fakeslack.BotUser + " agent: Hi."}, brief(e.talks.last()))
	require.Equal(t, when("1900000000.000000"), e.talks.last().Messages[0].Edited)
}

// Slack doesn't show the thread, or a linked one. The agent gets the message, and hears what it lacks.
func TestAMessageWhoseContextTheBridgeCantRead(t *testing.T) {
	e := newTraced(t)
	other := adds(e.slack, "", "UBOB", "other")
	root := adds(e.slack, "", "UALICE", mention+"one")
	e.refuse("conversations.replies")
	e.asks(root, "UALICE", "two "+permalink("C1", "", other))
	require.Equal(t, []string{engine.MissingThread}, e.talks.last().Missing)
	require.Empty(t, e.talks.last().Messages)
	e.refuse()
	e.slack.Fail = func(p fakeslack.Post) bool { return p.Method == "conversations.replies" && p.TS == other }
	e.asks(root, "UALICE", "three "+permalink("C1", "", other))
	require.Equal(t, []string{engine.MissingLink}, e.talks.last().Missing)
	require.Len(t, e.talks.last().Messages, 2)
	e.slack.Fail = nil
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: root, Text: "Approved."})
	e.asks(root, "UALICE", "four")
	require.Equal(t, []string{engine.MissingThread}, e.talks.last().Missing, "a post of the bridge without its metadata can be anything")
	require.NotContains(t, strings.Join(brief(e.talks.last()), " "), "Approved.")
}

func TestAForwardedMessageIsNotTheForwardersOwn(t *testing.T) {
	e := newTraced(t)
	fs := e.slack
	share := func(more map[string]any) map[string]any {
		more["is_share"] = true
		return map[string]any{"attachments": []any{more}}
	}
	forward := share(map[string]any{"author_name": "Carol", "text": "prod is down &amp; out", "fallback": "unused", "files": []any{map[string]any{"id": "F1", "name": "graph.png"}}})
	root := fs.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Bot: fakeslack.Human, More: forward})
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UBOB", Text: "Carol is right", Bot: fakeslack.Human, More: share(map[string]any{"fallback": "[9:00] Carol: hi"})})
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UBOB", Bot: fakeslack.Human, More: share(map[string]any{})})
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UBOB", Text: "waves", Bot: fakeslack.Human, More: map[string]any{"subtype": "me_message", "attachments": []any{map[string]any{"text": "a preview of a link"}}}})
	thread := []string{"bob forwarded: Carol\nprod is down & out", "bob person: Carol is right", "bob forwarded: [9:00] Carol: hi", "bob forwarded: ", "bob person: waves"}
	asked := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: mention + "and this?", Bot: fakeslack.Human, More: forward})
	e.gives(root, asked, "UALICE", "and this?")
	require.Equal(t, append(thread, "alice forwarded: Carol\nprod is down & out"), brief(e.talks.last()))
	ms := e.talks.last().Messages
	require.Equal(t, []bool{false, false, false, true, false, false}, []bool{ms[0].Cut, ms[1].Cut, ms[2].Cut, ms[3].Cut, ms[4].Cut, ms[5].Cut}, "a forwarded message without its text")
	require.Equal(t, []string{"graph.png"}, ms[0].Files)
}

func TestWhatABotsBlocksSay(t *testing.T) {
	for name, tc := range map[string]struct {
		block, want string
		cut         bool
	}{
		"card":         {`{"type":"card","title":{"type":"mrkdwn","text":"T"},"subtitle":{"type":"mrkdwn","text":"SUB"},"body":{"type":"mrkdwn","text":"BODY"},"subtext":{"type":"mrkdwn","text":"END"}}`, "T\nSUB\nBODY\nEND", false},
		"date":         {`{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"due "},{"type":"date","timestamp":1720710212,"format":"{date_num}","fallback":"2024-07-11"}]}]}`, "due 2024-07-11", false},
		"bare date":    {`{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"due "},{"type":"date","timestamp":1720710212,"format":"{date_num}"}]}]}`, "due", true},
		"video":        {`{"type":"video","title":{"type":"plain_text","text":"T"},"description":{"type":"plain_text","text":"DESC"},"alt_text":"alt","video_url":"https://x","thumbnail_url":"https://x"}`, "T\nDESC\nalt", false},
		"table":        {`{"type":"table","rows":[[{"type":"raw_text","text":"n1"},{"type":"raw_text","text":"90%"}]]}`, "n1\n90%", false},
		"container":    {`{"type":"container","title":{"type":"plain_text","text":"T"},"child_blocks":[{"type":"section","text":{"type":"mrkdwn","text":"INNER"}}]}`, "T\nINNER", false},
		"task card":    {`{"type":"task_card","task_id":"1","title":"T","details":{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"DETAILS"}]}]}}`, "T\nDETAILS", false},
		"unknown":      {`{"type":"brand_new","content":{"text":"X"}}`, "FALLBACK", true},
		"unknown part": {`{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"see "},{"type":"canvas","file_id":"F1"}]}]}`, "see", true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTraced(t)
			fs := e.slack
			root := fs.Add(fakeslack.Post{Channel: "C1", Bot: "BALERTS", Text: "FALLBACK", More: map[string]any{"subtype": "bot_message", "blocks": []any{json.RawMessage(tc.block)}}})
			e.asks(root, "UALICE", mention+"why?")
			require.Equal(t, tc.want, e.talks.last().Messages[0].Text)
			require.Equal(t, tc.cut, e.talks.last().Messages[0].Cut)
		})
	}
}

func TestAnAgentWithoutContext(t *testing.T) {
	e := newTraced(t)
	e.config.Agents["C1"] = Agent{Namespace: "team-a", Name: "coder", Context: contextNone}
	other := adds(e.slack, "", "UBOB", "other")
	_, out := e.asks("", "UALICE", mention+permalink("C1", "", other)+permalink("C2", "", other))
	require.Zero(t, e.slack.reads())
	require.Nil(t, e.talks.last())
	require.True(t, out.Alone)
	require.False(t, out.Elsewhere)
}

// TestPostsOfAnOlderBridge reads the posts that a bridge before alpha.10 made, by their metadata: who decided
// what, the notices, and the agent's replies without the hints that the old bridge added. A post of another bot
// with the same metadata is nobody's words but that bot's.
func TestPostsOfAnOlderBridge(t *testing.T) {
	e := newTraced(t)
	root := adds(e.slack, "", "UALICE", mention+"hello")
	old := func(bot, key, title, text string) {
		payload := map[string]any{"run": stubRun, "key": key}
		if title != "" {
			payload["title"] = title
		}
		e.slack.Add(fakeslack.Post{Channel: "C1", Thread: root, Text: text, Bot: bot, Metadata: slack.SlackMetadata{EventType: metaType, EventPayload: payload}})
	}
	old("", "task/task1", "Plan A", "Plan A")
	old("", "answer/task1", "", "<@UALICE> rejected.")
	old("", "news", "", "Review is done:\nAll good.")
	old("", "reply/1", "", "Hi."+hintDirect)
	old("", "reply/2", "", noteReset+"Hello."+hintPartway)
	old("BOTHER", "task/task2", "Plan B", "Plan B")
	old("BOTHER", "answer/task2", "", "<@UBOB> approved.")
	old("BOTHER", "reply/3", "", "Not ours."+hintDirect)
	_, _ = e.asks(root, "UALICE", "and?")
	require.Equal(t, []string{
		"alice person: " + mention + "hello",
		"kworkflow decision: Plan A => alice rejected.",
		"kworkflow notice: Review is done: | All good.",
		fakeslack.BotUser + " agent: Hi.",
		fakeslack.BotUser + " agent: Hello.",
		"BOTHER bot: Plan B",
		"BOTHER bot: <@UBOB> approved.",
		"BOTHER bot: Not ours." + hintDirect,
	}, brief(e.talks.last()))
}

// TestWithoutHints cuts each hint that an older bridge put under an agent's reply, and nothing of the reply.
func TestWithoutHints(t *testing.T) {
	for _, hint := range []string{hintDirect, hintCalled, hintCalledAlone, hintPartway, hintPartwayAlone, hintGoOn, hintGoOnPartway, hintNear + "`/kw start x`._"} {
		require.Equal(t, "Hi.", withoutHints("Hi."+hint), hint)
	}
	for _, note := range []string{noteReset, noteReread} {
		require.Equal(t, "Hi.", withoutHints(note+"Hi."), note)
	}
}
