package slackbridge

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// adds stores a message in C1 that the bridge isn't told of.
func adds(fs *fakeSlack, thread, user, text string) string {
	return fs.Add(fakeslack.Post{Channel: "C1", Thread: thread, User: user, Text: text, Bot: fakeslack.Human})
}

// last is the context of the last message the inbox got.
func (s *stubTalks) last() *engine.MessageContext {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.around[len(s.around)-1]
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
	s, _, b, fs, _ := newTalkStub(t)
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
	asked := write(t, b, fs, "C1", alert, "UALICE", mention+"why?")

	c := s.last()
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
	require.Equal(t, "why?", s.got()[0].text)

	// The agent's reply counts as its own and its question as kworkflow's. That a turn failed is
	// nobody's message.
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{{ID: "conv/team-a/coder/abc/r1/t1/h", Kind: engine.KindToolApproval, Title: "Run rm?"}}
	})
	b.followOnce(t.Context())
	s.update(func() { s.tasks = nil })
	s.end(func(turn *engine.Turn) { turn.Reply, turn.NewSession = "It's &lt;full&gt;.", true })
	settle(t, b)
	write(t, b, fs, "C1", alert, "UALICE", mention+"again")
	s.end(func(turn *engine.Turn) { turn.State, turn.ErrorType = engine.TurnFailed, engine.ErrAgentFailed })
	settle(t, b)
	write(t, b, fs, "C1", alert, "UALICE", mention+"once more")
	s.end(says(" "))
	settle(t, b)
	write(t, b, fs, "C1", alert, "UALICE", mention+"and now?")
	require.Equal(t, []string{
		"alice person: " + mention + "why?",
		"kworkflow decision: *Run rm?* => " + noLongerOpen,
		fakeslack.BotUser + " agent: It's <full>.",
		"alice person: " + mention + "again",
		"alice person: " + mention + "once more",
	}, brief(s.last())[6:])
}

// What came after a message isn't its context, even when the bridge reads it late.
func TestContextIsWhatCameBefore(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := adds(fs, "", "UBOB", "root")
	ask := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: mention + "why?", Bot: fakeslack.Human})
	adds(fs, root, "UBOB", "later")
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": mention + "why?", "ts": ask, "thread_ts": root,
		"files": []any{map[string]any{"id": "F1", "name": "a.png"}, map[string]any{"id": "F2"}}}))
	require.Equal(t, []string{"bob person: root"}, brief(s.last()))
	require.Equal(t, []string{"a.png", "F2"}, s.last().Files)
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
			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "C1", "", "UALICE", mention+"root")
			s.end(says("Hi."))
			settle(t, b)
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
			write(t, b, fs, "C1", root, "UALICE", text)

			require.Equal(t, unescape(text), s.got()[1].text, "the link stays in the request")
			got := brief(s.last())
			got = slices.DeleteFunc(got, func(m string) bool { return strings.Contains(m, " agent: ") })
			for i := range got {
				got[i] = strings.ReplaceAll(got[i], strings.TrimSuffix(unescape(permalink("C1", "", threads[1])), ""), "L1")
			}
			require.Equal(t, tc.want, got)
			var opens [][2]string
			for _, i := range tc.opens {
				opens = append(opens, [2]string{"C1", threads[i]})
			}
			require.Equal(t, opens, fs.opened(root, "1700000000.000009"))
			require.Equal(t, tc.missing, slices.Equal(s.last().Missing, []string{engine.MissingLink}), s.last().Missing)
			if tc.told {
				require.Len(t, toldTo(fs, "UALICE"), 1)
				require.Equal(t, talkElsewhere, toldTo(fs, "UALICE")[0].Text)
			} else {
				require.Empty(t, toldTo(fs, "UALICE"))
			}
		})
	}
}

// Only the text of the message that asks the agent opens a link. The stranger, the bot, the
// agent and Bob, whose message mentions someone else, link the same thread.
func TestWhoseLinksTheBridgeOpens(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	secret := adds(fs, "", "UBOB", "secret")
	link := permalink("C1", "", secret)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	s.end(says("see https://team.slack.com/archives/C1/p" + strings.ReplaceAll(secret, ".", "") + " " + link))
	settle(t, b)
	write(t, b, fs, "C1", root, "UEVE", link)
	write(t, b, fs, "C1", root, "UEVE", mention+link)
	write(t, b, fs, "C1", root, "UBOB", "<@UALICE> "+link)
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, Text: link, Bot: "BCI", More: map[string]any{"attachments": []any{map[string]any{"title_link": link, "text": link}}}})
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "bot_id": "BCI", "text": mention + link, "ts": "1700000000.000001", "thread_ts": root}))
	write(t, b, fs, "C1", root, "UALICE", "what do you think?")
	require.Len(t, s.got(), 2)
	require.Len(t, s.last().Messages, 6)
	require.Empty(t, fs.opened(root))

	// An attachment holds Slack's preview of a link, or a message Alice forwards.
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": "look", "ts": "1900000000.000001", "thread_ts": root,
		"attachments": []any{map[string]any{"text": link, "from_url": link}}}))
	require.Len(t, s.got(), 3)
	require.Empty(t, fs.opened(root))
	write(t, b, fs, "C1", "", "UBOB", mention+link)
	require.Equal(t, [][2]string{{"C1", secret}}, fs.opened(root), "a message that starts a thread brings its link")
	require.Equal(t, []string{"bob person message: secret"}, brief(s.last()))
}

// An agent that isn't the run's gets the same from the run's thread. The link is to the first
// message, which no agent gets.
func TestALinkToARun(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	runs.open(atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A")))
	b.pollOnce(t.Context())
	end := closedAt(time.Now())
	end.Decisions = []engine.TaskDecision{{Task: gateTask(1), Outcome: engine.OutcomeApproved}}
	runs.open(end)
	b.pollOnce(t.Context())
	run := bridgeThreads(fs)[0].TS
	adds(fs, run, "UBOB", "skip the docs")
	write(t, b, fs, "C1", "", "UALICE", mention+permalink("C1", "", run))
	require.Equal(t, []string{
		"kworkflow decision thread: *Plan A* => Approved in the inbox.",
		"kworkflow notice thread: I'm done.",
		"bob person thread: skip the docs",
	}, brief(s.last()))
	require.Equal(t, []string{engine.MissingLink}, s.last().Missing)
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
		s, _, b, fs, _ := newTalkStub(t)
		root := fs.Add(fakeslack.Post{Channel: "C1", User: "UBOB", Text: text, Bot: fakeslack.Human, TS: "1700000000.000001"})
		write(t, b, fs, "C1", root, "UALICE", mention+"?")
		m := s.last().Messages[0]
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
	s, _, b, fs, _ := newTalkStub(t)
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
	write(t, b, fs, "C1", root, "UALICE", mention+"?")
	c := s.last()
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
	write(t, b, fs, "C1", gap, "UALICE", mention+"?")
	require.NotContains(t, names(s.last()), "short")
	require.Equal(t, when("1900000000.000000"), s.last().LastOmitted)

	linked := adds(fs, "", "UBOB", "linked")
	long(linked, "l", 100)
	write(t, b, fs, "C1", root, "UBOB", mention+permalink("C1", linked, fs.Sent(func(p fakeslack.Post) bool { return strings.HasPrefix(p.Text, "l3 ") })[0].TS))
	c = s.last()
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
	s.end(says(strings.Repeat("a line of the answer. ", 1700)))
	settle(t, b)
	write(t, b, fs, "C1", root, "UALICE", mention+"and?")
	c = s.last()
	agent := len(slices.DeleteFunc(slices.Clone(c.Messages), func(m engine.ContextMessage) bool { return m.Kind != engine.KindAgent }))
	require.Greater(t, agent, 0)
	require.Greater(t, len(c.Messages)-agent, 12)
	require.Equal(t, len(textsIn(fs, root)), agent+c.OmittedReplies)
	require.Equal(t, 103, len(c.Messages)-agent+c.Omitted)
}

// The bridge keeps nothing about what the agent had, so each read is of the whole thread.
func TestEachMessageBringsTheWholeThread(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UBOB", mention+"deploy A")
	s.end(says("Hi."))
	b.followOnce(t.Context())
	fs.Mu.Lock()
	fs.Posts[0].More = map[string]any{"edited": map[string]any{"user": "UBOB", "ts": "1900000000.000000"}}
	fs.Mu.Unlock()
	edits(t, b, fs, root, mention+"deploy B")
	reads := fs.reads()
	write(t, b, fs, "C1", root, "UALICE", mention+"two "+permalink("C1", "", root))
	require.Equal(t, reads+1, fs.reads())
	require.Equal(t, []string{"bob person message: " + mention + "deploy B", "bob person: " + mention + "deploy B", fakeslack.BotUser + " agent: Hi."}, brief(s.last()))
	require.Equal(t, when("1900000000.000000"), s.last().Messages[0].Edited)
}

// Slack doesn't show the thread while the bridge follows it, or a linked one. The agent gets
// the message, and hears what it lacks.
func TestAMessageWhoseContextTheBridgeCantRead(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	other := adds(fs, "", "UBOB", "other")
	root := write(t, b, fs, "C1", "", "UALICE", mention+"one")
	b.asides[talkKey("C1", root)] = ""
	set := func(fail, limited bool) {
		fs.Mu.Lock()
		defer fs.Mu.Unlock()
		fs.Fail = func(p fakeslack.Post) bool { return fail && p.Method == "conversations.replies" }
		fs.Limited = func(p fakeslack.Post) bool { return limited && p.Method == "conversations.replies" }
	}
	set(true, false)
	write(t, b, fs, "C1", root, "UALICE", "two "+permalink("C1", "", other))
	require.Equal(t, []string{engine.MissingThread, engine.MissingLink}, s.last().Missing)
	require.Empty(t, s.last().Messages)
	set(false, true)
	reads := fs.reads()
	start := time.Now()
	write(t, b, fs, "C1", root, "UALICE", "three "+permalink("C1", "", other))
	write(t, b, fs, "C1", root, "UALICE", "four")
	if time.Since(start) < time.Second {
		require.Equal(t, reads+1, fs.reads(), "Slack asked for a second")
	}
	require.Equal(t, []string{engine.MissingThread}, s.last().Missing)
	set(false, false)
	b.mu.Lock()
	b.readWait = time.Time{}
	b.mu.Unlock()
	s.end(says("Hi."))
	b.followOnce(t.Context())
	write(t, b, fs, "C1", root, "UALICE", "five")
	require.Empty(t, s.last().Missing)
	require.Len(t, s.got(), 5)
	require.Empty(t, toldTo(fs, "UALICE"))
}

// Slack limits a read of a linked thread. Nothing tells Bob if the bridge drops his reply to
// another agent, so it must not wait too.
func TestALimitOnContextHoldsUpNoReply(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	b.config.Agents["C3"] = Agent{Namespace: "team-a", Name: "coder", Context: contextNone}
	other := adds(fs, "", "UBOB", "other")
	quiet := fs.Add(fakeslack.Post{Channel: "C3", User: "UALICE", Text: mention + "hi", Bot: fakeslack.Human})
	fs.Mu.Lock()
	fs.Limited = func(p fakeslack.Post) bool { return p.Method == "conversations.replies" }
	fs.Mu.Unlock()
	write(t, b, fs, "C1", "", "UALICE", mention+permalink("C1", "", other))
	require.Equal(t, []string{engine.MissingLink}, s.last().Missing)
	fs.Mu.Lock()
	fs.Limited = nil
	fs.Mu.Unlock()
	write(t, b, fs, "C3", quiet, "UBOB", "please go on")
	require.Len(t, s.got(), 2)
}

func TestAForwardedMessageIsNotTheForwardersOwn(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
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
	event := event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": mention + "and this?", "ts": "1900000000.000001", "thread_ts": root, "attachments": forward["attachments"]})
	b.HandleEvent(t.Context(), event)
	require.Equal(t, append(thread, "alice forwarded: Carol\nprod is down & out"), brief(s.last()), "from the event")
	require.Equal(t, "and this?", s.got()[0].text)
	ms := s.last().Messages
	require.Equal(t, []bool{false, false, false, true, false, false}, []bool{ms[0].Cut, ms[1].Cut, ms[2].Cut, ms[3].Cut, ms[4].Cut, ms[5].Cut}, "a forwarded message without its text")
	require.Equal(t, []string{"graph.png"}, ms[0].Files)

	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: mention + "and this?", Bot: fakeslack.Human, TS: "1900000000.000001", More: forward})
	b.HandleEvent(t.Context(), event)
	require.Equal(t, append(thread, "alice forwarded: Carol\nprod is down & out"), brief(s.last()), "once, when the thread has it too")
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
			s, _, b, fs, _ := newTalkStub(t)
			root := fs.Add(fakeslack.Post{Channel: "C1", Bot: "BALERTS", Text: "FALLBACK", More: map[string]any{"subtype": "bot_message", "blocks": []any{json.RawMessage(tc.block)}}})
			write(t, b, fs, "C1", root, "UALICE", mention+"why?")
			require.Equal(t, tc.want, s.last().Messages[0].Text)
			require.Equal(t, tc.cut, s.last().Messages[0].Cut)
		})
	}
}

func TestAnAgentWithoutContext(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	b.config.Agents["C1"] = Agent{Namespace: "team-a", Name: "coder", Context: contextNone}
	other := adds(fs, "", "UBOB", "other")
	root := write(t, b, fs, "C1", "", "UALICE", mention+permalink("C1", "", other)+permalink("C2", "", other))
	require.Zero(t, fs.reads())
	write(t, b, fs, "C1", root, "UALICE", mention+"more")
	require.Zero(t, fs.reads(), "the bridge knows whose thread it is")
	s.end(func(turn *engine.Turn) { turn.Reply, turn.NewSession = "Hi.", turn.N == 2 })
	settle(t, b)
	partway := adds(fs, "", "UBOB", "root")
	write(t, b, fs, "C1", partway, "UALICE", mention+"hi")
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + hintCalledAlone, noteReset + "Hi."}, textsIn(fs, root))
	require.Equal(t, []string{"Hi." + hintPartwayAlone}, textsIn(fs, partway))
	require.Equal(t, []*engine.MessageContext{nil, nil, nil}, s.around)
	require.Empty(t, toldTo(fs, "UALICE"))
}

func TestWithoutHints(t *testing.T) {
	for _, context := range []string{contextThread, contextNone} {
		for _, called := range []bool{true, false} {
			for _, channel := range []string{"C1", "D1"} {
				talk := newTalk(Agent{Context: context}, channel, "1")
				talk.called = called
				for _, near := range [][]string{nil, {"fix issue <issue>"}} {
					turn := engine.Turn{N: 1, Reply: "Hi.", State: engine.TurnDone, NewSession: true}
					posts := new(Bridge).replyPosts(t.Context(), talk, turn)
					require.Len(t, posts, 1)
					posts[0].hint(talk, turn, near)
					require.NotEqual(t, "Hi.", posts[0].text)
					require.Equal(t, "Hi.", withoutHints(posts[0].text))
				}
			}
		}
	}
}
