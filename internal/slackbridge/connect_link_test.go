package slackbridge

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// linking is a bridge whose server gives a link to an address that no record has, as one that runs with links does.
func linking(t *testing.T) *connecting {
	t.Helper()
	c := newConnecting(t)
	c.dir.offers = true
	c.fs.SetUser("UKIM", member("kim@example.com"))
	return c
}

// buttonIn is the label and the link of the one button in blocks, or empty strings.
func buttonIn(blocks []slack.Block) (label, link string) {
	for _, b := range blocks {
		if actions, ok := b.(*slack.ActionBlock); ok {
			for _, e := range actions.Elements.ElementSet {
				if button, ok := e.(*slack.ButtonBlockElement); ok {
					return button.Text.Text, button.URL
				}
			}
		}
	}
	return "", ""
}

const kimLinkOne = "https://inbox.example.com/?link=kw1.secret1"

// TestAStrangerGetsAButtonOnlyTheySee has a person whom no record lists write, click and use /kw. Each time they get a
// note that only they see, with a button that opens their link, and the message or click does nothing else. The link is
// in the button and nowhere else, and nothing is posted where others read.
func TestAStrangerGetsAButtonOnlyTheySee(t *testing.T) {
	c := linking(t)
	c.b.config.Agents = map[string]Agent{"C1": {Namespace: "team-a", Name: "w"}}
	bridge := &Bridge{apis: c.b}
	ts := c.fs.Add(fakeslack.Post{Channel: "C1", User: "UKIM", Text: "hi", Bot: fakeslack.Human})
	shown := func() (text, label, link string) {
		t.Helper()
		notes := c.fs.Sent(func(q fakeslack.Post) bool { return q.Method == "chat.postEphemeral" })
		require.Len(t, notes, 1)
		require.Equal(t, "UKIM", notes[0].User, "only she sees it")
		label, link = buttonIn(notes[0].Blocks.BlockSet)
		return notes[0].Text, label, link
	}
	forget := func() {
		c.fs.Mu.Lock()
		c.fs.Posts = c.fs.Posts[:1]
		c.fs.Mu.Unlock()
	}

	t.Run("a message", func(t *testing.T) {
		call := chatTell(chatPlace(ts), true)
		call.Person = "UKIM"
		require.Equal(t, chat.Done, (&Chat{c.b}).Tell(t.Context(), call).Outcome)
		text, label, link := shown()
		require.Equal(t, connectNote, text)
		require.Equal(t, "Connect my account", label)
		require.Equal(t, kimLinkOne, link)
		require.NotContains(t, text, "kw1.")
		require.Equal(t, []string{"kim in Acme"}, c.dir.named, "the server hears the handle and the workspace, for the page")
		forget()
	})
	t.Run("a click", func(t *testing.T) {
		var cb slack.InteractionCallback
		cb.Type, cb.User, cb.Team = slack.InteractionTypeBlockActions, slack.User{ID: "UKIM", TeamID: "T1"}, slack.Team{ID: "T1"}
		cb.Container = slack.Container{ChannelID: "C1", MessageTs: ts, ThreadTs: ts}
		cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: answerAction + "0", Value: `{"id":"t1","approved":true}`, ActionTs: "1700000009.000007"}}
		require.NoError(t, (&Chat{c.b}).TakeClick(t.Context(), cb, nil))
		text, label, link := shown()
		require.Equal(t, connectNote, text)
		require.Equal(t, "Connect my account", label)
		require.Equal(t, kimLinkOne, link, "the same link, within the rest")
		forget()
	})
	t.Run("a command", func(t *testing.T) {
		for _, verb := range []string{"runs", "whoami"} {
			cmd := slack.SlashCommand{TeamID: "T1", UserID: "UKIM", Text: verb, Command: "/kw", ChannelID: "C1", ResponseURL: c.fs.URL + "/response"}
			bridge.HandleCommand(t.Context(), cmd)
		}
		replies := c.fs.CommandReplies()
		require.Equal(t, connectNote, replies[0])
		require.Equal(t, connectNote+"\nIf the button doesn't help, an operator can add this line to your Person record:\n`- {system: slack, id: T1/UKIM}`", replies[1], "whoami adds the line, for a link that can't help")
		for _, blocks := range c.fs.ReplyBlocks {
			label, link := buttonIn(blocks.BlockSet)
			require.Equal(t, "Connect my account", label)
			require.Equal(t, kimLinkOne, link)
		}
	})
	require.Equal(t, 1, strings.Count(strings.Join(c.dir.named, ","), "kim in Acme"), "one call to connect for all of it")
	require.Empty(t, c.fs.Sent(func(q fakeslack.Post) bool { return q.Method != "chat.postEphemeral" && q.Text != "hi" }), "nothing where others read")
}

// TestASecondNoteShowsTheSameLink has a person who writes again within the rest see the link that they got, for no
// call, and one who writes after it get a new one.
func TestASecondNoteShowsTheSameLink(t *testing.T) {
	c := linking(t)
	link := func() string {
		t.Helper()
		text, blocks := c.b.unknown(t.Context(), "T1", "UKIM", runUnmapped)
		require.Equal(t, connectNote, text)
		_, link := buttonIn(blocks)
		return link
	}
	require.Equal(t, kimLinkOne, link())
	require.Equal(t, kimLinkOne, link())
	require.Equal(t, 1, c.dir.calls())
	require.Equal(t, 1, c.fs.Methods["users.info"])
	c.b.tried.RemoveAll(func(any) bool { return true })
	require.Equal(t, "https://inbox.example.com/?link=kw1.secret2", link(), "after the rest, a new link")
}

// TestAPersonWhoConnectedIsServedWhenTheAnswerIsOld has a person read the note, connect, and write again. The bridge
// takes its earlier answer for unknown for whoFor, and asks the server again after that, so the message is served.
func TestAPersonWhoConnectedIsServedWhenTheAnswerIsOld(t *testing.T) {
	c := linking(t)
	p := account("T1/UKIM")
	_, known := c.b.who(t.Context(), "T1", "UKIM")
	require.False(t, known)
	c.dir.list("slack:T1/UKIM")
	_, known = c.b.who(t.Context(), "T1", "UKIM")
	require.False(t, known, "within whoFor the bridge still reads its earlier answer")
	c.b.known.Store(p, lookup{known: false, at: time.Now().Add(-whoFor)})
	_, known = c.b.who(t.Context(), "T1", "UKIM")
	require.True(t, known, "after whoFor it asks the server, and she is served")
}

// TestAFailedTryIsNotAnAskForARecord has a person whose try failed for a reason that isn't theirs, such as Slack's rate
// limit, read to try again in a minute, and not to ask an operator for a record.
func TestAFailedTryIsNotAnAskForARecord(t *testing.T) {
	c := linking(t)
	c.fs.Broken = func(method string, w http.ResponseWriter, r *http.Request) bool {
		if method != "users.info" {
			return false
		}
		fakeslack.TooMany(w)
		return true
	}
	for range 2 {
		text, blocks := c.b.unknown(t.Context(), "T1", "UKIM", runUnmapped)
		require.Equal(t, tryAgain, text, "also within the rest of 30 seconds, which is under the minute it asks for")
		require.Empty(t, blocks)
	}
	require.Equal(t, 1, c.fs.Methods["users.info"], "the rest leaves the account alone")
	require.Zero(t, c.dir.calls())
}

// TestNoButtonForAGuestOrAnUnconfirmedAddress has a server that would give a link hear nothing of a guest, a bot, a
// stranger, or an address that Slack didn't confirm, so that none of them gets a link.
func TestNoButtonForAGuestOrAnUnconfirmedAddress(t *testing.T) {
	for what, change := range map[string]func(map[string]any){
		"a guest":        func(u map[string]any) { u["is_restricted"] = true },
		"a bot":          func(u map[string]any) { u["is_bot"] = true },
		"a stranger":     func(u map[string]any) { u["is_stranger"] = true },
		"unconfirmed":    func(u map[string]any) { u["is_email_confirmed"] = false },
		"another team":   func(u map[string]any) { u["team_id"] = "T2" },
		"without a name": func(u map[string]any) { u["name"] = "" },
	} {
		t.Run(what, func(t *testing.T) {
			c := linking(t)
			u := member("kim@example.com")
			change(u)
			c.fs.SetUser("UKIM", u)
			text, blocks := c.b.unknown(t.Context(), "T1", "UKIM", runUnmapped)
			require.Equal(t, runUnmapped, text)
			require.Empty(t, blocks)
		})
	}
}

// TestNoLinkWithoutTheSetting has a bridge that isn't set to connect people ask neither Slack nor the server.
func TestNoLinkWithoutTheSetting(t *testing.T) {
	c := linking(t)
	c.b.config.Connect = false
	text, blocks := c.b.unknown(t.Context(), "T1", "UKIM", runUnmapped)
	require.Equal(t, runUnmapped, text)
	require.Empty(t, blocks)
	require.Zero(t, c.dir.calls())
}

// TestNoLinkGetsIntoALogOrATrace has Slack refuse the note with the link, for a message and for a click, and wants the
// link in no log line, span attribute, metric label or public message. A refused note to a writer is in a log line and a
// failed span with Slack's error code and nothing else. Only the note to a click counts in kw_slack_gave_up_total,
// because a stranger's message can't set off the alert.
func TestNoLinkGetsIntoALogOrATrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	c := linking(t)
	c.b.inbox.HTTP = HTTPClient(time.Minute)
	c.fs.Refusal = func(p fakeslack.Post) string {
		if p.Method == "chat.postEphemeral" {
			return "channel_not_found"
		}
		return ""
	}
	lost := func() float64 {
		return metricstest.Value(t, "kw_slack_gave_up_total", map[string]string{"kind": lostPrivate})
	}
	before, offered := lost(), metricstest.Value(t, "kw_slack_connect_total", map[string]string{"outcome": linked})
	ts := c.fs.Add(fakeslack.Post{Channel: "C1", User: "UKIM", Text: "hi", Bot: fakeslack.Human})
	c.b.config.Agents = map[string]Agent{"C1": {Namespace: "team-a", Name: "w"}}
	call := chatTell(chatPlace(ts), true)
	call.Person = "UKIM"
	require.NotEqual(t, chat.Done, (&Chat{c.b}).Tell(t.Context(), call).Outcome, "the person did not get the note")
	require.Equal(t, before, lost(), "a message's refused note isn't counted")
	require.EqualValues(t, 1, metricstest.Value(t, "kw_slack_connect_total", map[string]string{"outcome": linked})-offered, "the link counts by itself")
	require.Contains(t, c.log.String(), `"cause":"channel_not_found"`, "but it is in the log")
	failed := false
	for _, span := range rec.Ended() {
		failed = failed || span.Status().Code == codes.Error && span.Status().Description == "channel_not_found"
	}
	require.True(t, failed, "and in a failed span")

	var cb slack.InteractionCallback
	cb.Type, cb.User, cb.Team = slack.InteractionTypeBlockActions, slack.User{ID: "UKIM", TeamID: "T1"}, slack.Team{ID: "T1"}
	cb.Container = slack.Container{ChannelID: "C1", MessageTs: ts, ThreadTs: ts}
	cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: answerAction + "0", Value: `{"id":"t1","approved":true}`, ActionTs: "1700000009.000007"}}
	require.NoError(t, (&Chat{c.b}).TakeClick(t.Context(), cb, nil))
	require.Equal(t, before+1, lost(), "a click's is")
	require.Equal(t, 1, strings.Count(strings.Join(c.dir.named, ","), "kim in Acme"), "the same link served both")

	require.NotContains(t, c.log.String(), "secret")
	require.NotContains(t, c.log.String(), "kw1.")
	for _, span := range rec.Ended() {
		require.NotContains(t, span.Name()+span.Status().Description, "secret")
		for _, a := range span.Attributes() {
			require.NotContains(t, a.Value.String(), "secret", "%s %s", span.Name(), a.Key)
		}
	}
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, f := range families {
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				require.NotContains(t, l.GetValue(), "secret", f.GetName())
			}
		}
	}
	require.Empty(t, c.fs.Sent(func(q fakeslack.Post) bool { return strings.Contains(fmt.Sprint(q.Text, q.Blocks), "secret") }), "no public message holds it")
}

// TestAServerWithoutLinksLeavesTodaysNote has a server that gives no link and knows no address leave a person with
// today's note.
func TestAServerWithoutLinksLeavesTodaysNote(t *testing.T) {
	c := newConnecting(t)
	c.fs.SetUser("UKIM", member("kim@example.com"))
	text, blocks := c.b.unknown(t.Context(), "T1", "UKIM", runUnmapped)
	require.Equal(t, runUnmapped, text)
	require.Empty(t, blocks)
	require.Equal(t, 1, c.dir.calls(), "a server that gives no link needs no handle to say so")
}

// TestAStrangerGetsTheButtonWhereverTheyWrite has a person whom no record lists mention the bot in a channel, write in a
// direct message and press a task's button, over Socket Mode and over the webhook. Each time they get the private note
// with the button that opens their link, and the server is asked for one link.
func TestAStrangerGetsTheButtonWhereverTheyWrite(t *testing.T) {
	onBothTransports(t, func(t *testing.T, p *wholePath) {
		p.connectByEmail = true
		p.inbox.Links = &inbox.Links{URL: "https://inbox.example.com", Kube: p.kube, Namespace: "team-a"}
		p.fs.SetUser("UKIM", member("kim@example.com"))
		defer p.serve()()
		bridge, stopBridge := p.connect()
		defer stopBridge()
		defer p.work(bridge)()
		run, task := p.shipIt("for-kim", fromGitHub, "kim")
		bot := "<@" + fakeslack.BotUser + "> "

		var link string
		shows := func(where string, act func()) {
			t.Helper()
			before := p.told("UKIM", connectNote)
			act()
			p.soon("the button after "+where, func() bool { return p.told("UKIM", connectNote) > before })
			notes := toldTo(p.fs, "UKIM")
			label, got := buttonIn(notes[len(notes)-1].Blocks.BlockSet)
			require.Equal(t, "Connect my account", label, where)
			require.True(t, strings.HasPrefix(got, "https://inbox.example.com/?link=kw1."), "%s: %s", where, got)
			require.Contains(t, []string{"", got}, link, "the same link within the rest")
			link = got
		}
		shows("a mention", func() { p.untilAcked(p.sayIn("CTALK", "", "UKIM", bot+"why is it red?")) })
		shows("a direct message", func() { p.untilAcked(p.sayIn("D1", "", "UKIM", "hello")) })
		shows("a click", func() { p.pressAs("UKIM", task, "Approve") })
		require.Zero(t, p.told("UKIM", runUnmapped), "nobody told her to ask an operator")
		require.Empty(t, p.agent.Opens(), "the mention and the message went no further")
		p.stillOpen(run.GetID())
	})
}

// TestALongNameIsCutForTheLink has a person whose Slack name is much longer than the server takes in a link. The bridge
// sends 32 characters, which are at most 128 bytes, so that the server gives the link and not a refusal.
func TestALongNameIsCutForTheLink(t *testing.T) {
	c := linking(t)
	u := member("kim@example.com")
	u["name"] = strings.Repeat("\u00fc", 300)
	c.fs.SetUser("UKIM", u)
	_, blocks := c.b.unknown(t.Context(), "T1", "UKIM", runUnmapped)
	_, link := buttonIn(blocks)
	require.NotEmpty(t, link)
	handle, _, _ := strings.Cut(c.dir.named[0], " in ")
	require.Equal(t, 32, utf8.RuneCountInString(handle))
	require.LessOrEqual(t, len(handle), 128)
}
