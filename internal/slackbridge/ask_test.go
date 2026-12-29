package slackbridge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const bot = "<@" + fakeslack.BotUser + "> "

// newAskStub is newTalkStub where alice may start fix and audit, and bob may start audit.
func newAskStub(t *testing.T) (*stubTalks, *stubInbox, *Bridge, *fakeSlack) {
	talks, runs, b, fs, _ := newTalkStub(t)
	fix := inbox.RequestItem{Workflow: "fix", Version: "v1", Text: "fix issue <issue:number>", Input: map[string]string{"repo": "a/b"}}
	audit := inbox.RequestItem{Workflow: "audit", Version: "v1", Text: "audit <repo>"}
	runs.requests = map[string][]inbox.RequestItem{"alice": {fix, audit}, "bob": {audit}}
	return talks, runs, b, fs
}

func (s *stubInbox) began() []startBody {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []startBody
	for _, body := range s.starts {
		out = append(out, body)
	}
	return out
}

// lose makes the inbox take the next n POSTs and lose its answers.
func lose(t *testing.T, b *Bridge, n int) {
	target, err := url.Parse(b.inbox.URL)
	require.NoError(t, err)
	lost := 0
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(r *http.Response) error {
		if r.Request.Method == http.MethodPost && lost < n {
			lost++
			r.StatusCode = http.StatusServiceUnavailable
		}
		return nil
	}
	srv := httptest.NewServer(proxy)
	t.Cleanup(srv.Close)
	b.inbox.URL = srv.URL
	t.Cleanup(func() { require.Equal(t, n, lost, "lost answers") })
}

// cards are the bridge's messages with a Start button, as Slack shows them now.
func cards(fs *fakeSlack) []fakeslack.Post {
	return fs.Sent(func(p fakeslack.Post) bool { return cardButton(p, startAction) != nil })
}

func cardButton(p fakeslack.Post, action string) *slack.ButtonBlockElement {
	for _, block := range p.Blocks.BlockSet {
		if actions, ok := block.(*slack.ActionBlock); ok {
			for _, e := range actions.Elements.ElementSet {
				if button, ok := e.(*slack.ButtonBlockElement); ok && button.ActionID == action {
					return button
				}
			}
		}
	}
	return nil
}

// press is user pressing a button of card, which can be from an old screen.
func press(t *testing.T, b *Bridge, fs *fakeSlack, card fakeslack.Post, user, action string) {
	button := cardButton(card, action)
	fs.Mu.Lock()
	fs.Next++
	at := fs.Stamp()
	fs.Mu.Unlock()
	var cb slack.InteractionCallback
	cb.Type, cb.Team.ID, cb.User.ID = slack.InteractionTypeBlockActions, "T1", user
	cb.Container.ChannelID, cb.Container.MessageTs, cb.Container.ThreadTs = card.Channel, card.TS, card.Thread
	cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: action, Value: button.Value, ActionTs: at}}
	b.HandleInteraction(t.Context(), cb)
}

// firstMessages are the bridge's first messages of runs, by where they are.
func firstMessages(fs *fakeSlack) []fakeslack.Post {
	return fs.Sent(func(p fakeslack.Post) bool {
		return p.Method == "chat.postMessage" && p.Bot == "" && p.Metadata.EventPayload["key"] == openKey
	})
}

// lastTold is the last note only user sees.
func lastTold(t *testing.T, fs *fakeSlack, user string) string {
	told := toldTo(fs, user)
	require.NotEmpty(t, told)
	return told[len(told)-1].Text
}

func TestAClearRequestStartsARun(t *testing.T) {
	talks, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"Please fix issue #78.")
	began := runs.began()
	require.Len(t, began, 1)
	require.Equal(t, map[string]any{"issue": 78.0, "repo": "a/b"}, began[0].Input)
	require.Equal(t, "alice", began[0].as)
	require.Equal(t, "v1", began[0].Version)
	require.Empty(t, talks.got(), "the agent has nothing to answer")
	require.Equal(t, []string{starting}, statusesNow(t, b, fs))

	b.pollOnce(t.Context())
	first := firstMessages(fs)
	require.Len(t, first, 1)
	require.Equal(t, root, first[0].Thread, "the checklist is in the thread where alice asked")
	require.NotContains(t, textsIn(fs, root), joined, "nobody else used the thread")
	require.Empty(t, runs.texts, "the request isn't a message to the run")

	// The thread is the run's.
	write(t, b, fs, "C1", root, "UALICE", "the plan is on the issue")
	require.Equal(t, 1, len(runs.texts))
	runs.update(func() {
		for id, d := range runs.details {
			d.Title = "issue #78"
			runs.details[id] = d
		}
	})
	b.pollOnce(t.Context())
	b.settleUpdates(t)
	first = firstMessages(fs)
	require.Len(t, first, 1)
	require.Contains(t, first[0].Text, "issue #78", "the bridge changes the checklist and not alice's message")
	require.Contains(t, last(textsIn(fs, root)), "I'll pass your message to the next agent that starts.")
}

func statusesNow(t *testing.T, b *Bridge, fs *fakeSlack) []string {
	b.statuses.settle(t.Context())
	return fs.ShownStatuses()
}

func TestACardStartsWhatItShows(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78, the plan is in <https://example.com/1>")
	require.Empty(t, runs.began(), "the request says more than the phrase")
	shown := cards(fs)
	require.Len(t, shown, 1)
	require.Equal(t, root, shown[0].Thread)
	require.Equal(t, "<@UALICE>, shall I start this?\nteam-a/fix\nissue: 78\nrepo: a/b", shown[0].Text)
	require.Equal(t, `Left out: "the plan is in https://example.com/1". Once it has started, reply here with anything it should know.`,
		shown[0].Blocks.BlockSet[2].(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject).Text)

	press(t, b, fs, shown[0], "UBOB", startAction)
	press(t, b, fs, shown[0], "UBOB", cancelAction)
	require.Equal(t, "Only <@UALICE> can answer this.", lastTold(t, fs, "UBOB"))
	require.Empty(t, runs.began())
	require.Len(t, cards(fs), 1, "bob's click leaves the card open")

	press(t, b, fs, shown[0], "UALICE", startAction)
	began := runs.began()
	require.Len(t, began, 1)
	require.Equal(t, map[string]any{"issue": 78.0, "repo": "a/b"}, began[0].Input)
	require.Empty(t, cards(fs))
	b.pollOnce(t.Context())
	require.Equal(t, root, firstMessages(fs)[0].Thread)
	require.Contains(t, textsIn(fs, root), "<@UALICE> started this.")
	require.Empty(t, runs.texts, "what alice wrote before the run isn't a message to it")
}

// TestWhatAnAskGets lists the asks that start nothing, and who answers each.
func TestWhatAnAskGets(t *testing.T) {
	for name, tt := range map[string]struct {
		channel, user, text string
		change              func(*stubInbox, *Bridge)
		note                string
		toAgent, card       bool
	}{
		"a value is missing":     {text: "fix issue", note: "I need a number for issue, so I started nothing. Write it like this: `fix issue &lt;issue&gt;`"},
		"a value is wrong":       {text: "fix issue seven", note: "I need a number for issue, so I started nothing. Write it like this: `fix issue &lt;issue&gt;`"},
		"a question":             {text: "can you fix issue 78?", card: true},
		"a question mark":        {text: "fix issue 78?", card: true},
		"struck out":             {text: "~fix issue 78~", card: true},
		"quoted":                 {text: `"fix issue 78"`, card: true},
		"in parentheses":         {text: "(fix issue 78)", card: true},
		"a link to another page": {text: "fix issue <https://github.com/a/b/actions/runs/78>", card: true},
		"a link to another repository": {text: "fix issue <https://github.com/x/y/issues/78>",
			note: "I started nothing, because I can't tell that https://github.com/x/y/issues/78 belongs to what I'd work on (repo: a/b). If it does, write the number instead of the link."},
		"a link to a longer name": {text: "fix issue <https://github.com/a/bc/issues/78>",
			note: "I started nothing, because I can't tell that https://github.com/a/bc/issues/78 belongs to what I'd work on (repo: a/b). If it does, write the number instead of the link."},
		"something else":         {text: "did you fix issue 78?", toAgent: true},
		"no right to start it":   {user: "UBOB", text: "fix issue 78", toAgent: true},
		"a channel without runs": {channel: "D1", text: "fix issue 78", toAgent: true},
		"another channel's request": {text: "fix issue 78", toAgent: true, change: func(_ *stubInbox, b *Bridge) {
			b.config.Channels = append(b.config.Channels, Channel{Namespace: "team-a", Name: "fix", Channel: "C2"})
		}},
		"two workflows take it": {text: "fix issue 78", change: func(s *stubInbox, _ *Bridge) {
			s.requests["alice"] = append(s.requests["alice"], inbox.RequestItem{Workflow: "repair", Text: "fix issue <n>"})
		}, note: "More than one workflow takes that, so I started nothing. Start the one you mean:\n`/kw start team-a/fix {\"issue\":78,\"repo\":\"a/b\"}`\n`/kw start team-a/repair {\"n\":\"78\"}`"},
		"too long for a card": {text: "could you audit " + strings.Repeat("a", maxValue), note: askTooLong},
		"no agent": {text: "hello", change: func(_ *stubInbox, b *Bridge) { delete(b.config.Agents, "C1") },
			note: "I don't know what to start for that. You can ask me one of these:\n`fix issue &lt;issue&gt;`\n`audit &lt;repo&gt;`"},
		"the inbox fails": {text: "fix issue 78", note: askUnread, change: func(_ *stubInbox, b *Bridge) { b.inbox.URL = "http://127.0.0.1:1" }},
	} {
		t.Run(name, func(t *testing.T) {
			talks, runs, b, fs := newAskStub(t)
			if tt.change != nil {
				tt.change(runs, b)
			}
			if tt.user == "" {
				tt.user = "UALICE"
			}
			if tt.channel == "" {
				tt.channel = "C1"
			}
			write(t, b, fs, tt.channel, "", tt.user, bot+tt.text)
			require.Empty(t, runs.began())
			require.Equal(t, tt.card, len(cards(fs)) == 1)
			require.Equal(t, tt.toAgent, len(talks.got()) == 1)
			if tt.note != "" {
				require.Equal(t, tt.note, lastTold(t, fs, tt.user))
			} else {
				require.Empty(t, toldTo(fs, tt.user))
			}
		})
	}
}

// TestOneAskStartsOneRun delivers a request again, and presses Start twice at once and once more
// from an old screen.
func TestOneAskStartsOneRun(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	again := event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": bot + "fix issue 78", "ts": root})
	b.HandleEvent(t.Context(), again)
	b.pollOnce(t.Context())
	b.HandleEvent(t.Context(), again)
	b.pollOnce(t.Context())
	require.Len(t, runs.began(), 1)
	require.Len(t, firstMessages(fs), 1)

	write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 79?")
	card := cards(fs)[0]
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": bot + "can you fix issue 79?", "ts": card.Thread}))
	require.Len(t, cards(fs), 1, "Slack delivered the message again")
	var clicks sync.WaitGroup
	for range 2 {
		clicks.Go(func() { press(t, b, fs, card, "UALICE", startAction) })
	}
	clicks.Wait()
	press(t, b, fs, card, "UALICE", cancelAction)
	require.Len(t, runs.began(), 2)
	require.Equal(t, askOver, lastTold(t, fs, "UALICE"))
	b.pollOnce(t.Context())
	require.Len(t, firstMessages(fs), 2)
}

// TestABridgeStopsAfterTheStart stops the bridge between the start and all it would have posted.
func TestABridgeStopsAfterTheStart(t *testing.T) {
	talks, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UBOB", bot+"what broke?")
	talks.end(says("Issue 78."))
	settle(t, b)
	write(t, b, fs, "C1", root, "UALICE", "can you fix issue 78?")
	card := cards(fs)[0]
	fs.refuse(func(p fakeslack.Post) bool { return p.Method == "chat.update" })
	press(t, b, fs, card, "UALICE", startAction)
	fs.refuse(nil)
	require.Len(t, runs.began(), 1)
	require.Len(t, cards(fs), 1, "Slack didn't take the change to the card")

	b = restart(b)
	write(t, b, fs, "C1", root, "UALICE", "and be quick")
	b.pollOnce(t.Context())
	first := firstMessages(fs)
	require.Len(t, first, 1)
	require.Equal(t, root, first[0].Thread)
	require.Contains(t, textsIn(fs, root), joined)
	for _, texts := range runs.texts {
		require.Len(t, texts, 1, "the run gets what was said since the click, and not the conversation")
	}
	require.Len(t, runs.texts, 1)

	press(t, b, fs, card, "UALICE", startAction)
	require.Equal(t, askTaken, lastTold(t, fs, "UALICE"))
	require.Len(t, runs.began(), 1)
	require.Empty(t, cards(fs))

	restart(b).pollOnce(t.Context())
	require.Len(t, firstMessages(fs), 1)
	require.Equal(t, 1, count(textsIn(fs, root), joined))
}

// TestARunStartsInAConversation asks for a run while the agent works on a reply. The reply still
// comes, without a hint that would deny the run or say that the agent still listens. Later messages go
// to the run.
func TestARunStartsInAConversation(t *testing.T) {
	talks, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issus 78")
	write(t, b, fs, "C1", root, "UALICE", "fix issue 78")
	require.Len(t, runs.began(), 1)
	b.pollOnce(t.Context())
	talks.end(says("Issue 78."))
	settle(t, b)
	write(t, b, fs, "C1", root, "UALICE", "fix issue 79")
	require.Len(t, runs.began(), 1, "a thread has one run")
	require.Len(t, talks.got(), 1)
	require.Empty(t, runs.texts, "nor does the run take a request for another")
	require.Equal(t, askOther, lastTold(t, fs, "UALICE"))
	texts := textsIn(fs, root)
	require.Contains(t, texts, joined)
	require.Contains(t, texts, "Issue 78.")
}

// TestAskingWhereARunStarted asks a run's agent about the run in the thread of the message that asked
// for it: before the bridge has read the thread, after a request for other work, and after a restart
// and the deletion of that first message.
func TestAskingWhereARunStarted(t *testing.T) {
	talks, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	run := runs.list[0].ID
	runs.update(func() {
		d := atWork("implement", 1)
		d.Title, d.Agent = "issue #78", "lead"
		runs.details[run] = d
	})
	asked := "alice person: " + bot + "fix issue 78"

	early := write(t, b, fs, "C1", root, "UALICE", "how long will it take?")
	require.Equal(t, []string{asked}, brief(heardBy(runs)))
	require.Equal(t, howToStop, heardBy(runs).HowToStop)
	require.Empty(t, heardBy(runs).Requests, "the bridge answers a request for other work itself")
	b.pollOnce(t.Context())
	runs.answer(1, "I can't tell yet.")
	b.pollOnce(t.Context())
	const under = "\n\n<@UALICE>: " + passedOn
	require.Equal(t, "I can't tell yet."+under, last(textsIn(fs, root)), "the checklist came between the question and the answer")
	require.Equal(t, `<@UALICE>: "how long will it take?"`, quoteOf(replies(fs, root)[1]))

	write(t, b, fs, "C1", root, "UALICE", "fix issue 79 too")
	require.Equal(t, askOther, lastTold(t, fs, "UALICE"))
	require.Len(t, runs.asked, 1, "the note is the only answer")
	require.Len(t, runs.texts[run], 1)

	b = restart(b)
	b.pollOnce(t.Context())
	fs.change(t, b, root, "")
	write(t, b, fs, "C1", root, "UALICE", "and now?")
	require.NotContains(t, brief(heardBy(runs)), asked)
	runs.answer(2, "I'm on the fix.")
	b.pollOnce(t.Context())
	require.Equal(t, "I'm on the fix.\n\n"+passedOn, last(textsIn(fs, root)))
	fs.change(t, b, early, "")
	runs.update(func() {
		d := runs.details[run]
		d.Close, d.Status = new(time.Now()), string(completed)
		runs.details[run] = d
	})
	b.pollOnce(t.Context())
	b.settleUpdates(t)
	require.Contains(t, firstMessages(fs)[0].Text, "Done")
	require.Contains(t, textsIn(fs, root), replyRemoved+under)
	require.Len(t, firstMessages(fs), 1)
	require.Len(t, toldTo(fs, "UALICE"), 2, "the restart repeated the note, because no post came after it")
	require.Empty(t, talks.got(), "the channel's agent has no part in the run's thread")
}

// In the thread of a run that a request started, a message to the agent that works gets that agent's
// answer, and a request for other work gets only the note.
func TestAWorkingAgentAnswersWhereARunStarted(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	run := runs.list[0].ID
	runs.update(func() {
		d := with(atWork("implement", 1), "implement", func(s *engine.StepState) { s.TakesMessages = true })
		d.Title = "issue #78"
		runs.details[run] = d
	})
	b.pollOnce(t.Context())
	write(t, b, fs, "C1", root, "UALICE", "use the old helper instead")
	b.pollOnce(t.Context())
	write(t, b, fs, "C1", root, "UALICE", "fix issue 79 too")
	require.Equal(t, askOther, lastTold(t, fs, "UALICE"))
	require.Len(t, runs.texts[run], 1, "the run doesn't get a request for other work")
	runs.update(func() {
		d := runs.details[run]
		d.Waiting = nil
		d.MessageReports = []engine.MessageReport{{Step: "implement", Number: 1, At: time.Now().Add(time.Second), Report: "I use the old helper now."}}
		runs.details[run] = d
	})
	for range 2 {
		b = restart(b)
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"I'm on *implement*. The agent gets your message when it finishes what it's doing, if there's time.", "implement answered:\n&gt; I use the old helper now."}, textsIn(fs, root)[1:])
	require.Len(t, runs.began(), 1)
}

// TestACardGoesWithItsMessage deletes or edits a message with an open card, which quotes it. The
// bridge that posted the card is up, or another one is and has heard nothing yet.
func TestACardGoesWithItsMessage(t *testing.T) {
	for _, now := range []string{"", bot + "fix issue 79"} {
		for _, tt := range []struct{ inThread, restarts bool }{{}, {inThread: true}, {restarts: true}, {true, true}} {
			t.Run(fmt.Sprintf("%q %+v", now, tt), func(t *testing.T) {
				_, runs, b, fs := newAskStub(t)
				root := ""
				if tt.inThread {
					root = write(t, b, fs, "C1", "", "UBOB", "the build is red")
				}
				ask := write(t, b, fs, "C1", root, "UALICE", bot+"fix issue 78, the key is hunter2")
				card := cards(fs)[0]
				require.True(t, fs.has(t, "hunter2"))
				if tt.restarts {
					b = restart(b)
				}
				fs.change(t, b, ask, now)
				require.Empty(t, cards(fs))
				require.False(t, fs.has(t, "hunter2"))
				press(t, b, fs, card, "UALICE", startAction)
				require.Equal(t, askOver, lastTold(t, fs, "UALICE"))
				require.Empty(t, runs.began())
			})
		}
	}
}

// Slack refuses the read that would find the card, so the card stays until someone presses Start.
func TestACardWhoseMessageIsGoneStartsNothing(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	ask := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78, the key is hunter2")
	card := cards(fs)[0]
	limit := func(f func(fakeslack.Post) bool) {
		fs.Mu.Lock()
		defer fs.Mu.Unlock()
		fs.Limited = f
	}
	limit(func(p fakeslack.Post) bool { return p.Method == "conversations.replies" })
	fs.change(t, b, ask, "")
	require.Len(t, cards(fs), 1)
	limit(nil)
	press(t, b, fs, card, "UALICE", startAction)
	require.Equal(t, cardGone, lastTold(t, fs, "UALICE"))
	require.Empty(t, runs.began())
	require.Empty(t, cards(fs))
	require.False(t, fs.has(t, "hunter2"))
}

// In a conversation, a message needs no mention to get a card.
func TestACardOfAReplyGoesWithIt(t *testing.T) {
	_, _, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UBOB", bot+"what broke?")
	ask := write(t, b, fs, "C1", root, "UALICE", "fix issue 78, the key is hunter2")
	require.Len(t, cards(fs), 1)
	fs.change(t, restart(b), ask, "")
	require.False(t, fs.has(t, "hunter2"))
}

// Neither a message that asked for nothing nor one of the bridge's own can have a card.
func TestAChangeWithoutACardReadsNothing(t *testing.T) {
	_, _, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UBOB", "the build is red")
	reads := func() int {
		fs.Mu.Lock()
		defer fs.Mu.Unlock()
		return len(fs.Read)
	}
	before := reads()
	fs.change(t, b, root, "the build is green")
	own := func(text string) map[string]any {
		return map[string]any{"type": "message", "bot_id": fakeslack.Bot, "user": fakeslack.BotUser, "text": text, "ts": "1.2", "thread_ts": root}
	}
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "subtype": "message_changed", "channel": "C1", "ts": "1.3", "message": own("Two"), "previous_message": own("One")}))
	require.Equal(t, before, reads())
}

func TestAClickOnASettledCard(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 78?")
	card := cards(fs)[0]
	press(t, b, fs, card, "UALICE", cancelAction)
	require.Contains(t, textsIn(fs, root), "<@UALICE> cancelled this.")
	press(t, restart(b), fs, card, "UALICE", startAction)
	require.Equal(t, askOver, lastTold(t, fs, "UALICE"))
	require.Empty(t, runs.began())

	// The Workflow changed after the card.
	write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 79?")
	runs.update(func() { runs.requests["alice"][0].Version = "v2" })
	press(t, b, fs, cards(fs)[0], "UALICE", startAction)
	require.Equal(t, "I can't start that: the workflow changed since then.", lastTold(t, fs, "UALICE"))
	require.Empty(t, runs.began())
	require.Empty(t, cards(fs))

	// The channel shows the Workflow's runs no more.
	write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 80?")
	b.config.Channels = nil
	press(t, b, fs, cards(fs)[0], "UALICE", startAction)
	require.Empty(t, runs.began())
}

// TestAStartNobodyConfirmed starts a run whose answers the bridge never gets. A second press starts
// no other run, and what the card says next stays true with the run in the thread.
func TestAStartNobodyConfirmed(t *testing.T) {
	for name, tt := range map[string]struct {
		next string
		edit bool
		card string
	}{
		"start again":                      {next: startAction, card: "<@UALICE> started this."},
		"start again after a change to it": {next: startAction, edit: true, card: "<@UALICE> started this."},
		"cancel":                           {next: cancelAction, card: "<@UALICE> cancelled this."},
	} {
		t.Run(name, func(t *testing.T) {
			_, runs, b, fs := newAskStub(t)
			lose(t, b, sendTries)
			root := write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 78?")
			card := cards(fs)[0]
			press(t, b, fs, card, "UALICE", startAction)
			require.Len(t, cards(fs), 1, "alice can press again")
			if tt.edit {
				runs.update(func() { runs.requests["alice"][0].Version = "v2" })
			}
			press(t, b, fs, card, "UALICE", tt.next)
			require.Empty(t, cards(fs))
			require.Contains(t, textsIn(fs, root), tt.card)
			b.pollOnce(t.Context())
			require.Len(t, runs.began(), 1)
			require.Equal(t, root, firstMessages(fs)[0].Thread)
		})
	}
}

// TestAThreadOutlivesItsRun forgets a run that ended a day ago. Its thread is still no
// conversation, and starts no second run.
func TestAThreadOutlivesItsRun(t *testing.T) {
	talks, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	runs.update(func() {
		for id := range runs.details {
			runs.details[id] = closedAt(time.Now().Add(-2 * forgetAfter))
			runs.list[0].Status = engine.StatusOf(2)
		}
	})
	b.pollOnce(t.Context())
	runs.update(func() { runs.list = nil })
	b.pollOnce(t.Context())
	require.Zero(t, b.tracked())
	write(t, b, fs, "C1", root, "UALICE", "fix issue 79")
	require.Equal(t, talkRun, lastTold(t, fs, "UALICE"))
	require.Len(t, runs.began(), 1)
	require.Empty(t, talks.got())
}

// TestTheAskIsDeleted deletes the message that asked before the run's first message is in its
// thread. The run gets one thread of its own.
func TestTheAskIsDeleted(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	ask := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	fs.Mu.Lock()
	fs.Posts = slices.DeleteFunc(fs.Posts, func(p fakeslack.Post) bool { return p.TS == ask })
	fs.Mu.Unlock()
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	b = restart(b)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Len(t, runs.began(), 1)
	first := firstMessages(fs)
	require.Len(t, first, 1)
	require.Empty(t, first[0].Thread)
}

// TestAnAskIsOneTrace follows an ask and a press from the bridge's span to its calls, and finds
// the run in each.
func TestAnAskIsOneTrace(t *testing.T) {
	e := newTraced(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "fix", Version: "v1", Text: "fix issue <issue:number>"}}}
	write(t, e.Bridge, e.slack, "C1", "", "UALICE", bot+"fix issue 78")
	write(t, e.Bridge, e.slack, "C1", "", "UALICE", bot+"can you fix issue 79?")
	press(t, e.Bridge, e.slack, cards(e.slack)[0], "UALICE", startAction)
	require.Len(t, e.runs.began(), 2)

	spans := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	for _, span := range e.rec.Ended() {
		spans[span.SpanContext().SpanID()] = span
	}
	var starters []string
	for _, span := range spans {
		attrs := attribute.NewSet(span.Attributes()...)
		if method, _ := attrs.Value("http.request.method"); span.SpanKind() != trace.SpanKindClient || method.AsString() != http.MethodPost || !strings.Contains(fmt.Sprint(span.Attributes()), "/v1/runs/team-a/fix") {
			continue
		}
		top := span
		for up, ok := spans[top.Parent().SpanID()]; ok; up, ok = spans[top.Parent().SpanID()] {
			top = up
		}
		starters = append(starters, top.Name())
		of := attribute.NewSet(top.Attributes()...)
		run, has := of.Value("kworkflow.run")
		require.True(t, has, top.Name())
		require.Contains(t, run.AsString(), "run/team-a/fix/")
	}
	require.ElementsMatch(t, []string{"slack event", "slack interaction"}, starters)
}

// TestAnIssueLinkGetsACard asks with links whose path fits the run's input. The Workflow doesn't say
// which site its issues are on, so none starts a run by itself.
func TestAnIssueLinkGetsACard(t *testing.T) {
	for _, link := range []string{"https://github.com/A/b/issues/78|#78", "https://evil.example/a/b/issues/78", "https://gitlab.com/a/b/-/issues/78"} {
		_, runs, b, fs := newAskStub(t)
		write(t, b, fs, "C1", "", "UALICE", bot+"fix issue <"+link+">")
		require.Empty(t, runs.began(), link)
		press(t, b, fs, cards(fs)[0], "UALICE", startAction)
		began := runs.began()
		require.Len(t, began, 1, link)
		require.Equal(t, map[string]any{"issue": 78.0, "repo": "a/b"}, began[0].Input)
	}
}

// TestANearMissGoesToTheAgent sends what is almost a request. The agent knows the phrases, and its
// reply says which one was meant and that nothing started, even if the agent claims a start and the
// bridge restarted in between.
func TestANearMissGoesToTheAgent(t *testing.T) {
	const near = hintNear + "`fix issue &lt;issue&gt;`._"
	talks, runs, b, fs := newAskStub(t)
	const goOn = "\n\n_Reply in this thread to go on._"
	for text, hint := range map[string]string{
		"fix issus 78":                           near + goOn,
		"fix <https://github.com/a/b/issues/78>": near + goOn,
		"can you fix 78 please":                  near + goOn,
		"why is the build red?":                  hintCalled,
	} {
		root := write(t, b, fs, "C1", "", "UALICE", bot+text)
		require.Equal(t, []string{"fix issue <issue>", "audit <repo>"}, talks.around[len(talks.around)-1].Requests)
		b = restart(b)
		talks.end(says("I started a run."))
		settle(t, b)
		require.Equal(t, []string{"I started a run." + hint}, textsIn(fs, root), text)
	}
	require.Empty(t, runs.began())
	require.Empty(t, toldTo(fs, "UALICE"))
}

// TestOneThreadKeepsOneRunAfterALostAnswer has two people ask in one thread. The inbox started a run
// for the first, and its answers got lost.
func TestOneThreadKeepsOneRunAfterALostAnswer(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	lose(t, b, sendTries)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	require.Equal(t, askUnsure, lastTold(t, fs, "UALICE"))
	write(t, b, fs, "C1", root, "UBOB", bot+"audit a/b")
	require.Equal(t, askWaits, lastTold(t, fs, "UBOB"))
	write(t, b, fs, "C1", root, "UBOB", bot+"can you audit a/b?")
	require.Empty(t, cards(fs))
	require.Len(t, runs.began(), 1)

	// Slack delivers alice's request again, after the Workflow changed.
	runs.update(func() { runs.requests["alice"][0].Version = "v2" })
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": bot + "fix issue 78", "ts": root}))
	require.Len(t, toldTo(fs, "UALICE"), 1, "a note that it didn't start would be false")
	b.pollOnce(t.Context())
	require.Len(t, runs.began(), 1)
	require.Equal(t, root, firstMessages(fs)[0].Thread)
	require.Len(t, toldTo(fs, "UBOB"), 2, "one note for each of bob's messages")
	require.Empty(t, runs.texts, "bob was told that his requests went nowhere")
}

// TestOneMessageGetsOneNote writes in a run's thread before the bridge has read that thread, and has
// Slack deliver a message again.
func TestOneMessageGetsOneNote(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	for i, text := range []string{"fix issue 79", "status", "stop", "fix issue 79 has the same cause"} {
		ts := write(t, b, fs, "C1", root, "UALICE", text)
		b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": text, "ts": ts, "thread_ts": root}))
		require.Len(t, toldTo(fs, "UALICE"), i+1, text)
	}
	const text = "fix issue 78 with fewer changes"
	ts := write(t, b, fs, "C1", root, "UALICE", text)
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": text, "ts": ts, "thread_ts": root}))
	b.pollOnce(t.Context())
	require.Len(t, toldTo(fs, "UALICE"), 4)
	require.Contains(t, last(textsIn(fs, root)), passedOn)
	for _, texts := range runs.texts {
		require.Len(t, texts, 1)
	}
}

// TestAConversationKeepsOneRun asks for a second run after the first one is over and forgotten,
// while the bridge still follows the conversation.
func TestAConversationKeepsOneRun(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"what broke?")
	write(t, b, fs, "C1", root, "UALICE", "fix issue 78")
	b.pollOnce(t.Context())
	runs.update(func() {
		for id := range runs.details {
			runs.details[id] = closedAt(time.Now().Add(-2 * forgetAfter))
			runs.list[0].Status = completed
		}
	})
	b.pollOnce(t.Context())
	runs.update(func() { runs.list = nil })
	b.pollOnce(t.Context())
	require.Zero(t, b.tracked())
	require.NotZero(t, b.following())
	for _, text := range []string{"fix issue 79", "can you fix issue 79?"} {
		write(t, b, fs, "C1", root, "UALICE", text)
		require.Equal(t, askTaken, lastTold(t, fs, "UALICE"))
	}
	require.Len(t, runs.began(), 1)
	require.Empty(t, cards(fs))
}

// TestASecondAskGetsTheOpenRun asks three ways for work that is under way.
func TestASecondAskGetsTheOpenRun(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	runs.keyed = true
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	link := "This is <" + b.permalink("C1", root, root) + "|already under way>, so I started nothing new."

	second := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	require.Equal(t, link, lastTold(t, fs, "UALICE"))
	asked := write(t, b, fs, "C1", "", "UALICE", bot+"can you fix issue 78?")
	press(t, b, fs, cards(fs)[0], "UALICE", startAction)
	require.Empty(t, cards(fs))
	require.Equal(t, link, lastTold(t, fs, "UALICE"))
	require.Len(t, toldTo(fs, "UALICE"), 2)
	require.Equal(t, []string{cardOver}, textsIn(fs, asked), "the link is only for alice")
	b.pollOnce(t.Context())
	require.Len(t, runs.began(), 1)
	require.Len(t, firstMessages(fs), 1)
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ResponseURL = "T1", "UALICE", `start team-a/fix {"issue": 78, "repo": "a/b"}`, "/kw", fs.URL+"/response"
	runs.update(func() { runs.requests["alice"][0].Version = "" })
	b.HandleCommand(t.Context(), cmd)
	require.Contains(t, last(fs.CommandReplies()), link)
	runs.update(func() { runs.requests["alice"][0].Version = "v1" })

	// The second thread isn't the run's.
	write(t, b, fs, "C1", second, "UALICE", bot+"fix issue 79")
	require.Len(t, runs.began(), 2)
}

// TestARedeliveredReplyIsNoOtherWork delivers a reply that started a run again.
func TestARedeliveredReplyIsNoOtherWork(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UBOB", "the build is red")
	ask := write(t, b, fs, "C1", root, "UALICE", bot+"fix issue 78")
	b.pollOnce(t.Context())
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": bot + "fix issue 78", "ts": ask, "thread_ts": root}))
	require.Len(t, runs.began(), 1)
	require.Empty(t, runs.texts)
	require.Empty(t, toldTo(fs, "UALICE"))
}

// TestARequestInARunsThread asks for other work where a run already is. Each message gets one answer:
// a note that the run didn't get it, or whatever the run answers.
func TestARequestInARunsThread(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	b.pollOnce(t.Context())
	runs.requests["alice"] = append(runs.requests["alice"], inbox.RequestItem{Workflow: "look", Version: "v1", Text: "research <topic:text>"})
	for text, tt := range map[string]struct {
		note string
		pass bool
	}{
		"research the second option":                  {"", true},
		"fix issue 79":                                {askOther, false},
		bot + "can you fix issue 79?":                 {askOther, false},
		"fix issue 79 has the same cause":             {askOther, false},
		"fix issue 78 again?":                         {"", true},
		"fix issue 78 properly, the tests were flaky": {"", true},
		"fix issues like this one too":                {"", true},
		"fix issue":                                   {"", true},
	} {
		told, passed := len(toldTo(fs, "UALICE")), 0
		for _, texts := range runs.texts {
			passed += len(texts)
		}
		write(t, b, fs, "C1", root, "UALICE", text)
		if tt.note != "" {
			require.Equal(t, tt.note, lastTold(t, fs, "UALICE"), text)
			told++
		}
		require.Len(t, toldTo(fs, "UALICE"), told, text)
		if tt.pass {
			passed++
		}
		now := 0
		for _, texts := range runs.texts {
			now += len(texts)
		}
		require.Equal(t, passed, now, text)
	}
	require.Len(t, runs.began(), 1)

	// A restart tells alice nothing again, and sends the run nothing.
	b.pollOnce(t.Context())
	told := len(toldTo(fs, "UALICE"))
	b = restart(b)
	b.pollOnce(t.Context())
	require.Len(t, toldTo(fs, "UALICE"), told)
	write(t, b, fs, "C1", root, "UALICE", "fix issue 78 with fewer changes")
	require.Len(t, toldTo(fs, "UALICE"), told, "the bridge still knows what the run is about")
}

func TestARequestWhereATriggerStartedTheRun(t *testing.T) {
	for name, tt := range map[string]struct {
		run, workflow, title, text string
		pass                       bool
	}{
		"more about its work":                      {"run/team-a/fix/gh-78", "fix", "issue #78: login loops", "fix issue 78 with fewer changes", true},
		"only the request":                         {"run/team-a/fix/gh-78", "fix", "issue #78: login loops", "fix issue 78", false},
		"another issue":                            {"run/team-a/fix/gh-78", "fix", "issue #78: login loops", "fix issue 79 has the same cause", false},
		"a longer number":                          {"run/team-a/fix/gh-78", "fix", "issue #780: login loops", "fix issue 78 with fewer changes", false},
		"another Workflow":                         {"run/team-a/fix/gh-78", "review", "issue #78: login loops", "fix issue 78 with fewer changes", false},
		"a name with punctuation, in another case": {"run/team-a/fix/gh-78", "fix", "ENG-42 in org/name: login loops", "patch eng-42 in org/name with fewer changes", true},
		"part of a name":                           {"run/team-a/fix/gh-78", "fix", "ENG-421 in org/name: login loops", "patch ENG-42 in org/name with fewer changes", false},
		"a run without a title":                    {"run/team-a/fix/gh-78", "fix", "", "fix issue 78 with fewer changes", false},
	} {
		t.Run(name, func(t *testing.T) {
			_, runs, b, fs := newAskStub(t)
			runs.requests["alice"] = append(runs.requests["alice"], inbox.RequestItem{Workflow: "fix", Version: "v1", Text: "patch <ticket> in <repo>"})
			runs.update(func() {
				runs.list = []inbox.RunItem{{ID: tt.run, Status: engine.ExecutionRunning, Start: oldStart}}
				d := atWork("implement", 1)
				d.Title, d.Workflow = tt.title, tt.workflow
				runs.details[tt.run] = d
			})
			b.pollOnce(t.Context())
			write(t, b, fs, "C1", bridgeThreads(fs)[0].TS, "UALICE", tt.text)
			if tt.pass {
				require.Len(t, runs.texts[tt.run], 1)
				require.Empty(t, toldTo(fs, "UALICE"))
				return
			}
			require.Empty(t, runs.texts[tt.run])
			require.Equal(t, askOther, lastTold(t, fs, "UALICE"))
		})
	}
}

func TestAReplyGoesToTheRunWhenItCantBeRead(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	const run = "run/team-a/fix/gh-78"
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: run, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[run] = atWork("implement", 1)
	})
	b.pollOnce(t.Context())
	runs.update(func() { runs.unreadable = true })
	write(t, b, fs, "C1", bridgeThreads(fs)[0].TS, "UALICE", "fix issue 78 with fewer changes")
	require.Len(t, runs.texts[run], 1)
	require.Empty(t, toldTo(fs, "UALICE"))
}
