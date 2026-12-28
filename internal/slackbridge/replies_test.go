package slackbridge

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// answered are the timestamps of the replies that posts answer, one for each answer.
func answered(fs *fakeSlack) []string {
	var out []string
	for _, p := range fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" && p.Bot == "" }) {
		replies, _ := p.Metadata.EventPayload["replies"].([]any)
		for _, ts := range replies {
			out = append(out, ts.(string))
		}
	}
	return out
}

// replied is a bridge that follows one run in stage implement, whose agent works, and the
// timestamp of the run's thread. Bob is mapped too, and may do nothing.
func replied(t *testing.T) (*stubInbox, *Bridge, *fakeSlack, string) {
	s, b, fs, _ := newStub(t)
	b.config.People["slack:T1/UBOB"] = Person{User: "bob"}
	wrapInbox(t, b, func(r *http.Request) int {
		if r.Method == http.MethodPost && r.Header.Get("Impersonate-User") == "bob" {
			return http.StatusForbidden
		}
		return 0
	})
	s.open(atWork("implement", 1))
	b.pollOnce(t.Context())
	return s, b, fs, bridgeThreads(fs)[0].TS
}

// change edits the stub's run.
func (s *stubInbox) change(f func(d *inbox.RunDetail)) {
	s.update(func() {
		d := s.details[stubRun]
		f(&d)
		s.details[stubRun] = d
	})
}

// close ends the stub's run with status and its unread messages.
func (s *stubInbox) close(status engine.ExecutionStatus) {
	s.change(func(d *inbox.RunDetail) {
		end := closedAt(time.Now())
		end.Status, end.Messages, end.Waiting, end.Agent, end.MessageReports = string(status), d.Messages, d.Waiting, d.Agent, d.MessageReports
		*d = end
	})
}

// said are the texts of the bridge's posts in the run's thread.
func said(fs *fakeSlack) []string { return textsIn(fs, bridgeThreads(fs)[0].TS) }

func last(texts []string) string { return texts[len(texts)-1] }

// stopOn is the Stop button on p, or nil.
func stopOn(p fakeslack.Post) *slack.ButtonBlockElement {
	for _, block := range p.Blocks.BlockSet {
		if actions, ok := block.(*slack.ActionBlock); ok {
			return actions.Elements.ElementSet[0].(*slack.ButtonBlockElement)
		}
	}
	return nil
}

// clickStop is user confirming the Stop button on p.
func clickStop(t *testing.T, b *Bridge, p fakeslack.Post, user string) {
	t.Helper()
	button := stopOn(p)
	require.NotNil(t, button)
	var cb slack.InteractionCallback
	cb.Type, cb.Team.ID, cb.User.ID = slack.InteractionTypeBlockActions, "T1", user
	cb.Container.ChannelID, cb.Container.MessageTs, cb.Container.ThreadTs = p.Channel, p.TS, p.Thread
	cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: button.ActionID, Value: button.Value}}
	b.HandleInteraction(t.Context(), cb)
}

func TestEveryReplyGetsAnAnswer(t *testing.T) {
	const waits = " I'll pass your message to the next agent that starts."
	question := inbox.TaskItem{ID: stubRun + "/s/implement/v1/h", Kind: engine.KindQuestion, Title: "Which one?"}
	// The channel's reader can't see this approval's task.
	discussed := atStage("approve_plan", ir.KindApproval, 1)
	discussed.Steps[0].MessagesTo = "plan"
	event, reviews, limit := atStage("checks", ir.KindWaitEvent, 1), atStage("review", ir.KindParallel, 1), atStage("checks", ir.KindWaitEvent, 1)
	event.Steps[0].MessagesTo, reviews.Steps[0].MessagesTo, limit.HistoryFull = "implement", "implement", true
	stopping := atWork("implement", 1)
	stopping.Stopping = true
	described := atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A"))
	described.Descriptions = map[string]string{"approve_plan": "Approve the plan"}
	paused := atStage("implement", ir.KindAgent, 1, question)
	listens := atWork("implement", 1)
	listens.Steps[0].TakesMessages = true
	failed := atWork("implement", 1)
	failed.Steps[0].Agents, failed.Steps[0].Retries = 0, &engine.Retries{Count: 1, Next: time.Now()}
	ending := atWork("implement", 1)
	ending.Steps[0].Agents, ending.Steps[0].Ending = 0, 1
	between := running("implement")
	between.Steps[0].Status = engine.StatusSucceeded
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"an agent works":                 {atWork("implement", 1), "I'm on *implement*." + waits},
		"an agent takes messages":        {listens, "I'm on *implement*. The agent gets your message when it finishes what it's doing, if there's time."},
		"it works again":                 {atWork("implement", 2), "I'm on *implement* (2nd time)." + waits},
		"an agent waits for someone":     {paused, "I'm on *implement*, and I'm waiting for an answer. A reply here doesn't give it." + waits},
		"it ends its last agent":         {ending, "I'm on *implement*. I'm wrapping up my last try before I go on." + waits},
		"it tries again":                 {failed, "I'm on *implement*. That failed, and I'll try again soon." + waits},
		"an approval":                    {described, "I'm waiting for a decision: *Approve the plan*. A reply here doesn't decide it." + waits},
		"an approval that takes replies": {discussed, discussing},
		"an event":                       {atStage("checks", ir.KindWaitEvent, 1), "I'm waiting for an event: *checks*." + waits},
		"a wait that takes replies":      {event, "The agent for implement gets your message now."},
		"reviewers work":                 {reviews, "I'm on *review*. An agent gets your message when *review* is done."},
		"messages send it back no more":  {limit, "I'm waiting for an event: *checks*. I can't go back to an agent for messages any more, so I'll keep your message for the next step that takes messages."},
		"no step runs":                   {between, "I'm between two steps." + waits},
		"it is stopping":                 {stopping, "I'm stopping. What I've already started can go on for a while. I start no more agents, so none will read your message."},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, root := replied(t)
			s.update(func() { s.details[stubRun] = tt.run })
			ts := write(t, b, fs, "C1", root, "UALICE", "What's the status?")
			b.pollOnce(t.Context())
			b.pollOnce(t.Context())
			require.Equal(t, []string{ts}, answered(fs))
			require.Equal(t, 1, count(said(fs), tt.want), "%q", said(fs))
			require.Empty(t, fs.Sent(func(p fakeslack.Post) bool { return p.Method == "reactions.add" || p.Method == "chat.postEphemeral" }))
		})
	}
}

// TestAReplyThatClosedAnApproval has the answer once the agent works on the reply, and once
// someone stops the run then.
func TestAReplyThatClosedAnApproval(t *testing.T) {
	for stopping, want := range map[bool]string{
		false: "I'm on *plan* (2nd time). The agent has your message. After that, I'll ask for the decision again.",
		true:  "I'm stopping. What I've already started can go on for a while. The agent has your message.",
	} {
		s, b, fs, root := replied(t)
		write(t, b, fs, "C1", root, "UALICE", "why?")
		s.change(func(d *inbox.RunDetail) {
			d.Steps, d.Stopping, d.Waiting = atWork("plan", 2).Steps, stopping, nil
			d.Steps[0].Back = &engine.Return{From: "approve_plan", Status: engine.StatusReplied}
			d.Steps = append(d.Steps, engine.StepState{Name: "approve_plan", Kind: ir.KindApproval, Status: engine.StatusReplied, Times: 1})
		})
		b.pollOnce(t.Context())
		require.Equal(t, want, last(said(fs)))
	}
}

func TestQuickRepliesGetOneAnswer(t *testing.T) {
	s, b, fs, root := replied(t)
	var sent []string
	for _, text := range []string{"skip the docs", "and the tests"} {
		sent = append(sent, write(t, b, fs, "C1", root, "UALICE", text))
	}
	s.change(func(d *inbox.RunDetail) { d.Waiting = nil })
	sent = append(sent, write(t, b, fs, "C1", root, "UALICE", "still there?"),
		write(t, b, fs, "C1", root, "UBOB", "me too"), write(t, b, fs, "C1", root, "UBOB", "me too!"))
	b.pollOnce(t.Context())
	require.Equal(t, []string{
		"I'm on *implement*. The agent has 2 of your messages. I'll pass 1 of your messages to the next agent that starts. " +
			"<@UBOB>, I can't take messages from you here."}, said(fs))
	require.Equal(t, sent, answered(fs))

	// Slack delivers an event again when it saw no acknowledgement.
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": "still there?", "ts": sent[2], "thread_ts": root}))
	b.pollOnce(t.Context())
	require.Len(t, said(fs), 1)
	require.Len(t, s.texts[stubRun], 3)
}

// An agent of a fan-out took the second message, and the one that had the first message failed.
func TestAReplyThatAnAgentHasWhileAnEarlierOneWaits(t *testing.T) {
	s, b, fs, root := replied(t)
	write(t, b, fs, "C1", root, "UALICE", "skip the docs")
	b.pollOnce(t.Context())
	write(t, b, fs, "C1", root, "UALICE", "and the tests")
	s.change(func(d *inbox.RunDetail) { d.Waiting = []int{1} })
	b.pollOnce(t.Context())
	require.Equal(t, "I'm on *implement*. The agent has your message.", last(said(fs)))
}

// TestAnAnswerWaitsForAReadThatHasTheMessage polls with a read of the run from before it took
// the message.
func TestAnAnswerWaitsForAReadThatHasTheMessage(t *testing.T) {
	s, b, fs, root := replied(t)
	write(t, b, fs, "C1", root, "UALICE", "how far?")
	s.change(func(d *inbox.RunDetail) { d.Messages, d.Waiting = 0, nil })
	b.pollOnce(t.Context())
	require.Empty(t, answered(fs))
	s.change(func(d *inbox.RunDetail) { d.Messages = 1 })
	b.pollOnce(t.Context())
	require.Equal(t, "I'm on *implement*. The agent has your message.", last(said(fs)))
}

func TestAnAnswerSlackRefusedIsPostedLater(t *testing.T) {
	_, b, fs, root := replied(t)
	ts := write(t, b, fs, "C1", root, "UALICE", "how far?")
	fs.refuse(func(p fakeslack.Post) bool { return strings.HasPrefix(p.Text, "I'm on") })
	b.pollOnce(t.Context())
	require.Empty(t, answered(fs))
	fs.refuse(nil)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{ts}, answered(fs))
}

// The post that says how a run ended also answers the replies nothing had answered, so no later
// post says that the run has them.
func TestARunEndsWithRepliesToAnswer(t *testing.T) {
	s, b, fs, root := replied(t)
	first := write(t, b, fs, "C1", root, "UALICE", "one more thing")
	s.close(completed)
	late := write(t, b, fs, "C1", root, "UALICE", "hello?")
	b.pollOnce(t.Context())
	require.Equal(t, "I'm done. 1 message still waited for an agent. I can't pass on messages any more.", last(said(fs)))
	require.Equal(t, []string{first, late}, answered(fs))

	write(t, b, fs, "C1", root, "UALICE", "are you sure?")
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, "This is over. I can't pass on messages any more.", last(said(fs)))
	require.Len(t, said(fs), 2)
	require.Len(t, answered(fs), 3)
	b.statuses.settle(t.Context())
	require.Empty(t, fs.ShownStatuses())
}

// A run can take a message and close before the bridge's inbox call returns, while a poll posts
// the end.
func TestAnAnswerThatLosesTheRaceWithTheEnd(t *testing.T) {
	s, b, fs, _ := replied(t)
	s.close(completed)
	b.pollOnce(t.Context())
	b.mu.Lock()
	b.owed[stubRun] = []reply{{ts: "1.1", user: "UALICE", number: 1}}
	b.mu.Unlock()
	b.pollOnce(t.Context())
	require.Equal(t, "This is over. I may have ended before an agent read your message.", last(said(fs)))
}

func TestTheBridgeGivesUpOnAnAnswerAfterTheEnd(t *testing.T) {
	s, b, fs, root := replied(t)
	s.close(completed)
	b.pollOnce(t.Context())
	write(t, b, fs, "C1", root, "UALICE", "hello?")
	fs.refuse(func(p fakeslack.Post) bool { return strings.HasPrefix(p.Text, "This is over.") })
	for range maxCloseTries {
		b.pollOnce(t.Context())
	}
	fs.refuse(nil)
	b.pollOnce(t.Context())
	require.Empty(t, answered(fs))
	require.Empty(t, b.owed)
}

// While no bridge runs, people reply. The bridge that starts next answers each reply once, but
// not one that the old bridge answered or whose writer isn't mapped, and it refuses none from before
// the old bridge's last post.
func TestRepliesWhileNoBridgeRan(t *testing.T) {
	s, old, fs, root := replied(t)
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UBOB", Text: "me too", Bot: fakeslack.Human})
	answeredBefore := write(t, old, fs, "C1", root, "UALICE", "skip the docs")
	old.pollOnce(t.Context())
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UEVE", Text: "let me in", Bot: fakeslack.Human})
	missed := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "use the helper", Bot: fakeslack.Human})

	b := restart(old)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{answeredBefore, missed}, answered(fs))
	require.Equal(t, map[string]string{"C1/" + answeredBefore: "skip the docs", "C1/" + missed: "use the helper"}, s.texts[stubRun])
	require.Equal(t, "I'm on *implement*. I'll pass your message to the next agent that starts.", last(said(fs)))

	restart(b).pollOnce(t.Context())
	require.Len(t, answered(fs), 2)
}

// The run can have the reply, because the old bridge can stop after it sent the reply and before it
// answered.
func TestARepliedRunEndsWhileNoBridgeRuns(t *testing.T) {
	s, old, fs, root := replied(t)
	s.close(completed)
	missed := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "use the helper", Bot: fakeslack.Human})
	b := restart(old)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{"I'm done. " + unsure}, said(fs))
	require.Equal(t, []string{missed}, answered(fs))

	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "thanks!", Bot: fakeslack.Human})
	b = restart(b)
	b.pollOnce(t.Context())
	b.settleUpdates(t)
	require.Equal(t, []string{missed}, answered(fs), "a finished thread gets no more posts at a restart")
	require.Nil(t, stopOn(bridgeThreads(fs)[0]))
}

// An older bridge refused three replies in private, and stopped before it sent another. The bridge
// after it refuses none of them in the thread, and passes that one on.
func TestOldRefusalsStayPrivate(t *testing.T) {
	s, b, fs, _ := newStub(t)
	b.config.People["slack:T1/UBOB"] = Person{User: "bob"}
	wrapInbox(t, b, func(r *http.Request) int {
		if r.Header.Get("Impersonate-User") == "bob" {
			return http.StatusForbidden
		}
		return 0
	})
	posted := func(key, thread, text string) string {
		return fs.Add(fakeslack.Post{Channel: "C1", Thread: thread, Text: text,
			Metadata: slack.SlackMetadata{EventType: metaType, EventPayload: map[string]any{"run": stubRun, "key": key}}})
	}
	root := posted(openKey, "", "I've started on w.")
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UBOB", Text: "also do X", Bot: fakeslack.Human})
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Bot: fakeslack.Human})
	posted("stage/implement/1", root, "Now: *implement*.")
	lost := fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "use the helper", Bot: fakeslack.Human})
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UBOB", Text: "and Y", Bot: fakeslack.Human})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atWork("implement", 1)
	})
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{"Now: *implement*.", "I'm on *implement*. I'll pass your message to the next agent that starts."}, said(fs))
	require.Equal(t, []string{lost}, answered(fs))
	require.Empty(t, fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" }))
}

func TestAReplyThatAnOlderBridgeSentGetsNoAnswer(t *testing.T) {
	s, old, fs, root := replied(t)
	s.update(func() { s.oldReceipts = true })
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "skip the docs", Bot: fakeslack.Human})
	b := restart(old)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Empty(t, said(fs))
}

func TestAStopAfterTheEndLeavesNoStatus(t *testing.T) {
	s, b, fs, root := replied(t)
	write(t, b, fs, "C1", root, "UALICE", "stop")
	s.close(completed)
	b.pollOnce(t.Context())
	b.statuses.settle(t.Context())
	clickStop(t, b, toldTo(fs, "UALICE")[0], "UALICE")
	b.statuses.settle(t.Context())
	require.Empty(t, fs.ShownStatuses())
	require.Equal(t, 1, toldAlice(fs, "I'm done."))
}

// TestAStopBeforeTheThreadIsRead stops a run whose thread a restarted bridge hasn't read yet.
func TestAStopBeforeTheThreadIsRead(t *testing.T) {
	s, old, fs, _ := replied(t)
	clickStop(t, restart(old), bridgeThreads(fs)[0], "UALICE")
	require.Equal(t, []string{stubRun + " as alice"}, s.canceled)
	require.Empty(t, toldTo(fs, "UALICE"))
}

func TestWaysToSayStop(t *testing.T) {
	s, b, fs, root := replied(t)
	texts := []string{"Stop!", "stop it", "Please stop.", "stop please", "cancel"}
	for _, text := range texts {
		write(t, b, fs, "C1", root, "UALICE", text)
	}
	require.Len(t, toldTo(fs, "UALICE"), len(texts))
	require.Empty(t, s.texts[stubRun])
	require.Empty(t, s.canceled, "the words only ask")
}

// TestAReplyBeforeTheThreadIsRead writes in a thread that the bridge has found and couldn't
// read yet.
func TestAReplyBeforeTheThreadIsRead(t *testing.T) {
	s, old, fs, root := replied(t)
	b := restart(old)
	fs.refuse(func(p fakeslack.Post) bool { return p.Method == "conversations.replies" })
	b.pollOnce(t.Context())
	write(t, b, fs, "C1", root, "UALICE", "status")
	ts := write(t, b, fs, "C1", root, "UALICE", "skip the docs")
	require.Equal(t, 1, toldAlice(fs, "I'm on *implement*."))
	fs.refuse(nil)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, []string{ts}, answered(fs))
	require.Len(t, s.texts[stubRun], 1)
}

func TestTheWordStatus(t *testing.T) {
	s, b, fs, root := replied(t)
	for _, text := range []string{"status", "Status?", mention + "status"} {
		write(t, b, fs, "C1", root, "UALICE", text)
	}
	require.Equal(t, 3, toldAlice(fs, "I'm on *implement*."))
	write(t, b, fs, "C1", root, "UEVE", "status")
	require.Contains(t, toldTo(fs, "UEVE")[0].Text, "can't match your Slack account")

	fs.refuse(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" })
	sent := []string{write(t, b, fs, "C1", root, "UALICE", "status"), write(t, b, fs, "C1", root, "UALICE", "stop")}
	b.pollOnce(t.Context())
	require.Equal(t, "I'm on *implement*. <@UALICE>, "+noNote+" <@UALICE>, "+noAsk, last(said(fs)))
	require.Equal(t, sent, answered(fs))
	for _, p := range fs.Sent(func(p fakeslack.Post) bool { return p.Thread == root }) {
		require.Nil(t, stopOn(p), "a button in the thread would stay after the run")
	}
	fs.refuse(nil)

	s.update(func() { delete(s.details, stubRun) })
	write(t, b, fs, "C1", root, "UALICE", "status")
	require.Equal(t, 1, toldAlice(fs, noStatus))
	write(t, b, fs, "C1", root, "UALICE", "stop")
	require.Equal(t, 1, toldAlice(fs, askStop), "a run nobody can read may still stop")
	s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
	write(t, b, fs, "C1", root, "UALICE", "status")
	write(t, b, fs, "C1", root, "UALICE", "stop")
	require.Equal(t, 2, toldAlice(fs, "I'm done."))
	require.Empty(t, s.texts, "the run gets no message")
}

// A bridge that was down answers the words written since its last post, and no older ones.
func TestAWordWhileNoBridgeRan(t *testing.T) {
	s, old, fs, root := replied(t)
	write(t, old, fs, "C1", root, "UALICE", "stop")
	write(t, old, fs, "C1", root, "UALICE", "skip the docs")
	old.pollOnce(t.Context())
	require.Equal(t, 1, toldAlice(fs, askStop))
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: "status", Bot: fakeslack.Human})
	b := restart(old)
	b.pollOnce(t.Context())
	require.Equal(t, 1, toldAlice(fs, askStop))
	require.Equal(t, 1, toldAlice(fs, "I'm on *implement*."))
	require.Empty(t, s.canceled)
}

func TestAPersonStopsARun(t *testing.T) {
	for name, stop := range map[string]func(b *Bridge, fs *fakeSlack, root string){
		"the button": func(b *Bridge, fs *fakeSlack, _ string) {
			require.NotNil(t, stopOn(bridgeThreads(fs)[0]).Confirm, "Slack asks first")
			clickStop(t, b, bridgeThreads(fs)[0], "UALICE")
		},
		"the word": func(b *Bridge, fs *fakeSlack, root string) {
			write(t, b, fs, "C1", root, "UALICE", "Stop.")
			clickStop(t, b, toldTo(fs, "UALICE")[0], "UALICE")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, root := replied(t)
			write(t, b, fs, "C1", root, "UALICE", "stop")
			require.Equal(t, 1, toldAlice(fs, askStop))
			require.Empty(t, s.canceled, "the word only asks")
			fs.Mu.Lock()
			fs.Posts = slices.DeleteFunc(fs.Posts, func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" })
			fs.Mu.Unlock()

			stop(b, fs, root)
			require.Equal(t, []string{stubRun + " as alice"}, s.canceled)
			require.Empty(t, s.texts)
			b.pollOnce(t.Context())
			s.change(func(d *inbox.RunDetail) { d.Stopping = true })
			b.pollOnce(t.Context())

			clickStop(t, b, bridgeThreads(fs)[0], "UALICE")
			require.Equal(t, 1, toldAlice(fs, "<@UALICE> asked me to stop, so I'm stopping. "+keepsOn))
			require.Len(t, s.canceled, 1)
			write(t, b, fs, "C1", root, "UALICE", "are you there?")
			s.close(statusCanceled)
			// The thread says who stopped the run after a restart too.
			b = restart(b)
			b.pollOnce(t.Context())
			b.pollOnce(t.Context())
			require.Equal(t, []string{
				"<@UALICE> asked me to stop, so I'm stopping. What I've already started can go on for a while.",
				"I've stopped, as <@UALICE> asked. 1 message still waited for an agent. " + unsure}, said(fs))
			b.settleUpdates(t)
			opening := bridgeThreads(fs)[0]
			require.Nil(t, stopOn(opening))
			require.Contains(t, opening.Text, "\nStopped, <!date")
			require.Len(t, opening.Blocks.BlockSet, 1)
		})
	}
}

// Alice presses Stop on a run that someone is stopping through the inbox's API.
func TestSomeoneElseStoppedTheRun(t *testing.T) {
	s, b, fs, _ := replied(t)
	s.change(func(d *inbox.RunDetail) { d.Stopping = true })
	clickStop(t, b, bridgeThreads(fs)[0], "UALICE")
	require.Equal(t, 1, toldAlice(fs, "I'm stopping. "+keepsOn))
	require.Empty(t, s.canceled)
	b.pollOnce(t.Context())
	s.close(statusCanceled)
	b.pollOnce(t.Context())
	require.Equal(t, []string{"This was canceled, so I've stopped."}, said(fs))
}

// The poll after Alice's Stop reads the run from before it.
func TestAStopAfterTheRunIsRead(t *testing.T) {
	_, b, fs, root := replied(t)
	write(t, b, fs, "C1", root, "UALICE", "use the helper")
	clickStop(t, b, bridgeThreads(fs)[0], "UALICE")
	b.pollOnce(t.Context())
	require.Equal(t, "<@UALICE> asked me to stop, so I'm stopping. "+keepsOn+" I start no more agents, so none will read your message.", last(said(fs)))
}

func TestOnlyALoneWordIsForTheBridge(t *testing.T) {
	s, b, fs, root := replied(t)
	texts := []string{"don't stop", "stop the docs", "cancel the docs", "What's the status?", "the status code is wrong"}
	for _, text := range texts {
		write(t, b, fs, "C1", root, "UALICE", text)
	}
	require.Empty(t, toldTo(fs, "UALICE"))
	require.Len(t, s.texts[stubRun], len(texts))
}

func TestAPersonWhoMayNotStopARun(t *testing.T) {
	s, b, fs, _ := replied(t)
	clickStop(t, b, bridgeThreads(fs)[0], "UBOB")
	require.Contains(t, toldTo(fs, "UBOB")[0].Text, "Only people who may send messages here can stop me.")
	clickStop(t, b, bridgeThreads(fs)[0], "UEVE")
	require.Contains(t, toldTo(fs, "UEVE")[0].Text, "can't match your Slack account")
	b.pollOnce(t.Context())
	require.Empty(t, said(fs))
	require.Empty(t, s.canceled)

	s.close(completed)
	clickStop(t, b, bridgeThreads(fs)[0], "UALICE")
	require.Equal(t, 1, toldAlice(fs, "I'm done."))
	b.pollOnce(t.Context())
	require.Equal(t, "I'm done.", last(said(fs)))
}

func TestARefusedReplyNamesNoAccount(t *testing.T) {
	for status, want := range map[int]string{
		http.StatusServiceUnavailable:    "I don't know whether I got your message. If nothing comes of it, send it again.",
		http.StatusNotFound:              "I couldn't take your message: this is long over, or you don't have access to it.",
		http.StatusForbidden:             "I can't take messages from you here.",
		http.StatusTooManyRequests:       "too many messages wait for an agent, so I didn't pass yours on. Send it again later.",
		http.StatusRequestEntityTooLarge: "your message is over 4 KiB, so I didn't pass it on. Send it as shorter messages.",
		http.StatusBadRequest:            "I couldn't take your message.",
	} {
		require.Equal(t, want, messageRefusal(&inboxError{status: status, message: "alice@example.com may not"}))
	}
	for _, status := range []int{503, 404, 403, 409, 400} {
		require.NotContains(t, stopRefusal(&inboxError{status: status, message: "alice@example.com may not"}), "example")
	}
}

// A run that has taken all the messages it can says so, and the bridge doesn't take that for the
// run's end.
func TestAFullRun(t *testing.T) {
	s, b, fs, _ := replied(t)
	s.change(func(d *inbox.RunDetail) { d.Messages = engine.MaxMessages })
	b.mu.Lock()
	b.owed[stubRun] = []reply{{ts: "1.1", user: "UALICE", late: true}}
	b.mu.Unlock()
	b.pollOnce(t.Context())
	require.Equal(t, "I'm on *implement*. I can't pass on messages any more.", last(said(fs)))
}
