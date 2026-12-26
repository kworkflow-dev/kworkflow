package thread

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

func refusedFor(why chat.Reason) chattest.Fault {
	return chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: why}}
}

// TestAnAnswerThatNobodyCanPost has its writer hear so in private, and the next answer come.
func TestAnAnswerThatNobodyCanPost(t *testing.T) {
	for name, tt := range map[string]struct {
		faults []chattest.Fault
		split  int
		shown  []string
	}{
		"the content":     {faults: []chattest.Fault{refusedFor(chat.Content)}},
		"the call":        {faults: []chattest.Fault{refusedFor(chat.Invalid)}},
		"the size":        {faults: []chattest.Fault{refusedFor(chat.TooLarge)}},
		"the second part": {faults: []chattest.Fault{{}, refusedFor(chat.Content)}, split: 1, shown: []string{"A."}},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"one")
			w.Split(tt.split)
			w.after(0, func() { w.deliver(e); w.say(bob, "two") })
			w.after(5*time.Second, func() {
				w.Fail("Post", tt.faults...)
				w.answers(1, "A.")
				w.answers(2, "B.")
			})
			w.after(5*time.Second, func() { require.Equal(t, []string{unshown}, w.told(alice)) })
			w.lives()
			require.Equal(t, append(tt.shown, "B."), w.shown())
			require.Equal(t, []string{unshown}, w.told(alice))
			require.Empty(t, w.told(bob))
		})
	}

	t.Run("a day without access", func(t *testing.T) {
		w, e := newTalk(t, bot+"one")
		w.after(0, func() { w.deliver(e) })
		w.after(5*time.Second, func() { w.Always("Post", chattest.Refused); w.answers(1, "A.") })
		w.after(keepFor-time.Hour, func() { require.Empty(t, w.told(alice)) })
		w.lives()
		require.Equal(t, []string{unshown}, w.told(alice))
	})

	t.Run("of a run", func(t *testing.T) {
		w := newWorld(t, atWork())
		w.begins()
		w.then(func() { w.say(bob, "how far are you?") })
		w.after(5*time.Second, func() { w.Fail("Post", refusedFor(chat.Content)); w.reply(1, "Nearly there.") })
		w.after(5*time.Second, func() { require.Equal(t, []string{unshown}, w.told(bob)) })
		w.then(w.close)
		w.lives()
	})

	t.Run("a question of the agent", func(t *testing.T) {
		w, e := newTalk(t, bot+"clean up")
		w.after(0, func() { w.deliver(e) })
		w.after(5*time.Second, func() { w.Fail("Post", refusedFor(chat.Content)); w.asks(1) })
		w.after(5*time.Second, func() { require.Equal(t, []string{unasked}, w.told(alice)); w.answers(1, "Done.") })
		w.lives()
	})
}

// TestANoteWhileTheBridgeRestarts comes once the bridge is back.
func TestANoteWhileTheBridgeRestarts(t *testing.T) {
	w, e := newTalk(t, bot)
	w.Always("Tell", chattest.Unreadable)
	w.after(0, func() { w.deliver(e) })
	w.after(20*time.Second, func() { w.Always("Tell", chattest.Fault{}) })
	w.lives()
	require.Equal(t, []string{agentNoText}, w.told(alice))
}

// TestAnEditWhileNobodyKnows whether the agent has the message. The agent gets it once, whatever it says now, and
// its writer hears when that was the old text.
func TestAnEditWhileNobodyKnows(t *testing.T) {
	const older = "<@UALICE>" + editedBefore
	for name, tt := range map[string]struct {
		fault       chattest.Fault
		text, asked string
		told        []string
	}{
		"the agent has it":                    {chattest.Fault{Lost: true}, bot + "one, but not on prod", "one", []string{older}},
		"it has it, and the text is the same": {chattest.Fault{Lost: true}, bot + "one", "one", nil},
		"it has it, and it is for bob now":    {chattest.Fault{Lost: true}, "@bob one", "one", []string{older}},
		"it has it, and it is a request now":  {chattest.Fault{Lost: true}, bot + "fix issue 78", "one", []string{older}},
		"the agent doesn't have it":           {chattest.Unreadable, bot + "one, but not on prod", "one, but not on prod", nil},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"one")
			w.Always("MessageAgent", tt.fault)
			w.after(0, func() { w.deliver(e) })
			w.after(30*time.Second, func() { w.deliver(w.Edit(e, tt.text)) })
			w.after(2*time.Minute, func() { w.Always("MessageAgent", chattest.Fault{}) })
			w.after(2*time.Minute, func() { w.answers(1, "A.") })
			w.lives()
			require.Equal(t, []string{tt.asked}, w.asked())
			require.Equal(t, tt.told, w.told(alice))
			require.Empty(t, w.Started())
			require.Len(t, w.shown(), 2, "the line that the message waits, and the answer")
			require.Contains(t, w.shown()[1], "A.")
		})
	}
}

// TestStopInAConversation is a word like any other, and waits for the message before it.
func TestStopInAConversation(t *testing.T) {
	for _, word := range []string{stopWord, statusWord} {
		w, e := newTalk(t, bot+"one")
		w.Fail("MessageAgent", chattest.Unreadable)
		w.after(0, func() { w.deliver(e); w.say(alice, word) })
		w.after(20*time.Second, func() {
			require.Equal(t, []string{"one", word}, w.asked())
			w.answers(1, "A.")
			w.answers(2, "B.")
		})
		w.lives()
		require.Empty(t, w.told(alice))
	}
}

// TestALimitedRead of an answer goes again at once, for the same person.
func TestALimitedRead(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e); w.say(bob, "two") })
	w.after(5*time.Second, func() { w.Fail("ReadTurns", chattest.Limited(2*time.Second)); w.answers(1, "A.") })
	w.after(5*time.Second, func() { require.Len(t, w.shown(), 1); w.answers(2, "B.") })
	w.lives()
	require.Empty(t, append(w.told(alice), w.told(bob)...))
}

// TestADirectMessageThatNobodyDelivered reaches the agent with its text, though it mentions nobody.
func TestADirectMessageThatNobodyDelivered(t *testing.T) {
	w, _ := newTalk(t, "why is it red?")
	w.env.SetStartTime(w.env.Now().Add(time.Minute))
	w.after(0, func() {
		e := w.Say(w.place, alice, "since noon")
		e.Direct = true
		w.deliver(e)
	})
	w.after(5*time.Second, func() {
		require.Equal(t, []string{"why is it red?", "since noon"}, w.asked())
		w.answers(1, "A.")
		w.answers(2, "B.")
	})
	w.lives()
}

// TestAnEditOfTheMention keeps the replies from before it for the bot, one that comes late included.
func TestAnEditOfTheMention(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	var late chat.Event
	w.after(0, func() { w.deliver(e) })
	w.after(20*time.Second, func() {
		w.Lag(time.Minute)
		late = w.Say(w.place, bob, "two")
	})
	w.after(5*time.Second, func() { w.deliver(w.Edit(e, bot+"one!")) })
	w.after(5*time.Second, func() { w.deliver(late) })
	w.after(5*time.Second, func() {
		require.Equal(t, []string{"one", "two"}, w.asked())
		w.answers(1, "A.")
		w.answers(2, "B.")
	})
	w.lives()
}

// TestAReadOfTheConversationBefore comes back when another has begun, and says nothing of a message in that.
func TestAReadOfTheConversationBefore(t *testing.T) {
	for name, old := range map[string]TalkSeen{
		"an answer":  {Result: chat.Result{Outcome: chat.Done}, Turn: &engine.Turn{N: 1, State: engine.TurnDone, Reply: "of before"}},
		"it is gone": {Result: chat.Result{Outcome: chat.Refused, Reason: chat.Gone}},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"one")
			w.env.OnActivity(w.activities.ReadTalk, mock.Anything, mock.Anything).Return(old, nil).After(20 * time.Second).Once()
			w.env.OnActivity(w.activities.ReadTalk, mock.Anything, mock.Anything).Return(w.activities.ReadTalk)
			w.after(0, func() { w.deliver(e) })
			w.after(5*time.Second, func() { w.env.SignalWorkflow(TurnChangedSignal, nil) })
			w.after(5*time.Second, func() { w.EndTalk(w.place); w.say(bob, "two") })
			w.after(20*time.Second, func() { w.answers(1, "B.") })
			w.lives()
			require.Equal(t, []string{turnFailure("") + "\n~ " + hintCalled, "B.\n~ " + hintCalled}, w.shown())
		})
	}
}

// TestAnAgentsAnswerIsInTheTraceOfItsMessage from the read of it to its post.
func TestAnAgentsAnswerIsInTheTraceOfItsMessage(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	const cause = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	causes := map[string]string{}
	w.env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, args converter.EncodedValues) {
		var call Call[any]
		if info.ActivityType.Name == "ReadTalk" || info.ActivityType.Name == "PostMessage" {
			require.NoError(t, args.Get(&call))
			causes[info.ActivityType.Name] = call.Cause
		}
	})
	w.after(0, func() {
		w.env.UpdateWorkflow(eventUpdate, "", &testsuite.TestUpdateCallback{OnAccept: func() {}, OnReject: func(err error) { t.Error(err) }, OnComplete: func(any, error) {}},
			Delivered{Event: e, Cause: cause})
	})
	w.after(5*time.Second, func() { w.answers(1, "A.") })
	w.lives()
	require.Equal(t, map[string]string{"ReadTalk": cause, "PostMessage": cause}, causes)
}

// TestALongTalkStaysSmall however many answers the thread has posted, and still knows that it is a conversation.
func TestALongTalkStaysSmall(t *testing.T) {
	th := &thread{}
	th.fill()
	sizes := map[int]int{}
	for i := 1; i <= 5*maxHeard; i++ {
		id := fmt.Sprintf("1790000000.%06d", i)
		task := fmt.Sprintf("conv/team-a/coder/abc/r1/t%d/h1", i)
		th.Heard = append(th.Heard, Heard{ID: id, At: time.Unix(int64(i), 0)})
		for _, key := range []string{replyKey + id, lateKey + id, taskKey + task, answerKey + task} {
			th.Told[key] = true
		}
		th.Shown["bot"+id], th.Rejecters[task], th.Turn = strings.Repeat("d", 16), alice.ID, i
		th.trim()
		sizes[i] = sizeOf(th.State)
	}
	require.InDelta(t, sizes[2*maxHeard], sizes[5*maxHeard], 100)
	require.Less(t, sizes[5*maxHeard], 256<<10)
	require.True(t, th.Told[replyKey+th.Heard[0].ID])

	for i := range maxHeard {
		th.Heard = append(th.Heard, Heard{ID: fmt.Sprint("side talk ", i)})
	}
	th.trim()
	require.Empty(t, th.Told)
	require.True(t, th.talked())

	// What can still change stays.
	th.First = "first"
	th.Tasks, th.Decided = []Task{{Message: "task"}}, []Task{{Message: "decided"}}
	th.Cards, th.Answers, th.Changes = []Card{{Message: "card"}}, []Answer{{Message: "answer"}}, []Sending{{Message: "change"}}
	want := map[string]string{"first": gone, "task": gone, "decided": gone, "card": gone, "answer": gone, "change": gone}
	for id := range want {
		th.Shown[id] = gone
	}
	th.trim()
	require.Equal(t, want, th.Shown)
}

// TestAnswersOfTwoPeopleBeforeAnotherConversation come first, though the chat service takes none for a while. The
// message that would begin the other one waits.
func TestAnswersOfTwoPeopleBeforeAnotherConversation(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e); w.say(bob, "two") })
	w.after(5*time.Second, func() { w.Always("ReadTurns", chattest.Refused) })
	w.after(20*time.Hour, func() {
		w.Reply(w.place, "", 1, "A.")
		w.Reply(w.place, "", 2, "B.")
		w.EndTalk(w.place)
		w.Always("ReadTurns", chattest.Fault{})
		w.Always("Post", chattest.Limited(time.Minute))
		w.say(bob, "still there?")
	})
	w.after(10*time.Minute, func() {
		require.Equal(t, []string{"one", "two"}, w.asked())
		w.Always("Post", chattest.Fault{})
	})
	w.after(5*time.Minute, func() {
		require.Equal(t, []string{"one", "two", "still there?"}, w.asked())
		w.answers(1, "Yes.")
	})
	w.lives()
	shown := w.shown()
	require.Equal(t, "A.\n~ "+hintCalled, shown[0])
	require.Contains(t, shown, "B.")
	require.Equal(t, "Yes.\n~ "+hintCalled, shown[len(shown)-1])
}
