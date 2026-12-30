package thread

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestAConversationThatEnded has the next message start another, which counts from 1 again. The answers that
// the thread doesn't show yet come first, also when no signal told of them. One that the agent never gave is
// lost, and its writer hears that.
func TestAConversationThatEnded(t *testing.T) {
	for name, tt := range map[string]struct {
		answers bool
		want    string
	}{"with an answer": {true, "A."}, "without one": {false, turnFailure("")}} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"one")
			w.after(0, func() { w.deliver(e) })
			w.after(time.Second, func() { w.Always("ReadTurns", chattest.Refused) })
			w.after(20*time.Hour, func() {
				require.Empty(t, w.posts())
				if tt.answers {
					w.Reply(w.place, "", 1, "A.")
				}
				w.EndTalk(w.place)
				w.Always("ReadTurns", chattest.Fault{})
				w.say(bob, "still there?")
			})
			w.after(5*time.Second, func() { w.answers(1, "Yes.") })
			w.lives()
			require.Equal(t, []string{tt.want + "\n~ " + hintCalled, "Yes.\n~ " + hintCalled}, w.shown())
			require.Equal(t, []string{"one", "still there?"}, w.asked())
		})
	}
}

// TestATurnThatIsNoLongerThere counts as lost, though the conversation is there and has another message.
func TestATurnThatIsNoLongerThere(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e); w.say(alice, "two") })
	w.after(5*time.Second, func() { w.answers(1, "A.") })
	w.after(5*time.Second, func() {
		w.ForgetTalk(w.place)
		w.MessageAgent(t.Context(), chat.AgentMessageCall{Place: w.place, Person: bob.ID, Message: "elsewhere", Text: "three"})
		w.env.SignalWorkflow(engine.TurnChangedSignal, nil)
	})
	w.after(5*time.Second, func() { require.Len(t, w.posts(), 2) })
	w.lives()
	require.Equal(t, turnFailure(""), w.shown()[1])
}

// TestAnAnswerTooLargeForTheNext has a read return only the first of two answers. The second comes at once.
func TestAnAnswerTooLargeForTheNext(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.OneTurnARead()
	w.after(0, func() { w.deliver(e); w.say(alice, "two") })
	w.after(5*time.Second, func() { w.Reply(w.place, "", 2, "B."); w.answers(1, "A.") })
	w.after(5*time.Second, func() { require.Len(t, w.posts(), 2) })
	w.lives()
}

// TestDoneWithoutATurn is no answer, so the message goes out again.
func TestDoneWithoutATurn(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.Fail("MessageAgent", chattest.Fault{Result: chat.Result{Outcome: chat.Done}})
	w.after(0, func() { w.deliver(e) })
	w.then(func() {
		require.Equal(t, []string{"one"}, w.asked())
		w.answers(1, "A.")
	})
	w.lives()
	require.Len(t, w.posts(), 1)
}

// TestAReadLeavesOutTexts of people and errors, which can quote the cluster.
func TestAReadLeavesOutTexts(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	var read []engine.Turn
	w.env.SetOnActivityCompletedListener(func(info *activity.Info, result converter.EncodedValue, _ error) {
		if info.ActivityType.Name == "ReadTalk" {
			var seen TalkSeen
			require.NoError(t, result.Get(&seen))
			read = append(read, *seen.Turn)
		}
	})
	w.after(0, func() { w.deliver(e) })
	w.then(func() {
		w.Turn(w.place, "", 1, func(turn *engine.Turn) {
			turn.State, turn.Error, turn.ErrorType = engine.TurnFailed, "http://agent.internal", engine.ErrTimedOut
		})
		w.env.SignalWorkflow(engine.TurnChangedSignal, nil)
	})
	w.lives()
	require.Equal(t, []engine.Turn{{N: 1, State: engine.TurnFailed, ErrorType: engine.ErrTimedOut}}, read)
}

// TestAnAnswerThatNobodyCanRead for a day counts as lost, so that the thread can end.
func TestAnAnswerThatNobodyCanRead(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.Always("ReadTurns", chattest.Refused)
	w.after(0, func() { w.deliver(e) })
	w.after(keepFor-time.Hour, func() { require.Empty(t, w.posts()) })
	w.lives()
	require.Equal(t, []string{turnFailure("") + "\n~ " + hintCalled}, w.shown())
}

// TestAConversationThatIsGone from the inbox while the agent worked on two messages.
func TestAConversationThatIsGone(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.after(0, func() { w.deliver(e); w.say(alice, "two") })
	w.then(func() { w.ForgetTalk(w.place) })
	began := w.env.Now()
	w.lives()
	require.Less(t, w.env.Now().Sub(began), time.Hour, "the next slow read tells, not the end of all tries")
	require.Equal(t, []string{turnFailure("") + "\n~ " + hintCalled, turnFailure("")}, w.shown())
}

// TestARecordThatRefusesAfterTheQuestion has alice's record refuse her while the agent works on her message. She
// alone hears why no answer comes, and nobody reads the conversation in her name again.
func TestARecordThatRefusesAfterTheQuestion(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	reads := 0
	w.after(0, func() { w.deliver(e) })
	w.then(func() {
		w.Always("ReadTurns", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
		w.answers(1, "A.")
	})
	w.then(func() { reads = w.Calls("ReadTurns") })
	w.after(time.Hour, func() { require.Equal(t, reads, w.Calls("ReadTurns")) })
	w.lives()
	require.Equal(t, []string{personRefused}, w.told(alice))
	require.Empty(t, w.posts())
}

// TestAPersonWhoMayNotRead hears that nobody can post the answer, also when somebody who may read asked before
// or after them.
func TestAPersonWhoMayNotRead(t *testing.T) {
	w, e := newTalk(t, bot+"one")
	w.MayNotRead(alice.ID)
	w.after(0, func() { w.deliver(e); w.say(alice, "two") })
	w.then(func() { w.answers(1, "A.") })
	w.lives()
	require.Equal(t, []string{agentNoReply}, w.told(alice))
	require.Empty(t, w.posts())

	for _, barred := range []chat.Person{alice, bob} {
		w, e = newTalk(t, bot+"one")
		w.MayNotRead(barred.ID)
		w.after(0, func() { w.deliver(e); w.say(bob, "two"); w.say(alice, "three") })
		w.then(func() { w.Reply(w.place, "", 3, "C."); w.Reply(w.place, "", 2, "B."); w.answers(1, "A.") })
		w.after(5*time.Second, func() { require.Equal(t, []string{agentNoReply}, w.told(barred)) })
		w.lives()
		want := []string{"B."}
		if barred == bob {
			want = []string{"A.\n~ " + hintCalled, "C."}
		}
		require.Equal(t, want, w.shown())
		require.Len(t, append(w.told(alice), w.told(bob)...), 1)
	}
}
