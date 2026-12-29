package thread

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// TestPeopleTalkInARunsThread has alice write to bob while the run works, asks or waits for a decision. The bot stays
// out of it, and takes what calls it or nobody.
func TestPeopleTalkInARunsThread(t *testing.T) {
	atApproval := deciding("lead")
	atApproval.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	asking := takesMessages()
	asking.Tasks = []inbox.TaskItem{{ID: "q", Kind: engine.KindQuestion, Title: "Which branch?"}}
	for name, run := range map[string]inbox.RunDetail{"at work": takesMessages(), "a question": asking, "an approval": atApproval} {
		for _, tt := range []struct {
			name, text string
			who        chat.Person
			direct     bool
			gets       []string
		}{
			{"a person", "@bob what do you think?", alice, false, nil},
			{"a person who has no account", "@bob what do you think?", carol, false, nil},
			{"a user group", "@oncall can you look?", alice, false, nil},
			{"another bot", "@otherbot deploy it", alice, false, nil},
			{"a request", "@bob fix issue 78", alice, false, nil},
			{"the bot and a person", bot + "ask @bob", alice, false, []string{"ask @bob"}},
			{"a direct message", "@bob what do you think?", alice, true, []string{"@bob what do you think?"}},
			{"nobody", "what do you think?", alice, false, []string{"what do you think?"}},
		} {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				w := newWorld(t, run)
				w.Offer(offers...)
				w.begins()
				var before []chattest.Message
				var e chat.Event
				w.then(func() {
					before = w.Posts()
					e = w.Say(w.place, tt.who, tt.text)
					e.Direct = tt.direct
					w.deliver(e)
				})
				w.after(5*time.Second, func() {
					require.Equal(t, tt.gets, w.Sent(stubRun))
					require.Equal(t, len(tt.gets) > 0, w.Marked(e.Message.ID))
				})
				w.then(func() {
					if tt.gets == nil {
						require.Equal(t, before, w.Posts(), "also the buttons of what is open")
						require.Zero(t, w.Calls("MessageRun"))
						require.Zero(t, w.Calls("Mark"))
					}
				})
				w.then(w.close)
				w.lives()
			})
		}
	}
}

// TestAnEditAfterALostAnswer names somebody else in a message that the run has and the thread doesn't know of.
func TestAnEditAfterALostAnswer(t *testing.T) {
	w := newWorld(t, with(fixing(), "implement", func(s *engine.StepState) { s.TakesMessages = true }))
	w.begins()
	var e chat.Event
	w.then(func() {
		w.Always("MessageRun", chattest.Fault{Lost: true})
		e = w.say(alice, "use a channel")
	})
	w.then(func() {
		require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
		w.deliver(w.Edit(e, "@bob should I use a channel?"))
	})
	w.after(5*time.Minute, func() { w.Always("MessageRun", chattest.Fault{}) })
	w.after(5*time.Minute, func() {
		require.True(t, w.Marked(e.Message.ID))
		require.Contains(t, w.shown()[len(w.shown())-1], turnsEnd)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
}
