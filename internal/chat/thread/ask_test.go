package thread

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const bot = chattest.Bot + " "

// offers are what people can ask for in a test's channel.
var offers = []chat.Request{
	{Namespace: "team-a", Workflow: "fix", Version: "v1", Text: "fix issue <issue:number>", Input: map[string]string{"repo": "a/b"}},
	{Namespace: "team-a", Workflow: "audit", Version: "v1", Text: "audit <repo>"},
}

// newAsk is a thread that alice begins with text, and where nothing runs.
func newAsk(t *testing.T, text string) (*world, chat.Event) {
	w := newWorld(t, fixing())
	w.Delete(w.place, w.place.Thread)
	w.Offer(offers...)
	w.env.OnActivity(w.activities.OpenRun, mock.Anything, mock.Anything).Return(nil)
	e := w.Say(channel, alice, text)
	w.place = e.Place
	return w, e
}

// endAsked ends the run that people asked for.
func (w *world) endAsked() {
	w.show(leaves(w.Run(w.Started()[0]), new(w.env.Now()), statusCompleted, ir.Result{}))
}

// TestWhatAnAskGets has each request that starts nothing, and who hears why.
func TestWhatAnAskGets(t *testing.T) {
	const (
		card   = "<@UALICE>, shall I start this?\nteam-a/fix\nissue: 78\nrepo: a/b\n[Start]\n[Cancel]"
		number = "I need a number for issue, so I started nothing. Write it like this: {c:fix issue <issue>}"
	)
	elsewhere := func(url string) string {
		return "I started nothing, because I can't tell that " + url + " belongs to what I'd work on (repo: a/b). If it does, write the number instead of the link."
	}
	for name, tt := range map[string]struct {
		text       string
		change     func(*world, *chat.Event)
		note, card string
	}{
		"a value is missing":        {text: "fix issue", note: number},
		"a value is wrong":          {text: "fix issue seven", note: number},
		"a question":                {text: "can you fix issue 78?", card: card},
		"a question mark":           {text: "fix issue 78?", card: card},
		"struck out":                {text: "~fix issue 78~", card: card},
		"quoted":                    {text: `"fix issue 78"`, card: card},
		"a link to a page":          {text: "fix issue https://example.com/a/b/issues/78", card: card},
		"a link in other case":      {text: "fix issue https://example.com/A/B/issues/78", card: card},
		"a link to another project": {text: "fix issue https://example.com/x/y/issues/78", note: elsewhere("https://example.com/x/y/issues/78")},
		"a link to a longer name":   {text: "fix issue https://example.com/a/bc/issues/78", note: elsewhere("https://example.com/a/bc/issues/78")},
		"it says more":              {text: "fix issue 78, the plan is in https://example.com/1", card: strings.Replace(card, "\n[Start]", "\n~ Left out: \"the plan is in https://example.com/1\". Once it has started, reply here with anything it should know.\n[Start]", 1)},
		"it reads the thread": {text: "can you build this?", change: func(w *world, _ *chat.Event) {
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Text: "build this", ThreadInput: "talk"})...)
		}, card: "<@UALICE>, shall I start this?\nteam-a/build\ntalk: what this thread says\n[Start]\n[Cancel]"},
		"it reads the thread, so nothing is left out": {text: "build this, the plan is above", change: func(w *world, _ *chat.Event) {
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Text: "build this", ThreadInput: "talk"})...)
		}, card: "<@UALICE>, shall I start this?\nteam-a/build\ntalk: what this thread says\n[Start]\n[Cancel]"},
		"it has a file":               {text: "fix issue 78", change: func(_ *world, e *chat.Event) { e.Message.Files = []string{"log.txt"} }, card: strings.Replace(card, "\n[Start]", "\n~ Left out: what you attached. Once it has started, reply here with anything it should know.\n[Start]", 1)},
		"nothing that anybody offers": {text: "hello", note: "I don't know what to start for that. You can ask me one of these:\n{c:fix issue <issue>}\n{c:audit <repo>}"},
		"nothing is offered":          {text: "hello", change: func(w *world, _ *chat.Event) { w.Offer() }},
		"no text":                     {text: "", note: "I don't know what to start for that. You can ask me one of these:\n{c:fix issue <issue>}\n{c:audit <repo>}"},
		"two workflows take it": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "repair", Text: "fix issue <n>"})...)
		}, note: "More than one workflow takes that, so I started nothing. Start the one you mean:\n{c:/kw start team-a/fix {\"issue\":78,\"repo\":\"a/b\"}}\n{c:/kw start team-a/repair {\"n\":\"78\"}}"},
		"two workflows take it, and one reads the thread": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "repair", Text: "fix <what> 78", ThreadInput: "talk"})...)
		}, note: "More than one workflow takes that, so I started nothing. Start the one you mean:\n{c:/kw start team-a/fix {\"issue\":78,\"repo\":\"a/b\"}}\nWrite {c:fix <what> 78} here for team-a/repair, which reads this thread."},
		"two workflows take the same phrase, and one reads the thread": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "repair", Text: "fix issue <issue:number>", ThreadInput: "talk"})...)
		}, note: "More than one workflow takes that, and one of them reads this thread, so I started nothing. An operator has to change one of their phrases."},
		"too long for a card": {text: "could you audit " + strings.Repeat("a", maxCard), note: askTooLong},
		"a stranger":          {text: "fix issue 78", change: func(_ *world, e *chat.Event) { e.Message.Person.User = "" }, note: unmapped},
		"a channel that isn't the bot's": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Always("Requests", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.NotShown}})
		}},
		"the bot may not ask": {text: "fix issue 78", change: func(w *world, _ *chat.Event) { w.Always("Requests", chattest.Refused) }, note: askUnread},
		"the inbox refuses": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Always("StartRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Forbidden}})
		}, note: "I can't start that. Try again later."},
		"the thread can't be read for now": {text: "build this", change: func(w *world, _ *chat.Event) {
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Text: "build this", ThreadInput: "talk"})...)
			w.Always("StartRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Unreadable}, Why: "I couldn't read this thread, so I started nothing. Ask again in a minute"})
		}, note: "I can't start that: I couldn't read this thread, so I started nothing. Ask again in a minute."},
		"the record refuses the question": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Always("Requests", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
		}, note: maybeKept},
		"the record refuses the start": {text: "fix issue 78", change: func(w *world, _ *chat.Event) {
			w.Always("StartRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}})
		}, note: maybeKept},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newAsk(t, bot+tt.text)
			if tt.change != nil {
				tt.change(w, &e)
			}
			w.after(0, func() { w.deliver(e) })
			w.lives()
			require.Empty(t, w.Started())
			var notes, cards []string
			for _, m := range w.Posts() {
				if m.To == alice.ID {
					notes = append(notes, drawn(m.Post))
					require.Equal(t, m.ID, m.Place.Thread, "a note in a thread without replies can stay hidden")
				} else {
					cards = append(cards, drawn(m.Post))
				}
			}
			if tt.note != "" {
				require.Equal(t, []string{tt.note}, notes)
			} else {
				require.Empty(t, notes)
			}
			if tt.card != "" {
				require.Equal(t, []string{tt.card}, cards)
			} else {
				require.Empty(t, cards)
			}
		})
	}
}

// TestAStartWhoseAnswerIsLost keeps asking for the same run. Bob's request waits until alice's is clear.
func TestAStartWhoseAnswerIsLost(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{"the answer is lost": {Lost: true}, "the inbox is down": chattest.Unreadable} {
		t.Run(name, func(t *testing.T) {
			w, e := newAsk(t, bot+"fix issue 78")
			w.after(0, func() { w.Always("StartRun", fault); w.deliver(e) })
			w.after(30*time.Second, func() { require.Empty(t, w.posts()); w.say(bob, bot+"audit a/b") })
			w.after(time.Minute, func() { require.Equal(t, []string{"<@UALICE>" + late}, w.shown()) })
			w.after(20*time.Minute, func() { require.Empty(t, w.told(bob)); w.Always("StartRun", chattest.Fault{}) })
			w.after(10*time.Minute, w.endAsked)
			w.lives()
			require.Len(t, w.Started(), 1)
			require.Equal(t, []string{askOther}, w.told(bob))
			shown := w.shown()
			require.Len(t, shown, 4)
			require.Contains(t, shown[1], "{c:"+w.Started()[0]+"}")
			require.Equal(t, []string{joined, "✓ I'm done."}, shown[2:])
		})
	}
}

// TestARunThatShowsBeforeItsStart has the opener tell of the run while nobody knows that the start worked.
// What bob writes under the run's message didn't come before it, so nobody has to hear that the thread is
// the run's now.
func TestARunThatShowsBeforeItsStart(t *testing.T) {
	w, e := newAsk(t, bot+"fix issue 78")
	w.after(0, func() { w.Always("StartRun", chattest.Fault{Lost: true}); w.deliver(e) })
	w.after(10*time.Second, func() {
		w.opened(Shows{Run: w.Started()[0]})
	})
	w.after(10*time.Second, func() { require.Len(t, w.shown(), 1); w.say(bob, "use a channel") })
	w.after(10*time.Second, func() { w.Always("StartRun", chattest.Fault{}) })
	w.after(10*time.Minute, w.endAsked)
	w.lives()
	require.NotContains(t, w.shown(), joined)
}

// TestAPersonsMessageNamesNoRun has one with the marks of a post. The thread starts a run of its own.
func TestAPersonsMessageNamesNoRun(t *testing.T) {
	w, first := newAsk(t, "the build is red")
	w.Forge(first.Message.ID, firstKey, "run/team-a/fix/other")
	w.after(0, func() { w.deliver(w.Say(first.Place, alice, bot+"fix issue 78")) })
	w.after(time.Minute, func() { require.Len(t, w.Started(), 1); w.endAsked() })
	w.lives()
}

// TestACardGoesWithItsMessage also while nobody knows whether the card is there.
func TestACardGoesWithItsMessage(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{"it isn't there yet": chattest.Limited(time.Minute), "its answer is lost": {Lost: true}} {
		for did, change := range map[string]func(*world, chat.Event) chat.Event{
			"deleted": func(w *world, e chat.Event) chat.Event { return w.Delete(e.Place, e.Message.ID) },
			"edited":  func(w *world, e chat.Event) chat.Event { return w.Edit(e, bot+"fix issue 79") },
		} {
			t.Run(name+", "+did, func(t *testing.T) {
				w, e := newAsk(t, bot+"fix issue 78, the key is hunter2")
				w.Fail("Post", fault)
				w.after(0, func() { w.deliver(e) })
				w.after(10*time.Second, func() { w.deliver(change(w, e)) })
				out := w.lives()
				if fault.Lost {
					require.Equal(t, []string{cardGone}, w.shown())
				} else {
					require.Empty(t, w.shown(), "nobody saw it")
				}
				require.NotContains(t, fmt.Sprint(out), "hunter2")
			})
		}
	}
}

// TestACardThatTheServiceRefuses becomes a note with the command that starts the same.
func TestACardThatTheServiceRefuses(t *testing.T) {
	w, e := newAsk(t, bot+"can you fix issue 78?")
	w.Always("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Content}})
	w.after(0, func() { w.deliver(e) })
	require.Empty(t, w.lives().Cards)
	command := []string{askNoCard + "{c:/kw start team-a/fix {\"issue\":78,\"repo\":\"a/b\"}}"}
	require.Equal(t, command, w.told(alice))

	w, e = newAsk(t, bot+"can you fix issue 78?")
	w.Always("Post", chattest.Refused)
	w.after(0, func() { w.deliver(e) })
	w.after(23*time.Hour, func() { require.Empty(t, w.told(alice), "an operator can still let the bot in") })
	w.lives()
	require.Equal(t, command, w.told(alice))
}

// TestWhatWasSaidBefore the bot was called isn't a request, and what was said before a run began isn't for
// the run, also when a read finds it late. Model: no-fromCall.
func TestWhatWasSaidBefore(t *testing.T) {
	w, _ := newAsk(t, "the build is red")
	w.Say(w.place, bob, "fix issue 77")
	w.Lag(20 * time.Second)
	w.AgentAnswers()
	w.env.SetStartTime(w.env.Now().Add(time.Minute))
	w.Say(w.place, bob, "a typo in the test")
	w.env.SetStartTime(w.env.Now().Add(10 * time.Second))
	w.after(0, func() { w.say(alice, bot+"fix issue 78") })
	w.then(func() { require.Len(t, w.Started(), 1); w.say(bob, "use a channel") })
	w.then(w.endAsked)
	w.lives()
	require.Equal(t, []string{"use a channel"}, w.Sent(w.Started()[0]))
	require.Contains(t, w.shown(), joined)
	require.Empty(t, append(w.told(alice), w.told(bob)...))
}

// TestAThreadWithoutItsFirstMessage can have been a run's.
func TestAThreadWithoutItsFirstMessage(t *testing.T) {
	w, e := newAsk(t, "the build is red")
	w.Delete(e.Place, e.Message.ID)
	w.after(0, func() { w.say(alice, bot+"fix issue 78") })
	w.lives()
	require.Equal(t, []string{threadGone}, w.told(alice))
	require.Empty(t, w.Started())
}

// TestARequestInARunsThread asks for other work where a run already is. Each message gets one answer: a
// note that the run didn't get it, or whatever the run answers.
func TestARequestInARunsThread(t *testing.T) {
	w, e := newAsk(t, bot+"fix issue 78")
	w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "look", Text: "research <topic:text>"})...)
	w.after(0, func() { w.deliver(e) })
	var want []string
	other := 0
	for _, tt := range []struct {
		text   string
		passes bool
	}{
		{"research the second option", true},
		{"fix issue 79", false},
		{bot + "can you fix issue 79?", false},
		{"fix issue 79 has the same cause", false},
		{"fix issue 78 again?", true},
		{"fix issue 78 properly, the tests were flaky", true},
		{"fix issues like this one too", true},
		{"fix issue", true},
	} {
		if tt.passes {
			want = append(want, tt.text)
		} else {
			other++
		}
		notes := other
		w.then(func() { w.say(alice, tt.text) })
		w.after(time.Second, func() { require.Len(t, w.told(alice), notes, tt.text) })
	}
	w.then(w.endAsked)
	w.lives()
	require.Equal(t, want, w.Sent(w.Started()[0]))
	require.Len(t, w.Started(), 1)
	for _, note := range w.told(alice) {
		require.Equal(t, askOther, note)
	}
}

// TestARequestWhereATriggerStartedTheRun compares it with the run's title.
func TestARequestWhereATriggerStartedTheRun(t *testing.T) {
	requests := append(offers, chat.Request{Namespace: "team-a", Workflow: "fix", Text: "patch <ticket> in <repo>"})
	const run = "run/team-a/fix/gh-78"
	for name, tt := range map[string]struct {
		workflow, title, text string
		other                 bool
	}{
		"more about its work":                      {"fix", "issue #78: login loops", "fix issue 78 with fewer changes", false},
		"only the request":                         {"fix", "issue #78: login loops", "fix issue 78", true},
		"another issue":                            {"fix", "issue #78: login loops", "fix issue 79 has the same cause", true},
		"a longer number":                          {"fix", "issue #780: login loops", "fix issue 78 with fewer changes", true},
		"another Workflow":                         {"review", "issue #78: login loops", "fix issue 78 with fewer changes", true},
		"a name with punctuation, in another case": {"fix", "ENG-42 in org/name: login loops", "patch eng-42 in org/name with fewer changes", false},
		"part of a name":                           {"fix", "ENG-421 in org/name: login loops", "patch ENG-42 in org/name with fewer changes", true},
		"a run without a title":                    {"fix", "", "fix issue 78 with fewer changes", true},
		"a run that can't be read":                 {"", "", "fix issue 78 with fewer changes", false},
	} {
		require.Equal(t, tt.other, match(requests, tt.text).otherWork(run, Subject{Workflow: tt.workflow, Title: tt.title}), name)
	}
}

// TestAChangeWithoutACardReadsNothing has a message that asks for nothing, and its edit, read no page of the thread
// and ask for no request.
func TestAChangeWithoutACardReadsNothing(t *testing.T) {
	w, e := newAsk(t, "the build is red")
	w.after(0, func() { w.deliver(e); w.deliver(w.Edit(e, "the build is green")) })
	w.lives()
	require.Zero(t, w.Calls("ReadThread"))
	require.Zero(t, w.Calls("Requests"))
}

// TestAPhraseThatReadsTheThreadStartsWithIt passes the key of the run's input to the start, and the run keeps what the
// phrase's values say.
func TestAPhraseThatReadsTheThreadStartsWithIt(t *testing.T) {
	w, e := newAsk(t, bot+"build this")
	w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Version: "v1", Text: "build this", Input: map[string]string{"repo": "a/b"}, ThreadInput: "talk"})...)
	w.after(0, func() { w.deliver(e) })
	w.after(time.Minute, func() {
		require.Len(t, w.Started(), 1)
		require.Equal(t, "map[repo:a/b] with the thread as talk", w.Run(w.Started()[0]).Title)
	})
	w.after(2*time.Minute, w.endAsked)
	w.lives()
}

// TestACardForAThreadThatTheServiceRefuses tells the person to write the phrase, because a command reads no thread.
func TestACardForAThreadThatTheServiceRefuses(t *testing.T) {
	w, e := newAsk(t, bot+"can you build this?")
	w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Text: "build this", ThreadInput: "talk"})...)
	w.Always("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Content}})
	w.after(0, func() { w.deliver(e) })
	w.lives()
	require.Equal(t, []string{askWrite}, w.told(alice))
}

// TestACardReadsTheThreadUpToTheClick tells the start the moment of the click, because people add to the thread
// while the card is open, and the moment of the message when nobody clicks.
func TestACardReadsTheThreadUpToTheClick(t *testing.T) {
	w, e := newAsk(t, bot+"can you build this?")
	w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Version: "v1", Text: "build this", ThreadInput: "talk"})...)
	var clicked time.Time
	w.after(0, func() { w.deliver(e) })
	w.after(time.Minute, func() {
		var card chattest.Message
		for _, m := range w.Posts() {
			if m.To == "" {
				card = m
			}
		}
		click := w.Click(card, alice, "Start")
		clicked = click.Click.At
		w.deliver(click)
	})
	w.after(2*time.Minute, func() {
		calls := w.StartCalls()
		require.Len(t, calls, 1)
		require.Equal(t, "talk", calls[0].ThreadInput)
		require.Equal(t, clicked.UTC(), calls[0].Until.UTC())
		require.True(t, calls[0].Until.After(e.Message.At))
	})
	w.after(3*time.Minute, w.endAsked)
	w.lives()

	w, e = newAsk(t, bot+"build this")
	w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Version: "v1", Text: "build this", ThreadInput: "talk"})...)
	w.after(0, func() { w.deliver(e) })
	w.after(time.Minute, func() { require.Equal(t, e.Message.At.UTC(), w.StartCalls()[0].Until.UTC()) })
	w.after(2*time.Minute, w.endAsked)
	w.lives()
}

// TestATryAfterAnEarlierOneSaysSo has a start tell the bridge that an earlier try may have reached the server, when
// its first try failed, so that a start that can't read the thread doesn't say that it started nothing.
func TestATryAfterAnEarlierOneSaysSo(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{
		"the activity tries again": {Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		"the thread tries again":   chattest.Limited(90 * time.Second),
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newAsk(t, bot+"build this")
			w.Offer(append(offers, chat.Request{Namespace: "team-a", Workflow: "build", Version: "v1", Text: "build this", ThreadInput: "talk"})...)
			w.Fail("StartRun", fault)
			w.after(0, func() { w.deliver(e) })
			w.after(5*time.Minute, func() {
				calls := w.StartCalls()
				require.GreaterOrEqual(t, len(calls), 2)
				require.False(t, calls[0].Again)
				require.True(t, calls[1].Again)
			})
			w.after(6*time.Minute, w.endAsked)
			w.lives()
		})
	}
}
