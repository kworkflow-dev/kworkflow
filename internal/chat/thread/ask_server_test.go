package thread

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// newAskService is a service where people can ask for runs.
func newAskService(t *testing.T) *service {
	s := newService(t, 0)
	s.Offer(offers...)
	t.Cleanup(func() {
		for _, run := range s.Started() {
			_ = s.Client.TerminateWorkflow(context.Background(), engine.OpenerID(run), "", "the test is over")
		}
	})
	return s
}

// write has who write text at place, and the bridge deliver it.
func (s *service) write(place chat.Place, who chat.Person, text string) chat.Event {
	s.t.Helper()
	e := s.Say(place, who, text)
	s.t.Cleanup(func() {
		_ = s.Client.TerminateWorkflow(context.Background(), e.Place.ThreadID(), "", "the test is over")
	})
	require.NoError(s.t, s.Deliver(s.t.Context(), e))
	return e
}

func (s *service) press(on chattest.Message, who chat.Person, label string) {
	s.t.Helper()
	require.NoError(s.t, s.Deliver(s.t.Context(), s.Click(on, who, label)))
}

// shown is what everyone reads in place's thread, and told what only who does.
func (s *service) shown(place chat.Place) []string { return s.drawn(place, "") }

func (s *service) told(who chat.Person) []string { return s.drawn(chat.Place{}, who.ID) }

func (s *service) drawn(place chat.Place, to string) []string {
	var out []string
	for _, m := range s.Posts() {
		if m.To == to && (to != "" || m.Place == place) {
			out = append(out, drawn(m.Post))
		}
	}
	return out
}

// stop ends run, and waits for the thread at place that shows it.
func (s *service) stop(place chat.Place, run string) {
	s.t.Helper()
	s.SetRun(leaves(s.Run(run), new(time.Now()), statusCompleted, ir.Result{}))
	// A run knows its opener by its own ID. The run can show before the opener starts.
	s.eventually(func() bool {
		return s.Client.SignalWorkflow(s.t.Context(), engine.OpenerID(run), "", engine.RunChangedSignal, nil) == nil
	})
	s.ends(place)
}

func (s *service) card(place chat.Place) chattest.Message {
	s.t.Helper()
	is := func(m chattest.Message) bool { return m.Place == place && strings.HasPrefix(m.Key, cardKey) }
	s.eventually(func() bool { return slices.ContainsFunc(s.Posts(), is) })
	return s.Posts()[slices.IndexFunc(s.Posts(), is)]
}

// TestAnAskedRunHasOneThread starts a run from a message, and has the run signal its opener. A bridge that
// lists the run asks for an opener too, before the thread knows of its run and after.
func TestAnAskedRunHasOneThread(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	hold := make(chan struct{})
	s.Fail("StartRun", chattest.Fault{Lost: true}, chattest.Fault{Hold: hold})
	e := s.write(s.channel, alice, bot+"Please fix issue #78.")
	s.eventually(func() bool { return s.Calls("StartRun") == 2 })
	run := s.Started()[0]
	for range 2 {
		require.NoError(t, s.Open(t.Context(), run, e.Place))
	}
	s.eventually(func() bool { return len(s.shown(e.Place)) == 1 })
	close(hold)
	s.write(e.Place, bob, "use a channel")
	s.eventually(func() bool { return len(s.shown(e.Place)) == 2 })
	require.NoError(t, s.Open(t.Context(), run, s.channel))
	s.stop(e.Place, run)
	require.Equal(t, []string{run}, s.Started())
	shown := s.shown(e.Place)
	require.Len(t, shown, 3)
	require.Contains(t, shown[0], "{b:map[issue:78 repo:a/b]}\nDone, ")
	require.Equal(t, "✓ I'm done. 1 message still waited for me.", shown[2])
	require.Equal(t, []string{"use a channel"}, s.Sent(run))
	require.Len(t, s.Posts(), 3, "and nothing in the channel, for alice or for bob")
	s.record(e.Place.ThreadID(), "chat_asked_thread_v1")
	s.record(engine.OpenerID(run), "chat_asked_opener_v1")

	s.write(e.Place, alice, "fix issue 79")
	s.eventually(func() bool { return len(s.told(alice)) == 1 })
	require.Equal(t, []string{askOther}, s.told(alice), "the thread keeps its run after the end")
}

// TestACardStartsWhatItShows for the person who asked and for nobody else, once.
func TestACardStartsWhatItShows(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	e := s.write(s.channel, alice, bot+"can you fix issue 78?")
	card := s.card(e.Place)
	s.press(card, bob, "Start")
	s.press(card, bob, "Cancel")
	s.press(card, chat.Person{ID: "UCAROL"}, "Start")
	s.eventually(func() bool { return len(s.told(bob)) == 2 && len(s.told(chat.Person{ID: "UCAROL"})) == 1 })
	require.Equal(t, []string{"Only <@UALICE> can answer this.", "Only <@UALICE> can answer this."}, s.told(bob))
	require.Equal(t, []string{unmapped}, s.told(chat.Person{ID: "UCAROL"}))
	require.Empty(t, s.Started())

	// The bridge delivers alice's message again, and she presses twice at once.
	require.NoError(t, s.Deliver(t.Context(), e))
	var clicks sync.WaitGroup
	for range 2 {
		clicks.Go(func() {
			if err := s.Deliver(t.Context(), s.Click(card, alice, "Start")); err != nil {
				t.Error(err)
			}
		})
	}
	clicks.Wait()
	s.eventually(func() bool { return len(s.shown(e.Place)) == 2 && len(s.told(alice)) == 1 })
	require.Equal(t, []string{askOver}, s.told(alice))
	s.eventually(func() bool {
		return s.shown(e.Place)[0] == "<@UALICE>, shall I start this?\nteam-a/fix\nissue: 78\nrepo: a/b\n~ <@UALICE> started this."
	})
	s.stop(e.Place, s.Started()[0])
	require.Len(t, s.Started(), 1)
	require.NotContains(t, s.shown(e.Place), joined, "nobody else used the thread")
	s.record(e.Place.ThreadID(), "chat_card_thread_v1")
}

// TestACancelledCard starts nothing any more.
func TestACancelledCard(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	e := s.write(s.channel, alice, bot+"fix issue 78?")
	card := s.card(e.Place)
	s.press(card, alice, "Cancel")
	s.eventually(func() bool { return strings.HasSuffix(s.shown(e.Place)[0], "\n~ <@UALICE> cancelled this.") })
	s.press(card, alice, "Start")
	s.eventually(func() bool { return len(s.told(alice)) == 1 })
	require.Equal(t, []string{askOver}, s.told(alice))
	require.Empty(t, s.Started())
}

// TestACardWhoseMessageIsGoneStartsNothing though no bridge told that somebody deleted it.
func TestACardWhoseMessageIsGoneStartsNothing(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	s.write(s.channel, bob, "the build is red")
	root := s.Say(s.channel, bob, "the build is red").Place
	e := s.write(root, alice, bot+"fix issue 78, the key is hunter2")
	card := s.card(root)
	s.Delete(root, e.Message.ID)
	s.press(card, alice, "Start")
	s.eventually(func() bool { return len(s.told(alice)) == 1 && s.shown(root)[0] == cardGone })
	require.Equal(t, []string{cardGone}, s.told(alice))
	require.Empty(t, s.Started())
}

// TestACardInAThreadThatGotARun can't start a second one, nor can one whose Workflow the channel lost.
func TestACardInAThreadThatGotARun(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	e := s.write(s.channel, alice, bot+"can you fix issue 78?")
	card := s.card(e.Place)
	s.Fail("StartRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.NotShown}})
	s.press(card, alice, "Start")
	s.eventually(func() bool { return len(s.told(alice)) == 1 && strings.HasSuffix(s.shown(e.Place)[0], "\n~ "+cardOver) })
	require.Equal(t, []string{notHere}, s.told(alice))

	e = s.write(s.channel, alice, bot+"can you fix issue 79?")
	card = s.card(e.Place)
	s.write(e.Place, bob, bot+"audit a/b")
	s.eventually(func() bool { return slices.Contains(s.shown(e.Place), joined) })
	s.press(card, alice, "Start")
	s.eventually(func() bool {
		return len(s.told(alice)) == 2 && strings.HasSuffix(s.shown(e.Place)[0], "\n~ This thread has a run.")
	})
	require.Equal(t, askTaken, s.told(alice)[1])
	require.Len(t, s.Started(), 1)
}

// TestASecondAskGetsTheOpenRun with a link to its thread, for the person who asked and nobody else.
func TestASecondAskGetsTheOpenRun(t *testing.T) {
	t.Parallel()
	s := newAskService(t)
	s.OneAtATime()
	first := s.write(s.channel, alice, bot+"fix issue 78")
	s.eventually(func() bool { return len(s.shown(first.Place)) == 1 })
	s.eventually(func() bool {
		at, err := s.ThreadOf(t.Context(), s.Started()[0])
		return err == nil && at == first.Place
	})
	second := s.write(s.channel, bob, bot+"fix issue 78")
	s.eventually(func() bool { return len(s.told(bob)) == 1 })
	const link = "This is <already under way: >, so I started nothing new."
	require.Equal(t, []string{link}, s.told(bob))
	require.Empty(t, s.shown(second.Place))
	s.ends(second.Place)

	third := s.write(s.channel, alice, bot+"can you fix issue 78?")
	s.press(s.card(third.Place), alice, "Start")
	s.eventually(func() bool {
		return len(s.told(alice)) == 1 && strings.HasSuffix(s.shown(third.Place)[0], "\n~ "+cardOver)
	})
	require.Equal(t, []string{link}, s.told(alice))
	require.Len(t, s.Started(), 1)
	s.stop(first.Place, s.Started()[0])
}

// TestTheWorkerDiesAfterTheStart and before the thread knows of its run.
func TestTheWorkerDiesAfterTheStart(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	s.Offer(offers...)
	stop := s.work()
	hold := make(chan struct{})
	s.Fail("StartRun", chattest.Fault{Lost: true}, chattest.Fault{Hold: hold})
	e := s.write(s.channel, alice, bot+"fix issue 78")
	s.eventually(func() bool { return s.Calls("StartRun") == 2 })
	go close(hold)
	stop()
	t.Cleanup(s.work())
	s.eventually(func() bool { return len(s.shown(e.Place)) == 1 })
	s.stop(e.Place, s.Started()[0])
	require.Len(t, s.Started(), 1)
	require.Len(t, s.Posts(), 2)
}
