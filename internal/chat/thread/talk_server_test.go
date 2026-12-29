package thread

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// newTalkService is a service whose channel has an agent.
func newTalkService(t *testing.T) *service {
	s := newAskService(t)
	s.AgentAnswers()
	return s
}

// answers has the channel's agent answer its turn n at place, and signal it.
func (s *service) answers(place chat.Place, n int, text string) {
	s.t.Helper()
	s.eventually(func() bool { return len(s.Asked()) >= n })
	s.Reply(place, "", n, text)
	s.signals(place)
}

func (s *service) signals(place chat.Place) {
	// The thread can have read the answer and ended before.
	_ = s.Client.SignalWorkflow(s.t.Context(), place.ThreadID(), "", engine.TurnChangedSignal, nil)
}

// TestATalkOnTheDevServer has two people talk with an agent that asks one of them something. Then the thread
// ends, and each later message has it live a short while again.
func TestATalkOnTheDevServer(t *testing.T) {
	t.Parallel()
	s := newTalkService(t)
	e := s.write(s.channel, alice, bot+"why is it red?")
	s.write(e.Place, bob, "clean up, too")
	s.eventually(func() bool { return len(s.Asked()) == 2 })
	s.AskPerson(e.Place, 1, inbox.TaskItem{Kind: engine.KindToolApproval, Title: "Delete the branch?"})
	s.signals(e.Place)
	s.eventually(func() bool { return len(s.shown(e.Place)) == 1 })
	s.press(s.Posts()[0], alice, "Approve")
	s.answers(e.Place, 1, "The budget test fails.")
	s.answers(e.Place, 2, "Done.")
	s.ends(e.Place)
	require.Equal(t, []string{"{b:Delete the branch?}\n~ <@UALICE> approved.", "The budget test fails.\n~ " + hintCalled, "Done."}, s.shown(e.Place))
	s.record(e.Place.ThreadID(), "chat_talk_thread_v1")
	for n := 3; n <= 5; n++ {
		s.write(e.Place, bob, fmt.Sprint("and ", n))
		s.answers(e.Place, n, fmt.Sprint("It is ", n))
		s.ends(e.Place)
		s.record(e.Place.ThreadID(), "chat_talk_again_v1")
	}
	require.Len(t, s.shown(e.Place), 6)
}

// TestMessagesWhileATalkEnds has each of many messages meet a thread that starts, works or ends, and an agent
// that answers at once. Each gets to the agent once and gets one answer, in order.
func TestMessagesWhileATalkEnds(t *testing.T) {
	t.Parallel()
	newTalkService(t).converses(40, func(chat.Place) {})
}

// converses has two people write messages, and an agent answer each at once. midway comes after half of them. It
// returns the thread's place once all is said.
func (s *service) converses(messages int, midway func(place chat.Place)) chat.Place {
	t := s.t
	t.Helper()
	e := s.write(s.channel, alice, bot+"0")
	ctx, stop := context.WithCancel(t.Context())
	var agent sync.WaitGroup
	agent.Go(func() {
		for n := 0; ctx.Err() == nil && n < messages; {
			if len(s.Asked()) > n {
				n++
				s.Reply(e.Place, "", n, fmt.Sprint("answer ", n))
				s.signals(e.Place)
			}
			time.Sleep(time.Millisecond)
		}
	})
	defer agent.Wait()
	defer stop()
	for i := 1; i < messages; i++ {
		if i == messages/2 {
			midway(e.Place)
		}
		s.write(e.Place, []chat.Person{alice, bob}[i%2], fmt.Sprint(i))
	}
	s.eventually(func() bool { return s.answered() >= messages })
	s.ends(e.Place)
	var texts, want, got, answers []string
	for _, a := range s.Asked() {
		texts = append(texts, a.Text)
	}
	for i := range messages {
		want = append(want, fmt.Sprint(i))
		answers = append(answers, fmt.Sprint("answer ", i+1))
	}
	for _, said := range s.shown(e.Place) {
		first, _, _ := strings.Cut(said, "\n")
		got = append(got, first)
	}
	require.Equal(t, want, texts)
	require.Equal(t, answers, got)
	return e.Place
}

// TestABusyAgentHoldsUpNobody has a read of its turns hang while somebody asks for a run, its status and a stop.
func TestABusyAgentHoldsUpNobody(t *testing.T) {
	t.Parallel()
	s := newTalkService(t)
	hold := make(chan struct{})
	s.Fail("ReadTurns", chattest.Fault{Hold: hold})
	e := s.write(s.channel, alice, bot+"why is it red?")
	s.eventually(func() bool { return len(s.Asked()) == 1 })
	s.signals(e.Place)
	s.eventually(func() bool { return s.Calls("ReadTurns") == 1 })
	s.write(e.Place, bob, "and since when?")
	s.eventually(func() bool { return len(s.Asked()) == 2 })
	s.write(e.Place, bob, "fix issue 78")
	s.eventually(func() bool { return slices.Contains(s.shown(e.Place), joined) })
	s.write(e.Place, bob, "status")
	s.eventually(func() bool { return len(s.told(bob)) == 1 })
	s.write(e.Place, bob, "stop")
	s.eventually(func() bool { return len(s.told(bob)) == 2 })
	require.Equal(t, askStop+"\n[Stop]", s.told(bob)[1])
	close(hold)
	s.answers(e.Place, 1, "The budget test fails.")
	s.answers(e.Place, 2, "Since noon.")
	s.eventually(func() bool { return slices.Contains(s.shown(e.Place), "Since noon.") })
	s.stop(e.Place, s.Started()[0])
}

// TestTheWorkerDiesWhileTheAgentGetsAMessage, and before the thread knows its turn. Nothing comes twice.
func TestTheWorkerDiesWhileTheAgentGetsAMessage(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	s.AgentAnswers()
	stop := s.work()
	hold := make(chan struct{})
	s.Fail("MessageAgent", chattest.Fault{Lost: true}, chattest.Fault{Hold: hold})
	e := s.write(s.channel, alice, bot+"why is it red?")
	s.eventually(func() bool { return s.Calls("MessageAgent") == 2 })
	go close(hold)
	stop()
	t.Cleanup(s.work())
	s.answers(e.Place, 1, "The budget test fails.")
	s.ends(e.Place)
	require.Len(t, s.Asked(), 1)
	require.Len(t, s.Posts(), 1)
}
