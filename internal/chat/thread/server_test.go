package thread

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// service is a chat service with a worker and a Temporal dev server, in real time.
type service struct {
	*chattest.Fake
	Threads
	t *testing.T
	// id is the test's run, and channel shows it. No other test on the server has them.
	id      string
	channel chat.Place
	// retention is what the workers take for Temporal's.
	retention time.Duration
	// tasks, readTask and pace are those of the Activities that show an agent's work.
	tasks    func(context.Context, string) (string, []engine.AgentTask, error)
	readTask func(context.Context, engine.AgentTask) (*kagent.Task, error)
	pace     Pace
	// lost is how much longer the thread may take because a worker stopped or died.
	lost time.Duration
}

// work starts a worker, and returns what stops it.
func (s *service) work() (stop func()) { return s.workWith(worker.Options{}) }

func (s *service) workWith(options worker.Options) (stop func()) {
	s.t.Helper()
	options.WorkerStopTimeout = time.Second
	w := testutil.Worker(s.Client, s.Queue, options)
	Register(w, &Activities{Bridges: map[string]*chat.Client{"fake": s.Serve(s.t)}, Threads: s.Threads, Tasks: s.tasks, ReadTask: s.readTask, Pace: s.pace, Retention: s.retention})
	require.NoError(s.t, w.Start())
	return func() {
		w.Stop()
		s.losesTasks()
	}
}

func newService(t *testing.T, continueAfter int) *service {
	s := newIdleService(t, continueAfter)
	t.Cleanup(s.work())
	return s
}

func newIdleService(t *testing.T, continueAfter int) *service {
	c := testutil.Temporal(t, client.Options{Namespace: "kworkflow-test-chat", Identity: "test"})
	s := &service{Fake: chattest.New(time.Now), Client: c, Queue: testutil.Queue(t), continueAfter: continueAfter, retention: 24 * time.Hour, t: t}
	s.id, s.channel = "run/team-a/"+s.Queue, channel
	s.channel.Channel = s.Queue
	return s
}

// begin opens the thread of run, and returns its place.
func (s *service) begin(run inbox.RunDetail) chat.Place {
	s.t.Helper()
	run.ID = s.id
	s.SetRun(run)
	require.NoError(s.t, s.Open(s.t.Context(), s.id, s.channel))
	s.t.Cleanup(func() {
		_ = s.Client.TerminateWorkflow(context.Background(), engine.OpenerID(s.id), "", "the test is over")
	})
	s.eventually(func() bool { return len(s.Posts()) == 1 })
	place := s.Posts()[0].Place
	s.eventually(func() bool {
		_, err := s.Client.DescribeWorkflow(s.t.Context(), place.ThreadID(), "")
		return err == nil
	})
	s.t.Cleanup(func() { _ = s.Client.TerminateWorkflow(context.Background(), place.ThreadID(), "", "the test is over") })
	return place
}

func (s *service) eventually(is func() bool) {
	s.t.Helper()
	require.Eventually(s.t, is, s.lost+testutil.Scale(30*time.Second), 20*time.Millisecond)
}

// losesTasks makes eventually wait for tasks that a stopped worker lost. Temporal gives a lost activity to the next worker
// only when it times out. A post takes longest, because the thread waits until the lost try can no longer show up.
func (s *service) losesTasks() { s.lost = sendFor + settleFor }

// reaches waits until count is n, as long as eventually for each step and 3 minutes in all without lost tasks.
func (s *service) reaches(n int, count func() int) {
	s.t.Helper()
	began := time.Now()
	for i := range n {
		s.eventually(func() bool { return count() > i })
		require.Less(s.t, time.Since(began), s.lost+testutil.Scale(3*time.Minute), "%d of %d came", i+1, n)
	}
	require.Equal(s.t, n, count())
}

func (s *service) idle(place chat.Place) {
	s.t.Helper()
	s.eventually(func() bool { return testutil.Idle(s.t.Context(), s.Client, place.ThreadID()) })
}

func (s *service) say(place chat.Place, text string) chat.Event {
	s.t.Helper()
	e := s.Say(place, alice, text)
	require.NoError(s.t, s.Deliver(s.t.Context(), e))
	return e
}

// show has the inbox show run, and the run signal its thread at place.
func (s *service) show(place chat.Place, run inbox.RunDetail) {
	s.t.Helper()
	run.ID = s.id
	s.SetRun(run)
	err := s.Client.SignalWorkflow(s.t.Context(), place.ThreadID(), "", engine.RunChangedSignal, nil)
	if _, ended := errors.AsType[*serviceerror.NotFound](err); ended && run.Close != nil {
		return // The thread read the end of the run just before the signal.
	}
	require.NoError(s.t, err)
}

func (s *service) close(place chat.Place) {
	s.t.Helper()
	s.show(place, leaves(s.Run(s.id), new(time.Now()), statusCompleted, ir.Result{}))
}

// ends waits for the thread at place to end.
func (s *service) ends(place chat.Place) (out State) {
	s.t.Helper()
	require.NoError(s.t, s.Client.GetWorkflow(s.t.Context(), place.ThreadID(), "").Get(s.t.Context(), &out))
	return out
}

// TestAThreadThatEndedKnowsItsMessages has messages come again to a thread that ended. Model: no-kept.
func TestAThreadThatEndedKnowsItsMessages(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(fixing())
	first := s.say(place, "first")
	s.eventually(func() bool { return len(s.Posts()) == 2 })
	s.close(place)
	s.ends(place)
	posts := len(s.Posts())
	for range 2 {
		require.NoError(t, s.Deliver(t.Context(), first))
		require.True(t, s.ends(place).Told[closedKey])
	}
	require.Equal(t, []string{"first"}, s.Sent(s.id))
	require.Len(t, s.Posts(), posts)

	s.say(place, "thanks")
	s.ends(place)
	require.Equal(t, "This is over. "+noReader, drawn(s.Posts()[posts].Post))
}

// TestAContinuedThreadKnowsItsMessages continues as new every few events, with a post that waits for the
// chat service. Model: no-carry and no-keepOwed.
func TestAContinuedThreadKnowsItsMessages(t *testing.T) {
	t.Parallel()
	s := newService(t, 40)
	place := s.begin(fixing())
	began := s.runID(place)
	s.Fail("Post", chattest.Limited(2*time.Second), chattest.Limited(2*time.Second))
	var want []string
	for i := range 12 {
		e := s.say(place, fmt.Sprintf("message %d", i))
		want = append(want, e.Message.Text)
		require.NoError(t, s.Deliver(t.Context(), e))
	}
	s.eventually(func() bool { return s.answered() == 12 })
	s.close(place)
	s.ends(place)
	require.Equal(t, want, s.Sent(s.id))
	require.Equal(t, 12, s.answered())
	require.NotEqual(t, began, s.runID(place), "it continued as new")
}

func (s *service) runID(place chat.Place) string {
	s.t.Helper()
	d, err := s.Client.DescribeWorkflow(s.t.Context(), place.ThreadID(), "")
	require.NoError(s.t, err)
	return d.WorkflowExecution.RunID
}

// answered counts the messages that posts answer. A message that two posts answer counts twice.
func (s *service) answered() int {
	n := 0
	for _, m := range s.Posts() {
		n += len(m.Answers)
	}
	return n
}

// TestAnEventWhileTheThreadEnds delivers messages to a thread that ends after each one that it answers.
// Model: no-recheck.
func TestAnEventWhileTheThreadEnds(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(fixing())
	s.close(place)
	s.ends(place)
	const messages = 60
	var wg sync.WaitGroup
	for i := range messages {
		// The spread has some meet the thread as it starts, works and ends. It proves nothing by its length.
		time.Sleep(rand.N(30 * time.Millisecond))
		wg.Go(func() {
			if err := s.Deliver(t.Context(), s.Say(place, alice, fmt.Sprint(i))); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	s.reaches(messages, s.answered)
	s.ends(place)
	require.Equal(t, messages, s.answered())
}

// TestTwoOpenersOfOneRun has two bridges ask for one, at once and after it ended. Model: no-oneOpener.
func TestTwoOpenersOfOneRun(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := s.Open(t.Context(), s.id, s.channel); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	_ = s.Client.TerminateWorkflow(t.Context(), engine.OpenerID(s.id), "", "the test is over")
	require.NoError(t, s.Open(t.Context(), s.id, s.channel))
	d, err := s.Client.DescribeWorkflow(t.Context(), engine.OpenerID(s.id), "")
	require.NoError(t, err)
	require.NotEqual(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, d.Status, "a run gets no second opener")
}

// TestAWholeThreadOnTheDevServer is the thread of a typical run: five steps, a decision, a message to
// another person, two to an agent and the end. It records the history that TestReplayRecordedThreads replays when
// KW_E2E_RECORD_DIR is set.
func TestAWholeThreadOnTheDevServer(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	planning := runs(pushing(), "plan", clock(9, 0))
	planning.Agent = "lead"
	place := s.begin(planning)
	next := func(run inbox.RunDetail, posts int) {
		t.Helper()
		now := s.Run(s.id)
		run.Messages, run.Waiting = now.Messages, now.Waiting
		s.show(place, run)
		s.eventually(func() bool { return len(s.Posts()) == 1+posts })
	}
	asking := moves(planning, "plan", planned, "approve_plan")
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	next(asking, 2)
	task := s.Posts()[2]
	require.NoError(t, s.Deliver(t.Context(), s.Click(task, alice, "Approve")))
	writing := moves(asking, "approve_plan", "", "implement")
	writing.Decisions = []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true}}
	next(about(writing, 1, []engine.ShownEvent{remark("alice", "Split this.", "1")}), 4)
	writing = about(writing, 1, []engine.ShownEvent{remark("alice", "Split them.", "1")})
	next(writing, 4)
	s.eventually(func() bool { return drawn(s.Posts()[4].Post) == wrote("alice", "Split them.") })
	s.say(place, "@bob did you see this?")
	for i, text := range []string{"how far are you?", "and the tests?"} {
		s.say(place, text)
		s.eventually(func() bool { return len(s.Sent(s.id)) == i+1 })
		s.Reply(place, s.id, i+1, "Nearly there.")
		s.signals(place)
		s.eventually(func() bool { return len(s.Posts()) == 6+i })
	}
	onCI := moves(writing, "implement", fixed, "ci")
	next(onCI, 7)
	next(moves(onCI, "ci", passed, "review"), 8)
	s.close(place)
	s.ends(place)
	s.eventually(func() bool { return strings.Contains(drawn(s.Posts()[0].Post), "\nDone, ") })
	require.Equal(t, "✓ I'm done. 2 messages still waited for me.", drawn(s.Posts()[9].Post))
	s.record(place.ThreadID(), "chat_thread_v1")
	s.record(engine.OpenerID(s.id), "chat_opener_v1")
}

// TestAnInterruptOnTheDevServer has the worker restart between the note and the press.
func TestAnInterruptOnTheDevServer(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	stop := s.work()
	run := takesMessages()
	run.Agent = ""
	place := s.begin(run)
	told := func() (out []chattest.Message) {
		for _, m := range s.Posts() {
			if m.To == alice.ID {
				out = append(out, m)
			}
		}
		return out
	}
	s.say(place, "use a channel")
	s.eventually(func() bool { return len(told()) == 1 })
	stop()
	s.work()
	press := s.Click(told()[0], alice, "Interrupt now")
	for range 2 {
		require.NoError(t, s.Deliver(t.Context(), press))
	}
	s.eventually(func() bool { return len(told()) == 2 })
	require.Equal(t, interrupting, drawn(told()[1].Post))
	s.close(place)
	s.ends(place)
	require.Len(t, told(), 2)
	require.Equal(t, 1, s.Calls("InterruptRun"))
	s.record(place.ThreadID(), "chat_thread_interrupted_v1")
}

// TestARefusedPersonOnTheDevServer has a record refuse alice while the run's agent works on her first message. The
// thread can't read her answer, and the run doesn't take her second message.
func TestARefusedPersonOnTheDevServer(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(atWork())
	s.say(place, "why a channel?")
	s.eventually(func() bool { return len(s.Sent(s.id)) == 1 })
	refused := chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}}
	s.Always("ReadTurns", refused)
	s.Always("MessageRun", refused)
	s.Reply(place, s.id, 1, "It blocks.")
	s.signals(place)
	s.eventually(func() bool { return len(s.told(alice)) == 1 })
	s.say(place, "use a file")
	s.eventually(func() bool { return len(s.told(alice)) == 2 })
	require.Equal(t, []string{personRefused, maybeKept}, s.told(alice))
	s.close(place)
	s.ends(place)
	require.Len(t, s.Sent(s.id), 1)
	s.record(place.ThreadID(), "chat_refused_thread_v1")
}

// record logs what the history of id costs, and writes it down when KW_E2E_RECORD_DIR is set.
func (s *service) record(id, name string) {
	s.t.Helper()
	s.recordRun(id, "", name)
}

func (s *service) history(id, run string) *history.History {
	s.t.Helper()
	iter := s.Client.GetWorkflowHistory(s.t.Context(), id, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var h history.History
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(s.t, err)
		h.Events = append(h.Events, event)
	}
	return &h
}

func (s *service) recordRun(id, run, name string) {
	s.t.Helper()
	h := s.history(id, run)
	s.t.Logf("%s: %d events, %d bytes", name, len(h.Events), proto.Size(h))
	dir := os.Getenv("KW_E2E_RECORD_DIR")
	if dir == "" {
		return
	}
	data, err := protojson.MarshalOptions{Indent: "  "}.Marshal(h)
	require.NoError(s.t, err)
	require.NoError(s.t, os.WriteFile(filepath.Join(dir, name+".json"), data, 0o600))
	require.NoError(s.t, os.WriteFile(filepath.Join(dir, name+".workflowid"), []byte(id), 0o600))
}

// TestAnInvalidEvent doesn't reach Temporal, and the bridge that sent it hears so.
func TestAnInvalidEvent(t *testing.T) {
	t.Parallel()
	at := channel
	at.Thread = "m1"
	for name, tt := range map[string]struct {
		change func(*chat.Event)
		want   error
	}{
		"no message ID":              {func(e *chat.Event) { e.Message.ID = "" }, ErrInvalid},
		"no thread":                  {func(e *chat.Event) { e.Place = channel }, ErrInvalid},
		"another kind":               {func(e *chat.Event) { e.Kind = "joined" }, ErrInvalid},
		"a click without a click":    {func(e *chat.Event) { e.Kind = chat.Clicked }, ErrInvalid},
		"a message with a click":     {func(e *chat.Event) { e.Click = &chat.Click{} }, ErrInvalid},
		"a text that is too long":    {func(e *chat.Event) { e.Message.Text = strings.Repeat("a", MaxEvent) }, ErrTooLarge},
		"one that JSON makes longer": {func(e *chat.Event) { e.Message.Text = strings.Repeat("<", MaxEvent/6) }, ErrTooLarge},
	} {
		e := chat.Event{Kind: chat.Written, Place: at, Message: chat.Message{ID: "m2", Person: &alice, Text: "hello", At: *clock(9, 0)}}
		tt.change(&e)
		require.ErrorIs(t, Threads{}.Deliver(t.Context(), e), tt.want, name)
	}
}

// TestARestartRepeatsNothing stops the worker and its bridge after a private note, an answer and a refusal
// to a stranger. The next bridge tells of every message again, while the thread runs and after it ended.
func TestARestartRepeatsNothing(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	stop := s.work()
	place := s.begin(fixing())
	events := []chat.Event{s.say(place, "status"), s.say(place, "use a channel")}
	stranger := s.Say(place, chat.Person{ID: "UCAROL"}, "me too")
	require.NoError(t, s.Deliver(t.Context(), stranger))
	events = append(events, stranger)
	s.eventually(func() bool { return len(s.Posts()) == 4 })
	again := func() {
		for _, e := range events {
			require.NoError(t, s.Deliver(t.Context(), e))
		}
	}
	s.idle(place)
	stop()
	t.Cleanup(s.work())
	again()
	s.close(place)
	s.ends(place)
	require.Len(t, s.Posts(), 5, "the first message, two notes, an answer and the end")
	again()
	s.ends(place)
	require.Len(t, s.Posts(), 5)
	require.Equal(t, []string{"use a channel"}, s.Sent(s.id))
}

// TestAChangeWhileOneIsOnItsWay shows the newest text, though the bridge still has the one before.
func TestAChangeWhileOneIsOnItsWay(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(fixing())
	hold := make(chan struct{})
	s.Fail("Change", chattest.Fault{Hold: hold})
	s.show(place, moves(fixing(), "implement", fixed, "review"))
	s.eventually(func() bool { return s.Calls("Change") == 1 })
	s.close(place)
	s.eventually(func() bool {
		d, err := s.Client.DescribeWorkflow(t.Context(), place.ThreadID(), "")
		return err == nil && len(s.Posts()) == 3 && len(d.RawResponse.PendingActivities) == 1 && d.RawResponse.PendingWorkflowTask == nil
	})
	close(hold)
	s.ends(place)
	require.Contains(t, drawn(s.Posts()[0].Post), "\nDone, ")
}

// TestAnEditThatStartsTheThread reaches the answer that quotes the message, though the thread ended.
func TestAnEditThatStartsTheThread(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(atWork())
	e := s.say(place, "the token is hunter2")
	// With a second message, the answer has to quote the first.
	s.say(place, "hm")
	s.eventually(func() bool { return len(s.Sent(s.id)) == 2 })
	s.Reply(place, s.id, 1, "I got it.")
	require.NoError(t, s.Client.SignalWorkflow(t.Context(), place.ThreadID(), "", engine.TurnChangedSignal, nil))
	answer := func() string {
		for _, m := range s.Posts() {
			if m.Key == heardKey+e.Message.ID {
				return drawn(m.Post)
			}
		}
		return ""
	}
	s.eventually(func() bool { return strings.Contains(answer(), "I got it.") })
	require.Contains(t, answer(), "hunter2")
	s.close(place)
	s.ends(place)
	require.NoError(t, s.Deliver(t.Context(), s.Edit(e, "the token is wrong")))
	s.ends(place)
	require.Contains(t, answer(), editedAfter)
	require.NotContains(t, answer(), "hunter2")
	require.Equal(t, []string{"the token is hunter2", "hm"}, s.Sent(s.id), "the run gets the message once")
}

// TestTwoEditsOfAMessage each reach the thread, and Temporal takes neither for the other.
func TestTwoEditsOfAMessage(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	place := s.begin(fixing())
	// A read would find what no delivery brought.
	s.Always("ReadThread", chattest.Refused)
	e := s.say(place, "use a chanel")
	s.eventually(func() bool { return len(s.Posts()) == 2 })
	require.NoError(t, s.Deliver(t.Context(), s.Edit(e, "use a channel")))
	last := s.Edit(e, "use a mutex")
	require.NoError(t, s.Deliver(t.Context(), last))
	s.close(place)
	out := s.ends(place)
	i := slices.IndexFunc(out.Heard, func(h Heard) bool { return h.ID == e.Message.ID })
	require.True(t, out.Heard[i].Edited.Equal(last.Message.Edited))
}

// TestAReplyThatNobodyCanPlace comes before the opener told the thread its run, to a thread that the bot
// may not read. The thread keeps it until it knows its run, also when it ended meanwhile.
func TestAReplyThatNobodyCanPlace(t *testing.T) {
	t.Parallel()
	s := newService(t, 0)
	run := fixing()
	run.ID = s.id
	s.SetRun(run)
	place := s.channel
	place.Thread = s.Post(t.Context(), chat.PostCall{Place: s.channel, Post: firstMessage(run, nil, time.Time{})}, nil).Messages[0]
	t.Cleanup(func() { _ = s.Client.TerminateWorkflow(context.Background(), place.ThreadID(), "", "the test is over") })
	s.Always("ReadThread", chattest.Refused)
	e := s.say(place, "yes, go on, the token is hunter2")
	gone := s.say(place, "wait")
	s.ends(place)
	require.NoError(t, s.Deliver(t.Context(), s.Edit(e, "yes, go on")))
	require.NoError(t, s.Deliver(t.Context(), s.Delete(place, gone.Message.ID)))
	s.ends(place)
	require.NoError(t, s.signal(t.Context(), place, showSignal, Shows{Run: s.id}))
	s.eventually(func() bool { return len(s.Sent(s.id)) == 1 })
	s.close(place)
	s.ends(place)
	require.Equal(t, []string{"yes, go on"}, s.Sent(s.id))
}
