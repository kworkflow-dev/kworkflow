package thread

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// deliverTwice has the bridge deliver each of events, and all of them again.
func (s *service) deliverTwice(events ...chat.Event) {
	s.t.Helper()
	for range 2 {
		for _, e := range events {
			require.NoError(s.t, s.Deliver(s.t.Context(), e))
		}
	}
}

// TestEventsWithoutAWorker begin a thread, change and delete what it says and press a button in it, each twice and with
// no worker. No read of the thread brings them, so the next worker has them from Temporal. They come once more after
// the thread ended, and in one case each few of them have it continue as new.
func TestEventsWithoutAWorker(t *testing.T) {
	t.Parallel()
	for name, continueAfter := range map[string]int{"the thread ends": 0, "it continues as new": 20} {
		t.Run(name, func(t *testing.T) {
			s := newIdleService(t, continueAfter)
			s.Offer(offers...)
			s.Always("ReadThread", chattest.Refused)
			first := s.write(s.channel, alice, bot+"fix issue 78 in c/d")
			place := first.Place
			s.deliverTwice(first)
			stop := s.work()
			card := s.card(place)
			s.ends(place)
			stop()

			click := s.Click(card, alice, "Cancel")
			reply, gone := s.Say(place, bob, bot+"fix isue 77"), s.Say(place, bob, bot+"fix issue 79 in c/d")
			events := []chat.Event{click, reply, s.Edit(reply, bot+"fix issue 78"), gone, s.Delete(place, gone.Message.ID)}
			s.deliverTwice(events...)
			stop = s.work()
			s.eventually(func() bool { return len(s.Started()) == 1 })
			run := s.Started()[0]
			shown := func() string { return strings.Join(s.shown(place), "\n") }
			s.eventually(func() bool { return strings.Contains(shown(), "<@UALICE> cancelled this.") })
			s.idle(place)
			stop()

			last := s.Say(place, bob, "use a channel")
			events = append(events, first, last)
			s.deliverTwice(events...)
			t.Cleanup(s.work())
			s.eventually(func() bool { return len(s.Sent(run)) == 1 })
			s.stop(place, run)
			said := shown()
			s.deliverTwice(events...)
			s.ends(place)
			require.Equal(t, said, shown())
			require.Equal(t, []string{last.Message.Text}, s.Sent(run))
			require.Len(t, s.Started(), 1)
			require.Equal(t, 1, strings.Count(said, "shall I start this?"), "the deleted message gets no card")
			require.Empty(t, append(s.told(alice), s.told(bob)...))
			require.Equal(t, continueAfter > 0, s.replays(place) > 0)
		})
	}
}

// TestABurstWithoutAWorker reaches the run once and in order.
func TestABurstWithoutAWorker(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	stop := s.work()
	place := s.begin(fixing())
	s.Always("ReadThread", chattest.Refused)
	s.idle(place)
	stop()
	var events []chat.Event
	var want []string
	for i := range 200 {
		events = append(events, s.Say(place, []chat.Person{alice, bob}[i%2], fmt.Sprint("message ", i)))
		want = append(want, events[i].Message.Text)
	}
	s.deliverTwice(events...)
	t.Cleanup(s.work())
	// 200 answers take 18 s with one CPU, the race detector and the other tests around, so the bound is longer than the usual 30.
	require.Eventually(t, func() bool { return s.answered() == len(events) }, testutil.Scale(2*time.Minute), 20*time.Millisecond)
	s.deliverTwice(events[0], events[len(events)-1])
	s.close(place)
	s.ends(place)
	require.Equal(t, want, s.Sent(s.id))
	require.Equal(t, len(events), s.answered())
}

// TestMoreThanAThreadCarries to its next execution waits while no worker runs, until the bridge hears that the thread is
// full. Then the thread acts on all of it, and takes more. It isn't parallel, because its megabytes slow other tests down.
func TestMoreThanAThreadCarries(t *testing.T) {
	s := newIdleService(t, 0)
	stop := s.work()
	place := s.begin(fixing())
	s.eventually(func() bool { return s.Calls("ReadRun") >= 2 })
	s.idle(place)
	stop()
	want := s.fill(place, strings.Repeat("a", MaxEvent-(1<<10)))
	require.Greater(t, len(want), maxQueued/MaxEvent)
	full := s.runID(place)
	t.Cleanup(s.work())
	s.reaches(len(want), s.answered)
	s.eventually(func() bool { return s.runID(place) != full })
	h := s.history(place.ThreadID(), full)
	t.Logf("%d events of people made a history of %d events and %d bytes", len(want), len(h.Events), h.Size())
	want = append(want, s.say(place, "and now?").Message.Text)
	s.eventually(func() bool { return s.answered() == len(want) })
	s.close(place)
	s.ends(place)
	require.Equal(t, want, s.Sent(s.id))
}

// fill delivers messages with text to the thread at place until it is full, and returns those that Temporal took. Each
// comes twice, which fills the history with half as many to act on.
func (s *service) fill(place chat.Place, text string) (took []string) {
	s.t.Helper()
	for {
		e := s.Say(place, alice, fmt.Sprint(len(took), " ", text))
		err := s.Deliver(s.t.Context(), e)
		if errors.Is(err, ErrFull) {
			s.Delete(place, e.Message.ID)
			return took
		}
		require.NoError(s.t, err)
		took = append(took, e.Message.Text)
		if err := s.Deliver(s.t.Context(), e); !errors.Is(err, ErrFull) {
			require.NoError(s.t, err)
		}
	}
}

// TestManySmallEvents fill a thread long before Temporal would terminate it. The next execution has room.
func TestManySmallEvents(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	e := s.write(s.channel, alice, bot+"why is it red?")
	require.InDelta(t, maxHistory/2, len(s.fill(e.Place, "a")), 10)
	require.NoError(t, s.Client.TerminateWorkflow(t.Context(), e.Place.ThreadID(), "", "an operator gave up on it"))
	s.write(e.Place, alice, bot+"and now?")
}

// lastLook has then run when an execution of the workflow type has decided how it ends, and before Temporal hears so.
type lastLook struct {
	interceptor.WorkerInterceptorBase
	interceptor.WorkflowInboundInterceptorBase
	workflow string
	then     func(err error)
}

func (l lastLook) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	l.Next = next
	return &l
}

func (l *lastLook) ExecuteWorkflow(ctx workflow.Context, in *interceptor.ExecuteWorkflowInput) (any, error) {
	out, err := l.Next.ExecuteWorkflow(ctx, in)
	if workflow.GetInfo(ctx).WorkflowType.Name == l.workflow {
		l.then(err)
	}
	return out, err
}

// TestAnEventAfterTheLastLook comes while the workflow task that ends the thread, or continues it as new, is on its way.
// Temporal refuses that, and the same execution takes the event.
func TestAnEventAfterTheLastLook(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		continueAfter int
		as            func(error) bool
	}{
		"the end":         {0, func(err error) bool { return err == nil }},
		"continue as new": {40, workflow.IsContinueAsNewError},
	} {
		t.Run(name, func(t *testing.T) {
			s := newIdleService(t, tt.continueAfter)
			s.Always("ReadThread", chattest.Refused)
			var place chat.Place
			var run string
			var once sync.Once
			begun := make(chan struct{})
			t.Cleanup(s.workWith(worker.Options{Interceptors: []interceptor.WorkerInterceptor{&lastLook{workflow: WorkflowName, then: func(err error) {
				if tt.as(err) {
					once.Do(func() {
						<-begun
						run = s.runID(place)
						s.deliverTwice(s.Say(place, bob, "just in time"))
					})
				}
			}}}}))
			place = s.begin(fixing())
			close(begun)
			want := []string{"just in time"}
			if tt.continueAfter > 0 {
				want = nil
				for i := range 8 {
					want = append(want, s.say(place, fmt.Sprint(i)).Message.Text)
				}
				want = append(want, "just in time")
			} else {
				s.close(place)
				s.ends(place)
			}
			s.eventually(func() bool { return s.answered() == len(want) })
			if tt.continueAfter > 0 {
				s.close(place)
				require.ElementsMatch(t, want, s.Sent(s.id))
			}
			s.ends(place)
			require.Equal(t, len(want), s.answered())
			refused := 0
			for _, e := range s.history(place.ThreadID(), run).Events {
				if e.GetWorkflowTaskFailedEventAttributes().GetCause() == enumspb.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND {
					refused++
				}
			}
			require.Equal(t, 1, refused)
		})
	}
}

// TestASignalAfterTheOpenersLastLook comes while the workflow task that ends the opener is on its way. The opener ends
// all the same, and the thread has told how the run ended once.
func TestASignalAfterTheOpenersLastLook(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	var once sync.Once
	looked := make(chan struct{})
	opener := engine.OpenerID(s.id)
	t.Cleanup(s.workWith(worker.Options{Interceptors: []interceptor.WorkerInterceptor{&lastLook{workflow: OpenerName, then: func(error) {
		once.Do(func() {
			_ = s.Client.SignalWorkflow(t.Context(), opener, "", engine.RunChangedSignal, "late")
			close(looked)
		})
	}}}}))
	place := s.begin(leaves(fixing(), new(time.Now()), statusCompleted, ir.Result{}))
	<-looked
	require.NoError(t, s.Client.GetWorkflow(t.Context(), opener, "").Get(t.Context(), nil))
	s.ends(place)
	require.Len(t, s.Posts(), 2, "the first message and how the run ended")
}

// hangs has a worker never finish the first workflow task that has an event.
type hangs struct {
	interceptor.WorkerInterceptorBase
	interceptor.WorkflowInboundInterceptorBase
}

func (h hangs) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	h.Next = next
	return &h
}

func (hangs) HandleSignal(workflow.Context, *interceptor.HandleSignalInput) error { select {} }

// TestAWorkerKilledBeforeItTakesAnEvent had the event and told Temporal nothing. The next worker takes it once.
func TestAWorkerKilledBeforeItTakesAnEvent(t *testing.T) {
	t.Parallel()
	s := newIdleService(t, 0)
	s.AgentAnswers()
	doomed := exec.CommandContext(t.Context(), os.Args[0], "-test.run", "^TestAWorkerProcess$")
	doomed.Env = append(os.Environ(), workerProcess+"="+strings.Join([]string{s.Bridge(t), chattest.Token(t), s.Queue, "hangs"}, "|"))
	require.NoError(t, doomed.Start())
	kill := sync.OnceFunc(func() { _ = doomed.Process.Kill(); _ = doomed.Wait(); s.losesTasks() })
	t.Cleanup(kill)
	e := s.write(s.channel, alice, bot+"why is it red?")
	s.eventually(func() bool {
		d, err := s.Client.DescribeWorkflow(t.Context(), e.Place.ThreadID(), "")
		return err == nil && d.RawResponse.GetPendingWorkflowTask().GetState() == enumspb.PENDING_WORKFLOW_TASK_STATE_STARTED
	})
	kill()
	require.NoError(t, s.Deliver(t.Context(), e))
	t.Cleanup(s.work())
	s.answers(e.Place, 1, "The budget test fails.")
	s.ends(e.Place)
	require.Len(t, s.Asked(), 1)
	require.Len(t, s.shown(e.Place), 1)
}

// TestAnEventOlderThanTheRetention waited that long for a worker, at first in a new thread and then in one that ended before.
// The thread takes it, and nothing again of what the execution before took, though Temporal has deleted that one's
// record meanwhile.
func TestAnEventOlderThanTheRetention(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("Temporal takes about 20 seconds to delete a record")
	}
	s := newIdleService(t, 0)
	s.retention = 3 * time.Second
	s.AgentAnswers()
	alone := s.write(s.channel, alice, bot+"why is it red?")
	time.Sleep(s.retention + time.Second)
	stop := s.work()
	s.answers(alone.Place, 1, "The budget test fails.")
	s.ends(alone.Place)

	first := s.write(s.channel, alice, bot+"who broke it?")
	s.eventually(func() bool { return len(s.Asked()) == 2 })
	s.answers(first.Place, 1, "Nobody.")
	s.ends(first.Place)
	stop()
	before := &commonpb.WorkflowExecution{WorkflowId: first.Place.ThreadID(), RunId: s.runID(first.Place)}
	second := s.write(first.Place, alice, bot+"since when?")
	s.deliverTwice(first)
	_, err := s.Client.WorkflowService().DeleteWorkflowExecution(t.Context(), &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "kworkflow-test-chat", WorkflowExecution: before})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := s.Client.DescribeWorkflow(t.Context(), before.WorkflowId, before.RunId)
		_, gone := errors.AsType[*serviceerror.NotFound](err)
		return gone
	}, 2*time.Minute, 100*time.Millisecond)
	t.Cleanup(s.work())
	s.eventually(func() bool { return len(s.Asked()) == 3 })
	s.answers(second.Place, 2, "Since noon.")
	s.ends(second.Place)
	require.Equal(t, 3, s.Calls("MessageAgent"), "an agent whose conversation has ended would answer the first message again")
	require.Len(t, s.shown(second.Place), 2)
}
