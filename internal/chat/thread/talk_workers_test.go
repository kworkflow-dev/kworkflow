package thread

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// replays replays each execution of the thread at place from its history, and returns how many continued another.
func (s *service) replays(place chat.Place) (continued int) {
	s.t.Helper()
	replayer := testutil.Replayer(s.t)
	registerWorkflows(replayer)
	for run := s.runID(place); run != ""; {
		h := s.history(place.ThreadID(), run)
		require.NoError(s.t, replayer.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{
			OriginalExecution: workflow.Execution{ID: place.ThreadID(), RunID: run}}))
		started := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
		if run = started.ContinuedExecutionRunId; run != "" {
			continued++
			continue
		}
		var in Input
		require.NoError(s.t, converter.GetDefaultDataConverter().FromPayloads(started.Input, &in))
		run = in.Previous
	}
	return continued
}

// TestTwoWorkersOfOneTalk have a bridge each. One stops midway and another starts. The thread continues as new
// every few messages, and each of its histories replays.
func TestTwoWorkersOfOneTalk(t *testing.T) {
	t.Parallel()
	// Temporal starts an execution at least a second after the one that it continues, so few continue here.
	s := newIdleService(t, 200)
	s.AgentAnswers()
	stop := s.work()
	t.Cleanup(s.work())
	place := s.converses(30, func(place chat.Place) {
		stop()
		t.Cleanup(s.work())
		// Temporal can give a task to a worker that stops. The next worker gets it only when it times out, and until then
		// Temporal can refuse new messages too. A post waits longest, until the lost try can no longer show up.
		require.Eventually(t, func() bool { return s.answered() == 15 && testutil.Idle(t.Context(), s.Client, place.ThreadID()) },
			sendFor+settleFor+testutil.Scale(30*time.Second), 20*time.Millisecond)
	})
	require.Positive(t, s.replays(place), "it continued as new")
}

// TestManyLongAnswers wait while the chat service takes no post, and the thread continues as new meanwhile. All of
// them together are more than Temporal lets a workflow carry. It isn't parallel, because its megabytes slow other tests down.
func TestManyLongAnswers(t *testing.T) {
	s := newService(t, 40)
	s.AgentAnswers()
	s.OneTurnARead()
	s.Always("Post", chattest.Limited(time.Second))
	const messages = 12
	e := s.write(s.channel, alice, bot+"0")
	for i := 1; i < messages; i++ {
		s.write(e.Place, []chat.Person{alice, bob}[i%2], fmt.Sprint(i))
	}
	s.eventually(func() bool { return len(s.Asked()) == messages })
	long := strings.Repeat("a", 250<<10)
	for n := 1; n <= messages; n++ {
		s.Reply(e.Place, "", n, fmt.Sprint(n, " ", long))
	}
	s.signals(e.Place)
	s.eventually(func() bool { return s.Calls("Post") > 0 })
	before := s.runID(e.Place)
	for i := range 6 {
		s.write(e.Place, bob, fmt.Sprint("@alice ", i))
	}
	s.eventually(func() bool { return s.runID(e.Place) != before })
	s.Always("Post", chattest.Fault{})
	s.reaches(messages, s.answered)
	s.ends(e.Place)
	for i, said := range s.shown(e.Place) {
		require.True(t, strings.HasPrefix(said, fmt.Sprint(i+1, " aaa")), i)
	}
}

// workerProcess has the URL of a bridge, the file with its token, the task queue of the worker, and "hangs" for one that
// never takes an event.
const workerProcess = "KW_TEST_CHAT_WORKER"

// TestAWorkerProcess is the worker that TestAKilledWorker and TestAWorkerKilledBeforeItTakesAnEvent kill.
func TestAWorkerProcess(t *testing.T) {
	args := strings.Split(os.Getenv(workerProcess), "|")
	if len(args) != 4 {
		t.Skip("the tests that kill it run it")
	}
	var options worker.Options
	if args[3] == "hangs" {
		options.Interceptors, options.DeadlockDetectionTimeout = []interceptor.WorkerInterceptor{&hangs{}}, time.Hour
	}
	c := testutil.Temporal(t, client.Options{Namespace: "kworkflow-test-chat", Identity: "killed"})
	w := testutil.Worker(c, args[2], options)
	Register(w, &Activities{Bridges: map[string]*chat.Client{"fake": chat.NewClient(args[0], args[1], time.Minute, slog.New(slog.DiscardHandler))}, Threads: Threads{Client: c, Queue: args[2]}, Retention: 24 * time.Hour})
	require.NoError(t, w.Run(nil))
}

// TestAKilledWorker dies at each step of a talk, once the bridge has done the step and before the worker hears
// so. The next worker finishes the talk, and the agent and the chat get nothing twice.
func TestAKilledWorker(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("Temporal takes 45 seconds to notice, and the thread a minute to look for a post")
	}
	for _, step := range []string{"read_thread", "requests", "message_agent", "read_turns", "post", "tell"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			s := newIdleService(t, 0)
			s.AgentAnswers()
			target, err := url.Parse(s.Bridge(t))
			require.NoError(t, err)
			did, dead := make(chan struct{}), make(chan struct{})
			var once sync.Once
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.ModifyResponse = func(r *http.Response) error {
				if strings.HasSuffix(r.Request.URL.Path, "/"+step) {
					once.Do(func() { close(did) })
					<-dead
				}
				return nil
			}
			bridge := httptest.NewServer(proxy)
			t.Cleanup(bridge.Close)
			doomed := exec.CommandContext(t.Context(), os.Args[0], "-test.run", "^TestAWorkerProcess$")
			doomed.Env = append(os.Environ(), workerProcess+"="+strings.Join([]string{bridge.URL, chattest.Token(t), s.Queue, ""}, "|"))
			require.NoError(t, doomed.Start())
			kill := sync.OnceFunc(func() { _ = doomed.Process.Kill(); _ = doomed.Wait(); close(dead) })
			t.Cleanup(kill)

			e := s.Say(s.channel, alice, bot+"one")
			second := s.Say(e.Place, bob, "two")
			var delivered sync.WaitGroup
			delivered.Go(func() {
				// The bridge gives a delivery that got no answer again.
				deliver := func(event chat.Event) {
					for s.Deliver(t.Context(), event) != nil && t.Context().Err() == nil {
						time.Sleep(100 * time.Millisecond)
					}
				}
				deliver(e)
				deliver(second)
				if step != "tell" {
					// A note that the kill cuts off goes out twice, which only the last step is about. The
					// worker would also find this message when it reads the thread.
					<-dead
				}
				deliver(s.Say(e.Place, bob, bot))
			})
			// until has the agent answer what it gets until is.
			until := func(is func() bool) {
				t.Helper()
				require.Eventually(t, func() bool {
					for n := range s.Asked() {
						s.Reply(e.Place, "", n+1, fmt.Sprint("answer ", n+1))
					}
					s.signals(e.Place)
					return is()
				}, 5*time.Minute, 50*time.Millisecond)
			}
			until(func() bool {
				select {
				case <-did:
					return true
				default:
					return false
				}
			})
			kill()
			t.Cleanup(s.work())
			until(func() bool { return s.answered() == 2 && len(s.told(bob)) > 0 })
			delivered.Wait()
			s.ends(e.Place)
			shown := s.shown(e.Place)
			for _, person := range []chat.Person{alice, bob} {
				// Temporal needs most of the minute after which a writer hears that their message waits.
				if i := slices.Index(shown, "<@"+person.ID+">"+late); i >= 0 {
					shown = slices.Delete(shown, i, i+1)
				}
			}
			require.Equal(t, []string{"answer 1\n~ " + hintCalled, "answer 2"}, shown)
			asked := s.Asked()
			require.Len(t, asked, 2)
			require.Equal(t, []string{"one", "two"}, []string{asked[0].Text, asked[1].Text})
			notes := s.told(bob)
			require.Equal(t, []string{agentNoText}, slices.Compact(slices.Clone(notes)))
			if step != "tell" {
				require.Len(t, notes, 1)
			}
			s.replays(e.Place)
		})
	}
}
