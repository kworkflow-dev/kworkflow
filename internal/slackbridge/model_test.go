package slackbridge

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// approveOn is alice's click on Approve of the task message p.
func approveOn(p post) slack.InteractionCallback {
	button := p.blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet[0].(*slack.ButtonBlockElement)
	var cb slack.InteractionCallback
	cb.Type = slack.InteractionTypeBlockActions
	cb.Team.ID, cb.User.ID = "T1", "UALICE"
	cb.Container.ChannelID, cb.Container.ThreadTs, cb.Container.MessageTs = "C1", p.thread, p.ts
	cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: button.ActionID, Value: button.Value}}
	return cb
}

func (b *Bridge) waitingOn(task string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.answering[task]
}

// TestModelClickBeforeTheTaskIsRecorded replays the model's SlackDecisionNeverNoLongerOpen
// trace. Slack shows the task, and alice's click is applied and handled before the task
// post returns. The thread says alice approved, not that the task is no longer open.
func TestModelClickBeforeTheTaskIsRecorded(t *testing.T) {
	s, b, fs, _ := newStub(t)
	responded := make(chan struct{}, 1)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
		s.responding = func() {
			s.update(func() { s.details[stubRun] = running("review") })
			responded <- struct{}{}
		}
	})
	var click sync.WaitGroup
	fired := false
	fs.mu.Lock()
	fs.fail = func(p post) bool {
		if fired || p.text != "One?" || len(p.blocks.BlockSet) != 2 {
			return false
		}
		fired = true
		// Slack has the message, and the post hasn't returned.
		click.Go(func() { b.HandleInteraction(t.Context(), approveOn(p)) })
		<-responded
		for deadline := time.Now().Add(5 * time.Second); b.waitingOn("task/1") > 0 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		return false
	}
	fs.mu.Unlock()
	b.pollOnce(t.Context())
	click.Wait()
	b.pollOnce(t.Context())

	texts := threadTexts(fs)
	require.Zero(t, count(texts, ended("One?", "This can't be answered here any more.")), "alice decided in Slack: %q", texts)
	require.Equal(t, 1, count(texts, ended("One?", "<@UALICE> approved.")), "%q", texts)
}

// TestModelRunClosesWhileAClickWaits replays the model's SlackDecisionNoted trace. Alice's
// click is applied but the inbox answers 503, and the run closes and is read while the click
// waits. The closed run isn't read again, so the click notes the task.
func TestModelRunClosesWhileAClickWaits(t *testing.T) {
	s, b, fs, _ := newStub(t)
	wrapInbox(t, b, func(r *http.Request) int {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/tasks/respond" {
			s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
			b.pollOnce(t.Context())
			return http.StatusServiceUnavailable
		}
		return 0
	})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "One?")
	s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: completed, Start: "2020-01-01 00:00:00Z"}} })
	for range 3 {
		b.pollOnce(t.Context())
	}

	texts := threadTexts(fs)
	require.Contains(t, texts, "I've finished.")
	require.Equal(t, 1, count(texts, ended("One?", "I've stopped, so this can't be answered any more."))+count(texts, ended("One?", "<@UALICE> approved.")),
		"the inbox applied alice's decision, so the thread says the task was decided: %q", texts)
}

// TestModelRunClosesWhileARefusedClickWaits replays the model's PostedTaskNoted trace. The
// run closes with its task open while a click the inbox refuses waits. The thread says the
// task is no longer open, as it does for a closed run's task in TestTaskDecidedInTheInbox.
func TestModelRunClosesWhileARefusedClickWaits(t *testing.T) {
	s, b, fs, _ := newStub(t)
	wrapInbox(t, b, func(r *http.Request) int {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/tasks/respond" {
			s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
			b.pollOnce(t.Context())
			return http.StatusConflict
		}
		return 0
	})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "One?")
	for range 3 {
		b.pollOnce(t.Context())
	}

	texts := threadTexts(fs)
	require.Contains(t, texts, "I've finished.")
	require.Equal(t, 1, count(texts, ended("One?", "I've stopped, so this can't be answered any more.")), "%q", texts)
}

// TestClickOnATaskWhosePostErrored is a task post Slack stores while its call errors. Alice
// clicks the stored message, and the inbox applies her click before the bridge has the
// error. The thread says alice approved.
func TestClickOnATaskWhosePostErrored(t *testing.T) {
	s, b, fs, _ := newStub(t)
	responding, release := make(chan struct{}), make(chan struct{})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
		s.responding = func() {
			s.update(func() { s.details[stubRun] = running("review") })
			close(responding)
			<-release
		}
	})
	var click sync.WaitGroup
	fired := false
	fs.mu.Lock()
	fs.fail = func(p post) bool {
		if fired || p.text != "One?" || len(p.blocks.BlockSet) != 2 {
			return false
		}
		fired = true
		fs.posts = append(fs.posts, p)
		click.Go(func() { b.HandleInteraction(t.Context(), approveOn(p)) })
		<-responding
		return true
	}
	fs.mu.Unlock()
	b.pollOnce(t.Context())
	close(release)
	click.Wait()
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())

	texts := threadTexts(fs)
	require.Equal(t, 1, count(texts, ended("One?", "<@UALICE> approved.")), "%q", texts)
	require.Zero(t, count(texts, ended("One?", "This can't be answered here any more.")), "%q", texts)
}

// TestHungSlackPostIsCutShort is a task post Slack stores and never answers. The client
// ends the call, so the poll goes on, and a click on the stored task is noted in the thread.
func TestHungSlackPostIsCutShort(t *testing.T) {
	s, b, fs, _ := newStub(t)
	hold := testutil.Scale(5 * time.Second)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		resp, err := http.PostForm(fs.server.URL+r.URL.Path, r.Form)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		if r.Form.Get("text") == "One?" {
			select {
			case <-r.Context().Done():
			case <-time.After(hold):
			}
		}
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(slow.Close)
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(slow.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(200*time.Millisecond)))
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
		s.responding = func() { s.update(func() { s.details[stubRun] = running("review") }) }
	})
	start := time.Now()
	b.pollOnce(t.Context())
	require.Less(t, time.Since(start), hold, "a poll waits on Slack without bound")

	clickApprove(t, b, fs, "One?")
	b.pollOnce(t.Context())
	texts := threadTexts(fs)
	require.Equal(t, 1, count(texts, ended("One?", "<@UALICE> approved.")), "%q", texts)
	require.Zero(t, count(texts, ended("One?", "This can't be answered here any more.")), "%q", texts)
}
