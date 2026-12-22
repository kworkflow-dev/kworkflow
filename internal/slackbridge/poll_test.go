package slackbridge

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// stubInbox answers GET /v1/runs from list, GET /v1/runs/{ns}/{id} from details, with 404
// for a run it has no detail for, and POST /v1/tasks/respond with the answer it got.
type stubInbox struct {
	mu        sync.Mutex
	list      []inbox.RunItem
	truncated bool
	// hiddenFrom is a reader whose list is empty.
	hiddenFrom string
	details    map[string]inbox.RunDetail
	// responding, when set, runs before the inbox answers a respond call.
	responding func()
}

func (s *stubInbox) update(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

const stubRun = "run/team-a/w/1"

// newStub returns a bridge on a stub inbox and a fake Slack. Alice of T1 is mapped.
func newStub(t *testing.T) (*stubInbox, *Bridge, *fakeSlack, *bytes.Buffer) {
	s := &stubInbox{details: map[string]inbox.RunDetail{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if r.Header.Get("Impersonate-User") == s.hiddenFrom {
			writeJSON(w, map[string]any{"runs": []inbox.RunItem{}, "truncated": true})
			return
		}
		writeJSON(w, map[string]any{"runs": s.list, "truncated": s.truncated})
	})
	mux.HandleFunc("GET /v1/runs/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		d, ok := s.details["run/"+r.PathValue("rest")]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]string{"error": "no such run"})
			return
		}
		writeJSON(w, d)
	})
	mux.HandleFunc("POST /v1/tasks/respond", func(w http.ResponseWriter, r *http.Request) {
		var a answer
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			t.Errorf("decode an answer: %v", err)
		}
		s.mu.Lock()
		responding := s.responding
		s.mu.Unlock()
		if responding != nil {
			responding()
		}
		writeJSON(w, engine.Decision{Approved: a.Approved, Answers: a.Answers})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("bridge-token"), 0o600))
	fs := newFakeSlack(t)
	var logs bytes.Buffer
	b := New(slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/")),
		&Inbox{URL: srv.URL, TokenFile: tokenFile, HTTP: srv.Client()},
		Config{People: map[string]Person{"slack:T1/UALICE": {User: "alice"}},
			Channels: []Channel{{Namespace: "team-a", Channel: "C1", Reader: Person{User: "watcher"}}}},
		time.Second, slog.New(slog.NewTextHandler(&logs, nil)))
	return s, b, fs, &logs
}

func (b *Bridge) tracked() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.threads)
}

func running(stage string, tasks ...inbox.TaskItem) inbox.RunDetail {
	var d inbox.RunDetail
	d.Status, d.Stage, d.Visits, d.Tasks = "RUNNING", stage, map[string]int{stage: 1}, tasks
	return d
}

func closedAt(at time.Time) inbox.RunDetail {
	var d inbox.RunDetail
	d.Status, d.Close = "COMPLETED", &at
	return d
}

func approval(id, title string) inbox.TaskItem {
	return inbox.TaskItem{ID: id, Kind: engine.KindApproval, Title: title}
}

// threadTexts are the texts posted in threads, in order.
func threadTexts(fs *fakeSlack) []string {
	var out []string
	for _, p := range fs.sent(func(p post) bool { return p.method == "chat.postMessage" && p.thread != "" }) {
		out = append(out, p.text)
	}
	return out
}

func count(texts []string, want string) int {
	n := 0
	for _, text := range texts {
		if text == want {
			n++
		}
	}
	return n
}

// clickApprove is alice clicking Approve on the task posted as title.
func clickApprove(t *testing.T, b *Bridge, fs *fakeSlack, title string) {
	t.Helper()
	for _, p := range fs.sent(func(p post) bool { return p.text == title && len(p.blocks.BlockSet) == 2 }) {
		button := p.blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet[0].(*slack.ButtonBlockElement)
		var cb slack.InteractionCallback
		cb.Type = slack.InteractionTypeBlockActions
		cb.Team.ID, cb.User.ID = "T1", "UALICE"
		cb.Container.ChannelID, cb.Container.ThreadTs = "C1", p.thread
		cb.ActionCallback.BlockActions = []*slack.BlockAction{{ActionID: button.ActionID, Value: button.Value}}
		b.HandleInteraction(t.Context(), cb)
		return
	}
	t.Fatalf("no task %q", title)
}

func toldAlice(fs *fakeSlack, want string) int {
	return len(fs.sent(func(p post) bool { return p.method == "chat.postEphemeral" && p.user == "UALICE" && p.text == want }))
}

// TestPollForgetsClosedRuns reads a run the inbox's cut-short list leaves out, and forgets a
// closed run only once the inbox can no longer list it, so a relisted run gets no second
// thread.
func TestPollForgetsClosedRuns(t *testing.T) {
	s, b, fs, logs := newStub(t)
	start := time.Now().UTC().Add(time.Second).Format("2006-01-02 15:04:05Z")
	const gone = "run/team-a/w/2"
	s.update(func() {
		s.truncated = true
		s.list = []inbox.RunItem{{ID: stubRun, Status: "RUNNING", Start: start}, {ID: gone, Status: "RUNNING", Start: start}}
		s.details[stubRun], s.details[gone] = running("build"), running("build")
	})
	b.pollOnce(t.Context())
	require.Contains(t, logs.String(), "listed only some runs")
	require.Equal(t, 2, b.tracked())

	s.update(func() {
		s.list = nil
		s.details[stubRun] = running("test")
		delete(s.details, gone)
	})
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "Stage *test*, visit 1.", "a run past the end of the page is read on its own")
	require.Equal(t, 1, b.tracked(), "a run the inbox no longer has is forgotten")

	s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "Run completed.")
	s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: "COMPLETED", Start: start}} })
	b.pollOnce(t.Context())
	require.Equal(t, 1, b.tracked(), "the inbox may still list a run that closed a moment ago")
	require.Len(t, fs.sent(func(p post) bool { return p.thread == "" && strings.Contains(p.text, stubRun) }), 1, "one thread per run")

	const old = "run/team-a/w/3"
	s.update(func() {
		s.list = []inbox.RunItem{{ID: old, Status: "RUNNING", Start: start}}
		s.details[old] = running("build")
	})
	b.pollOnce(t.Context())
	s.update(func() {
		s.list = nil
		s.details[old] = closedAt(time.Now().Add(-inbox.ClosedRunsListed - time.Hour))
	})
	b.pollOnce(t.Context())
	require.Equal(t, 1, b.tracked(), "a run that closed longer ago than the inbox lists closed runs is forgotten")
}

// TestPollGivesUpOnTheClosedNote forgets a run whose closed note Slack keeps refusing.
func TestPollGivesUpOnTheClosedNote(t *testing.T) {
	s, b, fs, logs := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: "RUNNING", Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("build")
	})
	b.pollOnce(t.Context())
	fs.mu.Lock()
	fs.fail = func(p post) bool { return p.thread != "" }
	fs.mu.Unlock()
	s.update(func() {
		s.list = nil
		s.details[stubRun] = closedAt(time.Now().Add(-inbox.ClosedRunsListed - time.Hour))
	})
	for range maxCloseTries - 1 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, 1, b.tracked())
	b.pollOnce(t.Context())
	require.Equal(t, 0, b.tracked())
	require.Contains(t, logs.String(), "gave up on the closed note")
}

// TestFailedNoteIsPostedLater posts a decision whose note Slack refused, on the next click
// or the next poll, and still once.
func TestFailedNoteIsPostedLater(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: "RUNNING", Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"), approval("task/2", "Two?"))
	})
	b.pollOnce(t.Context())
	failOnce := func() {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		failed := false
		fs.fail = func(p post) bool {
			if !failed && strings.HasPrefix(p.text, "<@") {
				failed = true
				return true
			}
			return false
		}
	}
	const note = "<@UALICE> approved."

	failOnce()
	clickApprove(t, b, fs, "One?")
	require.Zero(t, count(threadTexts(fs), note))
	clickApprove(t, b, fs, "One?")
	require.Equal(t, 1, count(threadTexts(fs), note), "a retry click posts the note")
	require.Zero(t, toldAlice(fs, "This task is already decided."))
	clickApprove(t, b, fs, "One?")
	require.Equal(t, 1, count(threadTexts(fs), note))
	require.Equal(t, 1, toldAlice(fs, "This task is already decided."))

	failOnce()
	clickApprove(t, b, fs, "Two?")
	require.Equal(t, 1, count(threadTexts(fs), note))
	b.pollOnce(t.Context())
	require.Equal(t, 2, count(threadTexts(fs), note), "the next poll posts the note")
	b.pollOnce(t.Context())
	require.Equal(t, 2, count(threadTexts(fs), note))
}

// TestConcurrentClicksPostOneNote is a redelivered click handled while the first is.
func TestConcurrentClicksPostOneNote(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: "RUNNING", Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { clickApprove(t, b, fs, "One?") })
	}
	wg.Wait()
	require.Equal(t, 1, count(threadTexts(fs), "<@UALICE> approved."))
}

// TestTaskDecidedInTheInbox says once that a task left the reader's open tasks, unless a
// click in the thread decided it.
func TestTaskDecidedInTheInbox(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: "RUNNING", Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"), approval("task/2", "Two?"))
	})
	b.pollOnce(t.Context())

	s.update(func() { s.details[stubRun] = running("review", approval("task/2", "Two?")) })
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	const inboxNote = "*One?* was decided in the inbox, or it timed out."
	require.Equal(t, 1, count(threadTexts(fs), inboxNote))
	clickApprove(t, b, fs, "One?")
	require.Equal(t, 1, toldAlice(fs, "This task is already decided."), "one note per decision")

	// The task leaves the list while the click that decided it is still waiting on the inbox.
	s.update(func() {
		s.responding = func() {
			s.update(func() { s.details[stubRun] = running("review") })
			b.pollOnce(t.Context())
		}
	})
	clickApprove(t, b, fs, "Two?")
	b.pollOnce(t.Context())
	require.Equal(t, []string{"Stage *review*, visit 1.", "One?", "Two?", inboxNote, "<@UALICE> approved."}, threadTexts(fs))

	s.update(func() {
		s.responding = nil
		s.details[stubRun] = running("ship", approval("task/3", "Three?"))
	})
	b.pollOnce(t.Context())
	s.update(func() {
		d := running("ship")
		d.Truncated = true
		s.details[stubRun] = d
	})
	b.pollOnce(t.Context())
	s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
	b.pollOnce(t.Context())
	texts := threadTexts(fs)
	require.Equal(t, []string{"Stage *ship*, visit 1.", "Three?", "Run completed."}, texts[len(texts)-3:],
		"a task past the end of a cut-short list, or in a closed run, isn't called decided")
}

// TestPollReadsARunOnlyAnotherChannelListed reads a run its own channel's list left out,
// though another channel's reader listed it.
func TestPollReadsARunOnlyAnotherChannelListed(t *testing.T) {
	s, b, fs, _ := newStub(t)
	b.config.Channels = append(b.config.Channels, Channel{Namespace: "team-a", Name: "w", Channel: "C2", Reader: Person{User: "w-reader"}})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: "RUNNING", Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("build")
	})
	b.pollOnce(t.Context())
	s.update(func() {
		s.hiddenFrom = "w-reader"
		s.details[stubRun] = running("test")
	})
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "Stage *test*, visit 1.")
}
