package slackbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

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
	// sent answers POST /v1/runs/{ns}/{id}/messages, or 404 when it has no ID.
	sent inbox.SentMessage
	// responding, when set, runs before the inbox answers a respond call.
	responding func()
}

func (s *stubInbox) update(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

const stubRun = "run/team-a/w/1"

var completed = engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)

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
		d.ID = "run/" + r.PathValue("rest")
		writeJSON(w, d)
	})
	mux.HandleFunc("POST /v1/runs/{rest...}", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.sent.ID == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		writeJSON(w, s.sent)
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
	d.Status, d.Stage, d.Visits, d.Tasks = string(engine.ExecutionRunning), stage, map[string]int{stage: 1}, tasks
	return d
}

func closedAt(at time.Time) inbox.RunDetail {
	var d inbox.RunDetail
	d.Status, d.Close = string(completed), &at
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

// clickApprove is alice clicking Approve on the task posted as title, from a screen that may
// not show yet that the task ended.
func clickApprove(t *testing.T, b *Bridge, fs *fakeSlack, title string) {
	t.Helper()
	fs.mu.Lock()
	before := slices.Clone(fs.before)
	fs.mu.Unlock()
	for _, p := range append(fs.sent(func(post) bool { return true }), before...) {
		if p.text != title || len(p.blocks.BlockSet) != 2 {
			continue
		}
		button := p.blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet[0].(*slack.ButtonBlockElement)
		var cb slack.InteractionCallback
		cb.Type = slack.InteractionTypeBlockActions
		cb.Team.ID, cb.User.ID = "T1", "UALICE"
		cb.Container.ChannelID, cb.Container.ThreadTs, cb.Container.MessageTs = "C1", p.thread, p.ts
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
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: start}, {ID: gone, Status: engine.ExecutionRunning, Start: start}}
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
	for range maxMisses - 1 {
		b.pollOnce(t.Context())
	}
	require.Contains(t, threadTexts(fs), "Working on *test*.", "a run past the end of the page is read on its own")
	require.Equal(t, 2, b.tracked(), "a run the reader can't read for a poll or two keeps its thread")
	b.pollOnce(t.Context())
	require.Equal(t, 1, b.tracked(), "a run the inbox no longer has is forgotten")

	s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "I've finished.")
	s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: completed, Start: start}} })
	b.pollOnce(t.Context())
	require.Equal(t, 1, b.tracked(), "the inbox may still list a run that closed a moment ago")
	require.Equal(t, 1, opened(fs, stubRun), "one thread per run")

	const old = "run/team-a/w/3"
	s.update(func() {
		s.list = []inbox.RunItem{{ID: old, Status: engine.ExecutionRunning, Start: start}}
		s.details[old] = running("build")
	})
	b.pollOnce(t.Context())
	s.update(func() {
		s.list = nil
		s.details[old] = closedAt(time.Now().Add(-inbox.ClosedRunsListed - 2*time.Hour))
	})
	b.pollOnce(t.Context())
	require.Equal(t, 1, b.tracked(), "a run that closed longer ago than the inbox lists closed runs is forgotten")
}

// TestPollGivesUpOnTheClosedNote forgets a run whose closed note Slack keeps refusing.
func TestPollGivesUpOnTheClosedNote(t *testing.T) {
	s, b, fs, logs := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("build")
	})
	b.pollOnce(t.Context())
	fs.mu.Lock()
	fs.fail = func(p post) bool { return p.thread != "" }
	fs.mu.Unlock()
	s.update(func() {
		s.list = nil
		s.details[stubRun] = closedAt(time.Now().Add(-inbox.ClosedRunsListed - 2*time.Hour))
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
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"), approval("task/2", "Two?"))
	})
	b.pollOnce(t.Context())
	failOnce := func() {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		failed := false
		fs.fail = func(p post) bool {
			if !failed && p.method == "chat.update" {
				failed = true
				return true
			}
			return false
		}
	}
	note, second := ended("One?", "<@UALICE> approved."), ended("Two?", "<@UALICE> approved.")

	failOnce()
	clickApprove(t, b, fs, "One?")
	require.Zero(t, count(threadTexts(fs), note))
	clickApprove(t, b, fs, "One?")
	require.Equal(t, 1, count(threadTexts(fs), note), "a retry click posts the note")
	require.Zero(t, toldAlice(fs, "This is already decided."))
	clickApprove(t, b, fs, "One?")
	require.Equal(t, 1, count(threadTexts(fs), note))
	require.Equal(t, 1, toldAlice(fs, "This is already decided."))

	failOnce()
	clickApprove(t, b, fs, "Two?")
	require.Zero(t, count(threadTexts(fs), second))
	b.pollOnce(t.Context())
	require.Equal(t, 1, count(threadTexts(fs), second), "the next poll posts the note")
	b.pollOnce(t.Context())
	require.Equal(t, 1, count(threadTexts(fs), second))
}

// TestConcurrentClicksPostOneNote is a redelivered click handled while the first is.
func TestConcurrentClicksPostOneNote(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { clickApprove(t, b, fs, "One?") })
	}
	wg.Wait()
	require.Equal(t, 1, count(threadTexts(fs), ended("One?", "<@UALICE> approved.")))
}

// TestTaskDecidedInTheInbox says once that a task left the reader's open tasks, unless a
// click in the thread decided it.
func TestTaskDecidedInTheInbox(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"), approval("task/2", "Two?"))
	})
	b.pollOnce(t.Context())

	s.update(func() { s.details[stubRun] = running("review", approval("task/2", "Two?")) })
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	inboxNote := ended("One?", "This can't be answered here any more.")
	require.Equal(t, 1, count(threadTexts(fs), inboxNote))
	clickApprove(t, b, fs, "One?")
	require.Equal(t, 1, toldAlice(fs, "This is already decided."), "one note per decision")

	// The task leaves the list while the click that decided it is still waiting on the inbox.
	s.update(func() {
		s.responding = func() {
			s.update(func() { s.details[stubRun] = running("review") })
			b.pollOnce(t.Context())
		}
	})
	clickApprove(t, b, fs, "Two?")
	b.pollOnce(t.Context())
	require.Equal(t, []string{"Working on *review*.", inboxNote, ended("Two?", "<@UALICE> approved.")}, threadTexts(fs))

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
	require.Equal(t, []string{"Working on *ship*.", ended("Three?", "I've stopped, so this can't be answered any more."), "I've finished."}, texts[len(texts)-3:],
		"a task past the end of a cut-short list waits, and a closed run's open task is noted")
}

// A reply closes the approval of a stage the run is still in when the inbox reads it, so
// the thread waits for the run's next move to say why it closed.
func TestAReplyClosesATaskInTheThread(t *testing.T) {
	s, b, fs, _ := newStub(t)
	item := approval(stubRun+"/s/ok/v1/h", "Plan 1?")
	item.DiscussWith = "plan"
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("ok", item)
	})
	b.pollOnce(t.Context())
	s.update(func() { s.details[stubRun] = running("ok") })
	b.pollOnce(t.Context())
	require.Equal(t, []string{"Working on *ok*.", "Plan 1?"}, threadTexts(fs))

	d := running("plan")
	d.Transitions = []engine.Transition{{From: "plan", To: "ok"}, {From: "ok", To: "plan", RepliedTask: item.ID}}
	s.update(func() { s.details[stubRun] = d })
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	texts := threadTexts(fs)
	require.Equal(t, 1, count(texts, ended("Plan 1?", "Sent to the *plan* agent to answer.")), "%q", texts)
	require.Zero(t, count(texts, ended("Plan 1?", "This can't be answered here any more.")))
}

// A plan can be thousands of characters long, and the thread has it already.
func TestAClosedTasksNoteQuotesOneShortLine(t *testing.T) {
	long := strings.Repeat("é", 81)
	for title, want := range map[string]string{
		"Ship it?":                     ended("Ship it?", "This can't be answered here any more."),
		"## Fix the retry\n\n- a\n- b": ended("Fix the retry…", "This can't be answered here any more."),
		long:                           ended(long[:160]+"…", "This can't be answered here any more."),
		long[:160]:                     ended(long[:160], "This can't be answered here any more."),
	} {
		s, b, fs, _ := newStub(t)
		s.update(func() {
			s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
			s.details[stubRun] = running("review", approval("task/1", title))
		})
		b.pollOnce(t.Context())
		s.update(func() { s.details[stubRun] = running("review") })
		b.pollOnce(t.Context())
		b.pollOnce(t.Context())
		require.Equal(t, 1, count(threadTexts(fs), want), "%q", threadTexts(fs))
	}
}

// A run that ends in its approval's stage still notes that the approval closed.
func TestARunThatClosesInItsApprovalNotesIt(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("ok", approval(stubRun+"/s/ok/v1/h", "One?"))
	})
	b.pollOnce(t.Context())
	d := closedAt(time.Now())
	d.Stage, d.Visits = "ok", map[string]int{"ok": 1}
	s.update(func() { s.details[stubRun] = d })
	b.pollOnce(t.Context())
	require.Equal(t, 1, count(threadTexts(fs), ended("One?", "I've stopped, so this can't be answered any more.")))
}

// A message that ends no approval isn't answered now, and its sender is told so.
func TestAMessageToAWaitingApproval(t *testing.T) {
	for waitsAt, told := range map[string]int{"approve": 1, "": 0} {
		s, b, fs, _ := newStub(t)
		s.update(func() {
			s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
			s.details[stubRun] = running("approve", approval("task/1", "One?"))
			s.sent.ID, s.sent.WaitsAt = "m", waitsAt
		})
		b.pollOnce(t.Context())
		root := fs.sent(func(p post) bool { return p.thread == "" })[0].ts
		write(t, b, fs, "C1", root, "UALICE", "what is the plan?")
		require.Len(t, fs.sent(func(p post) bool { return p.method == "reactions.add" }), 1)
		require.Equal(t, told, toldAlice(fs, "I have your message. An agent can read it once someone has decided *approve*."))
	}
}

// TestTaskAnswerTheInboxDidNotConfirm tells the person who clicked that the inbox may have
// taken an answer it failed to confirm, and the thread says the task is no longer open.
func TestTaskAnswerTheInboxDidNotConfirm(t *testing.T) {
	s, b, fs, _ := newStub(t)
	wrapInbox(t, b, func(r *http.Request) int {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/tasks/respond" {
			s.update(func() { s.details[stubRun] = running("review") })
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
	require.Equal(t, 1, toldAlice(fs, answerUnconfirmed))
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, 1, count(threadTexts(fs), ended("One?", "This can't be answered here any more.")))
}

// TestPollKeepsAThreadThroughAReadMiss keeps the thread of a run the reader can't read for
// one poll, so the run gets no second thread.
func TestPollKeepsAThreadThroughAReadMiss(t *testing.T) {
	s, b, fs, _ := newStub(t)
	var blip atomic.Bool
	wrapInbox(t, b, func(r *http.Request) int {
		if blip.Load() && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/runs/") {
			return http.StatusForbidden
		}
		return 0
	})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	blip.Store(true)
	b.pollOnce(t.Context())
	blip.Store(false)
	b.pollOnce(t.Context())
	require.Equal(t, 1, opened(fs, stubRun), "one thread per run")
	require.Equal(t, 1, count(threadTexts(fs), "One?"))
}

// TestPollPostsANoteAfterTheRunCloses retries a click's note that Slack refused until it
// posts, after the run closed.
func TestPollPostsANoteAfterTheRunCloses(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	fs.mu.Lock()
	fs.fail = func(p post) bool { return p.method == "chat.update" }
	fs.mu.Unlock()
	clickApprove(t, b, fs, "One?")
	s.update(func() { s.details[stubRun] = closedAt(time.Now()) })
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "I've finished.")
	fs.mu.Lock()
	fs.fail = nil
	fs.mu.Unlock()
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, 1, count(threadTexts(fs), ended("One?", "<@UALICE> approved.")))
	require.Zero(t, count(threadTexts(fs), ended("One?", "I've stopped, so this can't be answered any more.")))
}

// TestPollKeepsAClosedThreadPastTheListWindow keeps a closed run's thread while a bridge
// clock up to an hour ahead of the inbox's says the inbox no longer lists it.
func TestPollKeepsAClosedThreadPastTheListWindow(t *testing.T) {
	s, b, fs, _ := newStub(t)
	b.started = time.Now().Add(-48 * time.Hour)
	start := time.Now().Add(-25 * time.Hour).UTC().Format("2006-01-02 15:04:05Z")
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: start}}
		s.details[stubRun] = running("build")
	})
	b.pollOnce(t.Context())
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: completed, Start: start}}
		s.details[stubRun] = closedAt(time.Now().Add(-inbox.ClosedRunsListed - 50*time.Minute))
	})
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, 1, opened(fs, stubRun), "one thread per run")
}

// wrapInbox puts a proxy in front of b's inbox that answers with override's status, when it
// returns one.
func wrapInbox(t *testing.T, b *Bridge, override func(r *http.Request) int) {
	target, err := url.Parse(b.inbox.URL)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status := override(r); status != 0 {
			w.WriteHeader(status)
			writeJSON(w, map[string]string{"error": "overridden"})
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	b.inbox.URL, b.inbox.HTTP = srv.URL, srv.Client()
}

// opened counts the threads opened for run.
func opened(fs *fakeSlack, run string) int {
	return len(fs.sent(func(p post) bool { return p.thread == "" && strings.Contains(p.text, run) }))
}

// TestPollReadsARunOnlyAnotherChannelListed reads a run its own channel's list left out,
// though another channel's reader listed it.
func TestPollReadsARunOnlyAnotherChannelListed(t *testing.T) {
	s, b, fs, _ := newStub(t)
	b.config.Channels = append(b.config.Channels, Channel{Namespace: "team-a", Name: "w", Channel: "C2", Reader: Person{User: "w-reader"}})
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("build")
	})
	b.pollOnce(t.Context())
	s.update(func() {
		s.hiddenFrom = "w-reader"
		s.details[stubRun] = running("test")
	})
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "Working on *test*.")
}

// TestPollOpensARunThatStartedBeforeTheBridge lists a running run as the inbox does, which
// started before the bridge. The bridge opens its thread and posts its task.
func TestPollOpensARunThatStartedBeforeTheBridge(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	require.Contains(t, threadTexts(fs), "One?")
}

// TestPollWarnsWhenAListStartsToBeCutShort polls two readers whose runs go to one channel. Bob's
// list is always cut short, and alice's is at times.
func TestPollWarnsWhenAListStartsToBeCutShort(t *testing.T) {
	s, b, _, logs := newStub(t)
	bob := b.config.Channels[0]
	bob.Reader.User = "bob"
	s.hiddenFrom = "bob"
	b.config.Channels = append(b.config.Channels, bob)
	for _, step := range []struct {
		truncated bool
		warnings  int
	}{{false, 1}, {true, 2}, {false, 2}, {true, 3}} {
		s.update(func() { s.truncated = step.truncated })
		for range 3 {
			b.pollOnce(t.Context())
		}
		require.Equal(t, step.warnings, strings.Count(logs.String(), "listed only some runs"))
	}
}

// TestRunsListsCalledRunsLast lists a wave's runs, the run that called them and another run,
// as the inbox sends them, newest first.
func TestRunsListsCalledRunsLast(t *testing.T) {
	s, b, fs, _ := newStub(t)
	runs := func(called int, truncated bool) []string {
		s.update(func() {
			s.list, s.truncated = nil, truncated
			for i := range called {
				s.list = append(s.list, inbox.RunItem{ID: fmt.Sprintf("run/team-a/change/call%d", i), Parent: "run/team-a/wave/1", Status: engine.ExecutionRunning, Start: "now"})
			}
			s.list = append(s.list, inbox.RunItem{ID: "run/team-a/wave/1", Status: engine.ExecutionRunning, Start: "now"}, inbox.RunItem{ID: "run/team-a/other/1", Status: engine.ExecutionRunning, Start: "now"})
		})
		var cmd slack.SlashCommand
		cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ResponseURL = "T1", "UALICE", "runs", "/kw", fs.server.URL+"/response"
		b.HandleCommand(t.Context(), cmd)
		replies := fs.commandReplies()
		return strings.Split(replies[len(replies)-1], "\n")
	}
	got := runs(50, false)
	require.Len(t, got, 21)
	require.Equal(t, []string{
		"52 runs, newest first, with the 50 that another run called at the end:",
		"`run/team-a/wave/1` running, started now",
		"`run/team-a/other/1` running, started now",
		"`run/team-a/change/call0` running, started now",
	}, got[:4])
	require.Equal(t, "2 runs, newest first:", runs(0, false)[0])
	require.Equal(t, "At least 52 runs, newest first, with the 50 or more that another run called at the end:", runs(50, true)[0])
}

// TestARunsRefusalOfAMessage is what the sender is told for each way a message to a run fails.
func TestARunsRefusalOfAMessage(t *testing.T) {
	for want, err := range map[string]error{
		"I don't know whether I got your message. If nothing comes of it, send it again.":  &inboxError{status: http.StatusServiceUnavailable, message: "temporarily unavailable"},
		"I couldn't take your message: this is long over, or you don't have access to it.": &inboxError{status: http.StatusNotFound, message: "no such run"},
		"I couldn't take your message: this is already over.":                              &inboxError{status: http.StatusConflict, message: "this is already over"},
	} {
		require.Equal(t, want, messageRefusal(err))
	}
}
