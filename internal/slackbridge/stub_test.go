package slackbridge

import (
	"cmp"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack/slackevents"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// testNamespace is this package's Temporal namespace. The inbox lists one page of running
// runs, as TestListRunsReadsRunningAndRecentlyClosedRuns shows. The bridge opens no thread
// for a run past that page, so in a shared namespace another package's runs can hide ours.
var testNamespace = cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow-test-slackbridge")

const bridgeUser = "system:serviceaccount:kw:slack-bridge"

// stubInbox answers GET /v1/runs from list, GET /v1/runs/{ns}/{id} from details, with 404
// for a run it has no detail for, and POST /v1/tasks/respond with the answer it got.
type stubInbox struct {
	mu        sync.Mutex
	list      []inbox.RunItem
	truncated bool
	// hiddenFrom is a reader whose list is empty.
	hiddenFrom string
	details    map[string]inbox.RunDetail
	// texts are the messages each run took, by the ID the bridge gave them. canceled are the runs
	// the bridge asked to stop. The inbox answers 404 for a run it has no detail for.
	texts map[string]map[string]string
	// discussed has the IDs of the messages that the run took while a decision was open for discussion.
	discussed map[string]bool
	canceled  []string
	// stoppedBy is who asked first for the stop of every run.
	stoppedBy string
	// asked are the messages that wanted an answer. Their turns are numbered from 1, and turns are
	// the agent's. A run without an agent answers none.
	asked []stubAsked
	turns []engine.Turn
	// oldReceipts leaves the number out of the answer to a message, as 0.35.0 did.
	oldReceipts bool
	// responding, when set, runs before the inbox answers a respond call.
	responding func()
	// requests are what the inbox says each person may ask for, and starts the bodies it took to
	// start a run, by the run's ID.
	requests map[string][]inbox.RequestItem
	starts   map[string]startBody
	// records are the people whose records list a Slack account, by the header that names it.
	records map[string]string
	// place is the conversation.place of the runs it starts.
	place ir.Place
	// keyed makes the input the concurrency key.
	keyed bool
	// unreadable makes each read of a run fail.
	unreadable bool
}

type startBody struct {
	Input               map[string]any
	ID, Version, Thread string
	Find                bool
	as                  string
}

// start starts a run as the inbox does: the same person and ID give the same run.
func (s *stubInbox) start(t *testing.T, w http.ResponseWriter, r *http.Request) {
	var body startBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("decode a start: %v", err)
	}
	body.as = r.Header.Get("Impersonate-User")
	run := "run/" + r.PathValue("rest") + "/api" + ids.Short(body.as+body.ID)
	if _, dup := s.starts[run]; dup {
		writeJSON(w, inbox.Started{ID: run})
		return
	}
	if body.Find {
		w.Header().Set(httpx.ReasonHeader, inbox.NoRun)
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]string{"error": "no run has this id"})
		return
	}
	if !slices.ContainsFunc(s.requests[body.as], func(q inbox.RequestItem) bool {
		return "team-a/"+q.Workflow == r.PathValue("rest") && q.Version == body.Version
	}) {
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]string{"error": "the workflow changed since then"})
		return
	}
	if s.keyed {
		for id, open := range s.starts {
			if s.details[id].Close == nil && reflect.DeepEqual(open.Input, body.Input) {
				writeJSON(w, inbox.Started{ID: id, AlreadyOpen: true})
				return
			}
		}
	}
	s.starts[run] = body
	s.details[run] = running("review")
	s.list = append([]inbox.RunItem{{ID: run, Status: engine.ExecutionRunning, Start: "now", Thread: body.Thread}}, s.list...)
	writeJSON(w, inbox.Started{ID: run, Place: s.place})
}

type stubAsked struct {
	ID, Text string
	Answer   bool
	Context  *engine.MessageContext
	Place    *engine.ChatPlace
}

func (s *stubInbox) update(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

// open lists stubRun, from before the bridge started, and answers with run for it.
func (s *stubInbox) open(run inbox.RunDetail) {
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "now"}}
		s.details[stubRun] = run
	})
}

const stubRun = "run/team-a/w/1"

// asRecords has next see the person whose record lists the caller's account, and refuses any other account, as the
// inbox does. It ignores the name beside an account.
func (s *stubInbox) asRecords(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if account := r.Header.Get(inbox.AccountHeader); account != "" {
			s.mu.Lock()
			user := s.records[account]
			s.mu.Unlock()
			if user == "" {
				w.Header().Set(httpx.ReasonHeader, inbox.NoRecord)
				w.WriteHeader(http.StatusForbidden)
				return
			}
			r.Header.Set("Impersonate-User", user)
		}
		next.ServeHTTP(w, r)
	})
}

// newStub returns a bridge on a stub inbox and a fake Slack. A record lists Alice's account in T1.
func newStub(t *testing.T) (*stubInbox, *Bridge, *fakeSlack, *lockedBuffer) {
	s := &stubInbox{details: map[string]inbox.RunDetail{}, texts: map[string]map[string]string{}, discussed: map[string]bool{}, starts: map[string]startBody{},
		records: map[string]string{"slack:T1/UALICE": "alice"}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/admitted", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]string{"user": r.Header.Get("Impersonate-User"), "source": inbox.SourceRecord})
	})
	mux.HandleFunc("GET /v1/requests/{namespace}", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		writeJSON(w, map[string]any{"requests": s.requests[r.Header.Get("Impersonate-User")]})
	})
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
		run, answers := strings.CutSuffix("run/"+r.PathValue("rest"), "/messages")
		if s.unreadable {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		d, ok := s.details[run]
		if ok && answers {
			after, _ := strconv.Atoi(r.URL.Query().Get("after"))
			writeJSON(w, inbox.ConversationDetail{Turns: s.turns[min(after, len(s.turns)):]})
			return
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			writeJSON(w, map[string]string{"error": "no such run"})
			return
		}
		d.ID = "run/" + r.PathValue("rest")
		writeJSON(w, d)
	})
	mux.HandleFunc("POST /v1/runs/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if strings.Count(r.PathValue("rest"), "/") == 1 {
			s.start(t, w, r)
			return
		}
		run, action := path.Split("run/" + r.PathValue("rest"))
		run = strings.TrimSuffix(run, "/")
		d, ok := s.details[run]
		switch {
		case !ok:
			w.WriteHeader(http.StatusNotFound)
			return
		case d.Close != nil:
			w.WriteHeader(http.StatusConflict)
			return
		}
		if action == "cancel" {
			w.WriteHeader(http.StatusAccepted)
			s.canceled = append(s.canceled, run+" as "+r.Header.Get("Impersonate-User"))
			writeJSON(w, inbox.Canceled{ID: run, AlreadyStopping: s.stoppedBy != "" && s.stoppedBy != r.Header.Get("Impersonate-User")})
			return
		}
		var m stubAsked
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			t.Errorf("decode a message: %v", err)
		}
		sent := inbox.AskedMessage{ID: m.ID}
		// An ID that the run has gets the first answer, whatever is open (TestARunsAgentAnswersAMessage).
		has := s.texts[run][m.ID] != ""
		if !has && d.Current().EndsOnMessage() {
			s.discussed[m.ID] = true
		}
		sent.Discussed = s.discussed[m.ID]
		w.WriteHeader(http.StatusAccepted)
		if m.Answer && d.Agent != "" && !sent.Discussed {
			if sent.Turn = 1 + slices.IndexFunc(s.asked, func(a stubAsked) bool { return a.ID == m.ID }); sent.Turn == 0 {
				s.asked = append(s.asked, m)
				sent.Turn = len(s.asked)
				s.turns = append(s.turns, engine.Turn{N: sent.Turn, Text: m.Text, State: engine.TurnWaiting})
			}
		}
		if s.texts[run] == nil {
			s.texts[run] = map[string]string{}
		}
		if !has {
			d.Messages++
			d.Waiting = append(d.Waiting, d.Messages)
			s.texts[run][m.ID], s.details[run] = m.Text, d
		}
		if sent.Number = d.Messages; s.oldReceipts {
			sent.Number = 0
		}
		writeJSON(w, sent)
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
	mux.HandleFunc("POST "+intake.EventsPath, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, intake.Outcome{Stored: true}) })
	srv := httptest.NewServer(s.asRecords(mux))
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("bridge-token"), 0o600))
	fs := newFakeSlack(t)
	var logs lockedBuffer
	b := New(fs.web(),
		&Inbox{URL: srv.URL, TokenFile: tokenFile, HTTP: srv.Client()},
		Config{Channels: []Channel{{Namespace: "team-a", Channel: "C1", Reader: Reader{User: "watcher"}}}},
		slog.New(slog.NewTextHandler(&logs, nil)))
	return s, b, fs, &logs
}

func running(stage string, tasks ...inbox.TaskItem) inbox.RunDetail {
	var d inbox.RunDetail
	d.ID, d.Status, d.Tasks = stubRun, string(engine.ExecutionRunning), tasks
	d.Steps = []engine.StepState{{Name: stage, Status: engine.StatusRunning, Times: 1}}
	return d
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

const mention = "<@" + fakeslack.BotUser + "> "

// sentMessage is a message the stub inbox got.
type sentMessage struct{ as, path, id, text string }

// stubTalks answers the conversation routes. It keeps turns by "<namespace>/<agent>/<key>".
type stubTalks struct {
	mu    sync.Mutex
	turns map[string][]engine.Turn
	ids   map[string]int
	sent  []sentMessage
	// around holds the context of each message in sent.
	around []*engine.MessageContext
	// status, when set, answers a call by method and person in place of the stub when it isn't
	// 0. lose does what the call asks before it answers 503.
	status func(method, as string) int
	lose   func(method string) bool
	tasks  map[string][]inbox.TaskItem
	clock  time.Time
	// page, when set, is how many turns a read returns at most, and more says the read left
	// tasks out.
	page int
	more bool
}

func (s *stubTalks) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	as := r.Header.Get("Impersonate-User")
	refuse := func(status int) {
		w.WriteHeader(status)
		writeJSON(w, map[string]string{"error": "raw words from http://inbox.internal"})
	}
	if s.status != nil {
		if status := s.status(r.Method, as); status != 0 {
			refuse(status)
			return
		}
	}
	conv := r.PathValue("namespace") + "/" + r.PathValue("agent") + "/" + r.PathValue("key")
	switch {
	case r.Method == http.MethodPost:
		var body struct {
			ID, Text string
			Context  *engine.MessageContext
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.around = append(s.around, body.Context)
		s.sent = append(s.sent, sentMessage{as, conv, body.ID, body.Text})
		n, retry := s.ids[as+body.ID]
		if !retry {
			s.clock = s.clock.Add(time.Second)
			n = 1
			if turns := s.turns[conv]; len(turns) > 0 {
				n = turns[len(turns)-1].N + 1
			}
			s.turns[conv] = append(s.turns[conv], engine.Turn{N: n, From: as, At: s.clock, Text: body.Text, State: engine.TurnWorking})
			s.ids[as+body.ID] = n
		}
		if s.lose != nil && s.lose(r.Method) {
			refuse(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		writeJSON(w, map[string]int{"turn": n})
	case r.PathValue("key") == "":
		items := []inbox.ConversationItem{}
		for path, turns := range s.turns {
			if key, ok := strings.CutPrefix(path, conv); ok {
				items = append(items, inbox.ConversationItem{Key: key, From: turns[len(turns)-1].From})
			}
		}
		writeJSON(w, map[string]any{"conversations": items})
	default:
		turns, ok := s.turns[conv]
		if !ok {
			refuse(http.StatusNotFound)
			return
		}
		after, _ := strconv.Atoi(r.URL.Query().Get("after"))
		out := inbox.ConversationDetail{Turns: []engine.Turn{}, Tasks: s.tasks[as], Truncated: s.more}
		for _, turn := range turns {
			if turn.N > after && (s.page == 0 || len(out.Turns) < s.page) {
				out.Turns = append(out.Turns, turn)
			}
		}
		writeJSON(w, out)
	}
}

func (s *stubTalks) got() []sentMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

// newTalkStub is newStub with team-a/coder answering in channel C1 and team-a/helper direct
// messages. Records list the accounts of Alice and Bob in T1.
func newTalkStub(t *testing.T) (*stubTalks, *stubInbox, *Bridge, *fakeSlack, *lockedBuffer) {
	runs, b, fs, logs := newStub(t)
	s := &stubTalks{turns: map[string][]engine.Turn{}, ids: map[string]int{}, tasks: map[string][]inbox.TaskItem{}, clock: time.Unix(1700000000, 0)}
	rest, err := url.Parse(b.inbox.URL)
	require.NoError(t, err)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/conversations/{namespace}/{agent}", s.serve)
	mux.HandleFunc("GET /v1/conversations/{namespace}/{agent}/{key}", s.serve)
	mux.HandleFunc("POST /v1/conversations/{namespace}/{agent}/{key}/messages", s.serve)
	mux.Handle("/", httputil.NewSingleHostReverseProxy(rest))
	srv := httptest.NewServer(runs.asRecords(mux))
	t.Cleanup(srv.Close)
	b.inbox.URL = srv.URL
	runs.records["slack:T1/UBOB"] = "bob"
	b.logger = slog.New(slog.NewJSONHandler(logs, nil))
	b.config.Agents = map[string]Agent{"C1": {Namespace: "team-a", Name: "coder"}, DirectMessages: {Namespace: "team-a", Name: "helper"}}
	return s, runs, b, fs, logs
}

// event is what Slack delivers for a message with these fields.
func event(t *testing.T, fields map[string]any) slackevents.EventsAPIEvent {
	t.Helper()
	data, err := json.Marshal(map[string]any{"type": "event_callback", "team_id": "T1", "event": fields})
	require.NoError(t, err)
	e, err := slackevents.ParseEvent(data, slackevents.OptionNoVerifyToken())
	require.NoError(t, err)
	return e
}

// tokenFile holds the bridge's token for the inbox.
func tokenFile(t *testing.T) string {
	name := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(name, []byte("bridge-token\n"), 0o600))
	return name
}

func toldTo(fs *fakeSlack, user string) []fakeslack.Post {
	return fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" && p.User == user })
}

func reactions(fs *fakeSlack, method, ts string) []string {
	var out []string
	for _, p := range fs.Sent(func(p fakeslack.Post) bool { return p.Method == method && p.TS == ts }) {
		out = append(out, p.Reaction)
	}
	return out
}

// reads counts the bridge's reads of threads.
func (f *fakeSlack) reads() int {
	return f.calls("/api/conversations.replies")
}

func (f *fakeSlack) calls(path string) int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Calls[path]
}

// last is the context of the last message the inbox got.
func (s *stubTalks) last() *engine.MessageContext {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.around[len(s.around)-1]
}
