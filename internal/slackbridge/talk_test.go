package slackbridge

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const (
	mention     = "<@" + fakeBotUser + "> "
	channelHint = hintCalled
	mentionHint = hintPartway
	directHint  = hintDirect
)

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

func (s *stubTalks) update(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

// end finishes every open turn with f.
func (s *stubTalks) end(f func(*engine.Turn)) {
	s.update(func() {
		for _, turns := range s.turns {
			for i := range turns {
				if turns[i].State == engine.TurnWorking {
					turns[i].State = engine.TurnDone
					f(&turns[i])
				}
			}
		}
	})
}

func says(text string) func(*engine.Turn) { return func(turn *engine.Turn) { turn.Reply = text } }

func (s *stubTalks) got() []sentMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

// newTalkStub is newStub with team-a/coder answering in channel C1 and team-a/helper direct
// messages. Alice and Bob of T1 are mapped.
func newTalkStub(t *testing.T) (*stubTalks, *stubInbox, *Bridge, *fakeSlack, *bytes.Buffer) {
	runs, b, fs, logs := newStub(t)
	s := &stubTalks{turns: map[string][]engine.Turn{}, ids: map[string]int{}, tasks: map[string][]inbox.TaskItem{}, clock: time.Unix(1700000000, 0)}
	rest, err := url.Parse(b.inbox.URL)
	require.NoError(t, err)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/conversations/{namespace}/{agent}", s.serve)
	mux.HandleFunc("GET /v1/conversations/{namespace}/{agent}/{key}", s.serve)
	mux.HandleFunc("POST /v1/conversations/{namespace}/{agent}/{key}/messages", s.serve)
	mux.Handle("/", httputil.NewSingleHostReverseProxy(rest))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	b.inbox.URL, b.interval = srv.URL, time.Millisecond
	b.logger = slog.New(slog.NewJSONHandler(logs, nil))
	b.config.People["slack:T1/UBOB"] = Person{User: "bob"}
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

// write is user writing text in channel, in the thread at ts unless it is empty. It returns
// the message's timestamp once the bridge has handled it.
func write(t *testing.T, b *Bridge, fs *fakeSlack, channel, ts, user, text string) string {
	t.Helper()
	at := fs.add(post{channel: channel, thread: ts, user: user, text: text, bot: human})
	fields := map[string]any{"type": "message", "channel": channel, "user": user, "text": text, "ts": at}
	if ts != "" {
		fields["thread_ts"] = ts
	}
	b.HandleEvent(t.Context(), event(t, fields))
	return at
}

// edits is a person changing the first message at ts of a thread to text.
func edits(t *testing.T, b *Bridge, fs *fakeSlack, ts, text string) {
	t.Helper()
	fs.mu.Lock()
	i := slices.IndexFunc(fs.posts, func(p post) bool { return p.method == "chat.postMessage" && p.ts == ts })
	before := fs.posts[i]
	fs.posts[i].text = text
	fs.mu.Unlock()
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "subtype": "message_changed", "channel": before.channel, "ts": "1800000000.000001",
		"message":          map[string]any{"type": "message", "user": before.user, "text": text, "ts": ts, "thread_ts": ts},
		"previous_message": map[string]any{"type": "message", "user": before.user, "text": before.text, "ts": ts, "thread_ts": ts}}))
}

// reads counts the bridge's reads of threads.
func (f *fakeSlack) reads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls["/api/conversations.replies"]
}

func toldTo(fs *fakeSlack, user string) []post {
	return fs.sent(func(p post) bool { return p.method == "chat.postEphemeral" && p.user == user })
}

func reactions(fs *fakeSlack, method, ts string) []string {
	var out []string
	for _, p := range fs.sent(func(p post) bool { return p.method == method && p.ts == ts }) {
		out = append(out, p.reaction)
	}
	return out
}

func (b *Bridge) following() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.talks)
}

// settle follows until the bridge has nothing left to post.
func settle(t *testing.T, b *Bridge) {
	t.Helper()
	require.Eventually(t, func() bool {
		b.followOnce(t.Context())
		return b.following() == 0
	}, testutil.Scale(10*time.Second), 2*time.Millisecond)
}

// Two people talk to the agent in one thread of a channel, with side talk between them.
func TestATalkInAChannel(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"fix &lt;the&gt; test for <@UBOB>")
	key := "team-a/coder/C1:" + root
	require.Equal(t, []sentMessage{{"alice", key, "C1/" + root, "fix <the> test for <@UBOB>"}}, s.got())
	require.Equal(t, []string{"eyes"}, reactions(fs, "reactions.add", root))
	b.followOnce(t.Context())
	require.Empty(t, textsIn(fs, root), "the turn still runs")

	s.end(says("Which one?"))
	settle(t, b)
	require.Equal(t, []string{"Which one?" + channelHint}, textsIn(fs, root))
	require.Equal(t, []string{"eyes"}, reactions(fs, "reactions.remove", root))

	write(t, b, fs, "C1", root, "UBOB", "<@UALICE> do you mean the budget one?")
	write(t, b, fs, "C1", root, "UALICE", "<@UBOB> right")
	write(t, b, fs, "C1", "", "UBOB", "lunch?")
	require.Len(t, s.got(), 1, "side talk makes no model call")
	require.Zero(t, b.following())

	reply := write(t, b, fs, "C1", root, "UBOB", "the budget one, "+mention)
	require.Equal(t, sentMessage{"bob", key, "C1/" + reply, "the budget one,"}, s.got()[1])
	s.end(says("Done."))
	settle(t, b)
	reply = write(t, b, fs, "C1", root, "UALICE", "thanks, now the other")
	require.Equal(t, sentMessage{"alice", key, "C1/" + reply, "thanks, now the other"}, s.got()[2])
	require.Equal(t, []string{"eyes"}, reactions(fs, "reactions.add", reply))
	s.end(says("Done too."))
	settle(t, b)
	b.followOnce(t.Context())
	require.Equal(t, []string{"Which one?" + channelHint, "Done.", "Done too."}, textsIn(fs, root), "each reply once, and the hint only on the first")
	require.Empty(t, append(toldTo(fs, "UALICE"), toldTo(fs, "UBOB")...))
}

func TestATalkInDirectMessages(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	first := write(t, b, fs, "D1", "", "UALICE", "hello")
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + directHint}, textsIn(fs, first))
	write(t, b, fs, "D1", first, "UALICE", "and more")
	second := write(t, b, fs, "D1", "", "UALICE", "something else")
	var paths []string
	for _, m := range s.got() {
		paths = append(paths, m.path)
	}
	require.Equal(t, []string{"team-a/helper/D1:" + first, "team-a/helper/D1:" + first, "team-a/helper/D1:" + second}, paths)
}

func TestNothingAnswersWithoutAnAgent(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	write(t, b, fs, "C2", "", "UALICE", mention+"hi")
	b.config.Agents = nil
	write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	write(t, b, fs, "D1", "", "UALICE", "hi")
	b.followOnce(t.Context())
	require.Empty(t, s.got())
	require.Empty(t, fs.sent(func(p post) bool { return p.bot != human }), "the bridge says nothing")
}

func TestTheAgentGetsOnlyWhatPeopleWrite(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	message := func(more map[string]any) map[string]any {
		m := map[string]any{"type": "message", "channel": "D1", "user": "UALICE", "text": "hi", "ts": "1700000001.000001"}
		maps.Copy(m, more)
		return m
	}
	inner := map[string]any{"type": "message", "user": "UALICE", "text": "hi", "ts": "1700000001.000001"}
	for name, fields := range map[string]map[string]any{
		"a bot":          message(map[string]any{"bot_id": "BOTHER"}),
		"the bot itself": message(map[string]any{"user": fakeBotUser, "bot_id": fakeBot}),
		"no user":        message(map[string]any{"user": ""}),
		"an edit":        {"type": "message", "subtype": "message_changed", "channel": "D1", "ts": "1700000002.000001", "message": inner, "previous_message": inner},
		"a deletion":     {"type": "message", "subtype": "message_deleted", "channel": "D1", "ts": "1700000002.000001", "deleted_ts": "1700000001.000001", "previous_message": inner},
		"a bot_message":  message(map[string]any{"subtype": "bot_message"}),
		"a join":         message(map[string]any{"subtype": "channel_join"}),
		"a /me":          message(map[string]any{"subtype": "me_message"}),
		"a mention event, which comes beside the message event": {"type": "app_mention", "channel": "C1", "user": "UALICE", "text": mention + "hi", "ts": "1700000001.000001"},
	} {
		b.HandleEvent(t.Context(), event(t, fields))
		require.Empty(t, s.got(), name)
		require.Empty(t, fs.sent(func(post) bool { return true }), name)
	}
	b.HandleEvent(t.Context(), event(t, message(map[string]any{"subtype": "file_share"})))
	require.Len(t, s.got(), 1, "the text beside a file")
}

func TestWhoIsRefusedPrivately(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	write(t, b, fs, "C1", "", "UEVE", mention+"let me in")
	told := toldTo(fs, "UEVE")
	require.Len(t, told, 1)
	require.Equal(t, talkUnmapped, told[0].text)
	require.Empty(t, told[0].thread, "Slack hides a private note in a thread that has no replies")
	// Alice's user ID, but from another workspace.
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "user_team": "T9", "text": mention + "hi", "ts": "1700000001.000001"}))
	require.Equal(t, talkUnmapped, toldTo(fs, "UALICE")[0].text)
	write(t, b, fs, "C1", "", "UBOB", mention)
	require.Equal(t, talkNoText, toldTo(fs, "UBOB")[0].text)
	require.Empty(t, s.got())
	require.Zero(t, b.following())
}

// Slack delivers a message again when an acknowledgement is lost, here before and after the
// reply.
func TestASlackRetryAsksOnce(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	again := event(t, map[string]any{"type": "message", "channel": "D1", "user": "UALICE", "text": "hello", "ts": root})
	b.HandleEvent(t.Context(), again)
	s.end(says("Hi."))
	settle(t, b)
	b.HandleEvent(t.Context(), again)
	settle(t, b)
	require.Len(t, s.turns["team-a/helper/D1:"+root], 1)
	require.Equal(t, []string{"Hi." + directHint}, textsIn(fs, root))
	require.Len(t, reactions(fs, "reactions.remove", root), 2, "the retry's reaction goes too")

	write(t, b, fs, "D1", root, "UALICE", "and more")
	b.followOnce(t.Context())
	b.followOnce(t.Context())
	b.HandleEvent(t.Context(), again)
	s.end(says("More."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + directHint, "More."}, textsIn(fs, root))
	require.Len(t, reactions(fs, "reactions.remove", root), 3, "a retry of a finished turn while the next one runs")
}

// afterRead runs f once, when the bridge has the answer to a read that has as in its URL.
func afterRead(b *Bridge, in string, f func()) {
	next := cmp.Or(b.inbox.HTTP.Transport, http.DefaultTransport)
	var once sync.Once
	b.inbox.HTTP = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := next.RoundTrip(r)
		if r.Method == http.MethodGet && strings.Contains(r.URL.String(), in) {
			once.Do(f)
		}
		return resp, err
	})}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Alice writes just after the read that finds nothing left to post.
func TestAMessageAsTheBridgeForgetsAThread(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	s.end(says("Hi."))
	afterRead(b, "after=1", func() { write(t, b, fs, "D1", root, "UALICE", "and more") })
	b.followOnce(t.Context())
	b.followOnce(t.Context())
	require.Len(t, s.got(), 2)
	require.Equal(t, 1, b.following())
	s.end(says("More."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + directHint, "More."}, textsIn(fs, root))
}

func TestARefusedMessageGetsAPlainSentence(t *testing.T) {
	for status, want := range map[int]string{
		http.StatusBadRequest:            "kworkflow refused your message",
		http.StatusForbidden:             "You may not talk to this agent",
		http.StatusNotFound:              "doesn't exist",
		http.StatusRequestEntityTooLarge: "over 4 KiB",
		http.StatusTooManyRequests:       "too many messages waiting",
		http.StatusServiceUnavailable:    "may or may not have it",
	} {
		s, _, b, fs, _ := newTalkStub(t)
		calls := 0
		s.status = func(method, _ string) int {
			if method != http.MethodPost {
				return http.StatusNotFound
			}
			calls++
			return status
		}
		root := write(t, b, fs, "D1", "", "UALICE", "hello")
		told := toldTo(fs, "UALICE")
		require.Len(t, told, 1, status)
		require.Contains(t, told[0].text, want)
		require.NotContains(t, told[0].text, "raw words")
		require.Empty(t, reactions(fs, "reactions.add", root))
		if status < 500 {
			require.Equal(t, 1, calls, status)
			require.Zero(t, b.following(), status)
		} else {
			require.Equal(t, sendTries, calls)
		}
		settle(t, b)
		require.Len(t, toldTo(fs, "UALICE"), 1, status)
	}
}

// The inbox takes a message and its answer is lost each time. The person hears that the agent
// may have it, and the reply still comes.
func TestAnUnconfirmedMessageStillGetsItsReply(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	s.lose = func(string) bool { return true }
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	require.Contains(t, toldTo(fs, "UALICE")[0].text, "may or may not have it")
	require.Len(t, s.turns["team-a/helper/D1:"+root], 1, "each try has the message's id")
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + directHint}, textsIn(fs, root))
}

func TestAFailedTurnHidesItsError(t *testing.T) {
	s, _, b, fs, logs := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	for _, errorType := range []string{engine.ErrAgentFailed, engine.ErrTimedOut, "SomethingNew", ""} {
		s.end(func(turn *engine.Turn) {
			turn.State, turn.Error, turn.ErrorType = engine.TurnFailed, "SomethingNew: POST http://kagent.internal: token abc", errorType
		})
		settle(t, b)
		write(t, b, fs, "D1", root, "UALICE", "again")
	}
	posted := strings.Join(textsIn(fs, root), "\n")
	require.Contains(t, posted, "The agent failed before it could answer.")
	require.Contains(t, posted, "The agent ran out of time")
	require.Equal(t, 2, strings.Count(posted, "The agent couldn't answer."))
	for _, leak := range []string{"kagent.internal", "SomethingNew"} {
		require.NotContains(t, posted, leak)
		require.NotContains(t, logs.String(), leak)
	}
}

func TestAHostileReplyIsOnlyText(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	s.end(says("<!channel> <!here> <!everyone> <@UBOB> <!subteam^S1> <https://evil.example|your bank> <#C1> &lt;!channel&gt; @channel https://evil.example"))
	settle(t, b)
	posts := fs.sent(func(p post) bool { return p.method == "chat.postMessage" && p.bot == "" })
	require.Len(t, posts, 1)
	require.Equal(t, root, posts[0].thread)
	require.NotContains(t, posts[0].text, "<", "Slack reads mentions and named links only in angle brackets")
	require.Contains(t, posts[0].text, "&amp;lt;!channel&amp;gt;", "text that is already escaped stays text")
	require.Empty(t, posts[0].blocks.BlockSet)
}

func TestSplit(t *testing.T) {
	squash := func(s string) string { return strings.Join(strings.Fields(s), "") }
	for name, text := range map[string]string{
		"short":        "hi",
		"lines":        strings.Repeat("a line of the reply\n", 700),
		"words":        strings.Repeat("word ", 2500),
		"no break":     strings.Repeat("x", 12_000),
		"entities":     "x" + escape(strings.Repeat("<&>", 1500)),
		"accents":      strings.Repeat("é", 9000),
		"blank middle": "a" + strings.Repeat("\n", 9000) + "b",
	} {
		parts := split(text)
		require.LessOrEqual(t, len(parts), maxParts, name)
		require.Equal(t, squash(text), squash(strings.Join(parts, "")), name)
		for _, part := range parts {
			require.LessOrEqual(t, utf8.RuneCountInString(part), maxPart, name)
			require.True(t, utf8.ValidString(part), name)
			require.NotEmpty(t, strings.TrimSpace(part), name)
			require.Equal(t, strings.Count(part, "&"), strings.Count(part, ";"), "%s: a cut entity", name)
		}
	}
	parts := split(strings.Repeat("a line of the reply\n", 10_000))
	require.Len(t, parts, maxParts)
	require.True(t, strings.HasSuffix(parts[maxParts-1], cutShort))
	require.LessOrEqual(t, utf8.RuneCountInString(parts[maxParts-1]), maxPart)
}

// The bridge stops while a turn runs, and again between two posts of its long reply.
func TestRestartPostsAReplyOnce(t *testing.T) {
	s, _, old, fs, _ := newTalkStub(t)
	root := write(t, old, fs, "C1", "", "UALICE", mention+"hello")
	old.followOnce(t.Context())
	// The channel had another agent before, and that agent's conversation is still open.
	stale := fs.add(post{channel: "C1", user: "UALICE", text: mention + "hi", bot: human})
	s.update(func() {
		s.turns["team-a/helper/C1:"+stale] = []engine.Turn{{N: 1, From: "alice", State: engine.TurnDone, Reply: "Hi."}}
	})
	s.end(says(strings.Repeat("a line of the reply\n", 500)))

	posted := 0
	fs.mu.Lock()
	fs.fail = func(p post) bool {
		if p.method == "chat.postMessage" {
			posted++
		}
		return posted > 1
	}
	fs.mu.Unlock()
	b := restart(old)
	b.followOnce(t.Context())
	require.Len(t, textsIn(fs, root), 1)
	fs.mu.Lock()
	fs.fail = nil
	fs.mu.Unlock()

	for range 2 {
		b = restart(b)
		b.followOnce(t.Context())
		settle(t, b)
	}
	require.Empty(t, textsIn(fs, stale), "another agent's conversation in a channel that is no longer its own")
	require.Equal(t, split(strings.TrimSpace(strings.Repeat("a line of the reply\n", 500))+channelHint), textsIn(fs, root))
}

// The inbox is down when the bridge starts, then refuses the bridge's token, and then refuses
// only Alice.
func TestARestartKeepsAskingForConversations(t *testing.T) {
	s, _, old, fs, _ := newTalkStub(t)
	root := write(t, old, fs, "C1", "", "UBOB", mention+"hello")
	s.end(says("Hi."))
	s.update(func() { s.status = func(string, string) int { return http.StatusServiceUnavailable } })
	b := restart(old)
	b.started = time.Now().Add(-2 * relistFor)
	b.followOnce(t.Context())
	require.Empty(t, textsIn(fs, root))
	s.update(func() { s.status = func(string, string) int { return http.StatusUnauthorized } })
	b.followOnce(t.Context())
	require.NotNil(t, b.relisted, "the token may be on its way")
	s.update(func() {
		s.status = func(_, as string) int {
			if as == "alice" {
				// Alice is in too many groups to impersonate.
				return http.StatusBadRequest
			}
			return 0
		}
	})
	settle(t, b)
	require.Equal(t, []string{"Hi." + channelHint}, textsIn(fs, root))
	require.Nil(t, b.relisted, "the bridge stops asking")
}

// Alice may list the agent's conversations, and only Bob is in his direct messages. The
// bridge reads his conversation as him, so a grant he lacks keeps the reply back.
func TestARestartReadsAsTheSender(t *testing.T) {
	s, _, old, fs, _ := newTalkStub(t)
	root := write(t, old, fs, "D9", "", "UBOB", "secret question")
	s.end(says("secret answer"))
	bob := http.StatusForbidden
	s.status = func(method, as string) int {
		if method == http.MethodGet && as == "bob" {
			return bob
		}
		return 0
	}
	b := restart(old)
	b.followOnce(t.Context())
	require.Zero(t, b.following())
	require.Empty(t, textsIn(fs, root))
	s.update(func() { bob = 0 })
	b = restart(b)
	settle(t, b)
	require.Equal(t, []string{"secret answer" + directHint}, textsIn(fs, root))

	// Nobody in the config is Bob now.
	b = restart(b)
	delete(b.config.People, "slack:T1/UBOB")
	b.followOnce(t.Context())
	require.Zero(t, b.following())
}

// Bob's approval waits in a turn that a read leaves out, because the replies before it fill
// the answer.
func TestACutListKeepsAnApproval(t *testing.T) {
	s, _, old, fs, _ := newTalkStub(t)
	root := write(t, old, fs, "C1", "", "UBOB", mention+"one")
	s.end(says("Hi."))
	settle(t, old)
	write(t, old, fs, "C1", root, "UBOB", mention+"two")
	s.update(func() {
		s.page = 1
		s.tasks["bob"] = []inbox.TaskItem{{ID: "conv/team-a/coder/abc/r1/t2/h", Kind: engine.KindToolApproval, Title: "Run rm?"}}
	})
	old.followOnce(t.Context())
	old.followOnce(t.Context())
	want := []string{"Hi." + channelHint, "Run rm?"}
	// The inbox lists only some tasks too.
	s.update(func() { s.more, s.tasks = true, nil })
	b := restart(old)
	for range 3 {
		b.followOnce(t.Context())
	}
	require.Equal(t, want, textsIn(fs, root))

	// The inbox refuses the bridge's reads as Bob, so it reads
	// as Alice, who doesn't see his tasks.
	s.update(func() {
		s.more = false
		s.status = func(method, as string) int {
			if method == http.MethodGet && as == "bob" {
				return http.StatusForbidden
			}
			return 0
		}
	})
	write(t, b, fs, "C1", root, "UALICE", mention+"three")
	for range 4 {
		b.followOnce(t.Context())
		time.Sleep(3 * time.Millisecond)
	}
	require.Equal(t, 1, b.following())
	require.Equal(t, want, textsIn(fs, root))

	s.update(func() { s.status, s.page = nil, 0 })
	s.end(says("OK."))
	settle(t, b)
	require.Equal(t, append([]string{want[0], ended("Run rm?", "This can't be answered here any more.")}, append(want[2:], "OK.", "OK.")...), textsIn(fs, root))
}

// Bob writes while the bridge posts the reply to Alice.
func TestAMessageDuringAPostRepeatsNoReply(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"one")
	s.end(says("Hi."))
	afterRead(b, "after=0", func() { write(t, b, fs, "C1", root, "UBOB", mention+"two") })
	b.followOnce(t.Context())
	b.followOnce(t.Context())
	require.Equal(t, []string{"Hi." + channelHint}, textsIn(fs, root))
}

// Slack stores each post, and the first answer about each is lost.
func TestALostAnswerFromSlackPostsAReplyOnce(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("updates refused=%t", refused), func(t *testing.T) {
			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "D1", "", "UALICE", "clean up")
			s.update(func() {
				s.tasks["alice"] = []inbox.TaskItem{{ID: "conv/team-a/helper/abc/r1/t1/h", Kind: engine.KindToolApproval, Title: "Sure?"}}
			})
			lost := map[string]bool{}
			fs.mu.Lock()
			fs.fail = func(p post) bool {
				if p.method == "chat.update" {
					return refused
				}
				if lost[p.text] || p.method != "chat.postMessage" {
					return false
				}
				lost[p.text] = true
				fs.next++
				p.ts = fs.stamp()
				fs.posts = append(fs.posts, p)
				return true
			}
			fs.mu.Unlock()
			for range 3 {
				b.followOnce(t.Context())
				time.Sleep(3 * time.Millisecond)
			}
			s.update(func() { s.tasks = nil })
			s.end(says("Done."))
			settle(t, b)
			want := []string{ended("Sure?", "This can't be answered here any more."), "Done." + directHint}
			if refused {
				want = append(want, "Sure?")
			}
			require.Len(t, lost, len(want))
			require.ElementsMatch(t, want, textsIn(fs, root))
		})
	}
}

// Alice's turn ends while the inbox answers her click.
func TestAClickOutlivesItsTurn(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "clean up")
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{{ID: "conv/team-a/helper/abc/r1/t1/h", Kind: engine.KindToolApproval, Title: "Sure?"}}
	})
	b.followOnce(t.Context())
	task := fs.sent(func(p post) bool { return len(p.blocks.BlockSet) > 0 })[0]
	runs.update(func() {
		runs.responding = func() {
			s.update(func() { s.tasks = nil })
			s.end(says("Done."))
			b.followOnce(t.Context())
			b.followOnce(t.Context())
		}
	})
	b.HandleInteraction(t.Context(), approveOn(task))
	settle(t, b)
	require.Equal(t, []string{ended("Sure?", "<@UALICE> approved."), "Done." + directHint}, textsIn(fs, root))
}

// The conversation ends after days without a message, and the next message in the thread
// starts one that counts from 1 again.
func TestANewConversationInAnOldThread(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	s.end(says("Hi."))
	settle(t, b)
	s.update(func() { s.turns = map[string][]engine.Turn{} })
	write(t, b, fs, "D1", root, "UALICE", "still there?")
	s.end(says("Yes."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + directHint, "Yes." + directHint}, textsIn(fs, root))
}

// The inbox answers 503 to the first of two quick messages. The second waits, in Alice's
// order, whichever goroutine starts first.
func TestMessagesInAThreadKeepTheirOrder(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	refused := false
	s.status = func(method, _ string) int {
		if method == http.MethodPost && !refused {
			refused = true
			return http.StatusServiceUnavailable
		}
		return 0
	}
	in := func(text string) func() {
		at := fs.add(post{channel: "D1", thread: root, user: "UALICE", text: text, bot: human})
		return b.takeEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "D1", "user": "UALICE", "text": text, "ts": at, "thread_ts": root}))
	}
	first, second := in("delete branch A"), in("sorry, not A, B")
	var wg sync.WaitGroup
	wg.Go(second)
	time.Sleep(20 * time.Millisecond)
	wg.Go(first)
	wg.Wait()
	var texts []string
	for _, turn := range s.turns["team-a/helper/D1:"+root] {
		texts = append(texts, turn.Text)
	}
	require.Equal(t, []string{"hello", "delete branch A", "sorry, not A, B"}, texts)
	require.Empty(t, b.lines)

	var want []string
	for i := range 200 {
		want = append(want, fmt.Sprint(i))
		b.dispatch(t.Context(), nil, socketmode.Event{Data: event(t, map[string]any{"type": "message", "channel": "D1", "user": "UALICE", "text": want[i], "ts": fmt.Sprintf("1700000009.%06d", i), "thread_ts": root})})
	}
	require.Eventually(t, func() bool { return len(s.got()) == len(want)+3 }, testutil.Scale(10*time.Second), time.Millisecond)
	for i, m := range s.got()[3:] {
		require.Equal(t, want[i], m.text)
	}
}

// The inbox never answers Alice's first message. Her second still goes, a click on a run's
// task doesn't wait, and neither does another thread.
func TestAStuckMessageHoldsUpOnlyItsThread(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	next, stuck := http.DefaultTransport, make(chan struct{}, sendTries)
	b.inbox.HTTP = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if !strings.HasSuffix(string(body), `"text":"stuck"}`) {
			return next.RoundTrip(r)
		}
		stuck <- struct{}{}
		<-r.Context().Done()
		return nil, r.Context().Err()
	}), Timeout: testutil.Scale(300 * time.Millisecond)}
	var wg sync.WaitGroup
	wg.Go(func() { write(t, b, fs, "D1", root, "UALICE", "stuck") })
	<-stuck
	wg.Go(func() { write(t, b, fs, "D1", root, "UALICE", "second") })
	write(t, b, fs, "D1", "", "UALICE", "elsewhere")
	b.HandleInteraction(t.Context(), approveOn(post{channel: "C1", blocks: slack.Blocks{BlockSet: taskBlocks(inbox.TaskItem{ID: "task-1", Kind: engine.KindApproval, Title: "Release?"})}}))
	require.Equal(t, "<@UALICE> approved.", toldTo(fs, "UALICE")[0].text)
	require.Equal(t, "elsewhere", s.got()[1].text)
	require.Len(t, s.got(), 2, "the second message waits for the first")
	wg.Wait()
	require.Equal(t, "second", s.got()[2].text)
	require.Contains(t, toldTo(fs, "UALICE")[1].text, "may or may not have it")
}

// The app has no metadata.message:read, so the bridge can't tell what a thread has.
func TestAnAppWithoutTheMetadataScope(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	fs.scopes = slices.DeleteFunc(fs.scopes, func(scope string) bool { return scope == "metadata.message:read" })
	root := write(t, b, fs, "C1", "", "UALICE", mention+"one")
	s.end(says("Hi."))
	settle(t, b)
	write(t, b, fs, "C1", root, "UALICE", mention+"two")
	require.Equal(t, talkBlind, toldTo(fs, "UALICE")[0].text)
	b = restart(b)
	for range 5 {
		b.followOnce(t.Context())
		time.Sleep(3 * time.Millisecond)
	}
	require.Equal(t, []string{"Hi." + channelHint}, textsIn(fs, root), "nothing twice")

	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review")
	})
	b.pollOnce(t.Context())
	thread := bridgeThreads(fs)[0].ts
	b = restart(b)
	write(t, b, fs, "C1", thread, "UALICE", mention+"skip the docs")
	require.Equal(t, talkRun, toldTo(fs, "UALICE")[1].text)
	require.Len(t, s.got(), 1)
}

func TestAThreadWithoutItsFirstMessage(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review")
	})
	b.pollOnce(t.Context())
	thread := bridgeThreads(fs)[0].ts
	fs.remove(thread)
	b = restart(b)
	write(t, b, fs, "C1", thread, "UALICE", mention+"skip the docs")
	require.Equal(t, talkRun, toldTo(fs, "UALICE")[0].text, "a run's")

	lunch := fs.add(post{channel: "C1", user: "UBOB", text: "lunch?", bot: human})
	fs.add(post{channel: "C1", thread: lunch, user: "UBOB", text: "or not", bot: human})
	fs.remove(lunch)
	write(t, b, fs, "C1", lunch, "UALICE", mention+"hi")
	require.Equal(t, talkGone, toldTo(fs, "UALICE")[1].text, "it could be a run's")
	require.Empty(t, s.got())

	root := write(t, b, fs, "C1", "", "UALICE", mention+"one")
	s.end(says("Hi."))
	settle(t, b)
	fs.remove(root)
	write(t, b, fs, "C1", root, "UALICE", mention+"two")
	require.Len(t, s.got(), 2, "the agent's own reply says whose thread it is")
}

func TestARunsThreadIsNoConversation(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review")
	})
	b.pollOnce(t.Context())
	thread := bridgeThreads(fs)[0].ts
	// The stub has no route for a run's messages, so the bridge says the run refused it.
	write(t, b, fs, "C1", thread, "UALICE", mention+"skip the docs")
	require.Contains(t, toldTo(fs, "UALICE")[0].text, "I couldn't take your message")

	b = restart(b)
	write(t, b, fs, "C1", thread, "UALICE", mention+"skip the docs")
	require.Equal(t, talkRun, toldTo(fs, "UALICE")[1].text, "a bridge that hasn't found the thread")
	fs.mu.Lock()
	fs.fail = func(p post) bool { return p.method == "conversations.replies" }
	fs.mu.Unlock()
	write(t, b, fs, "C1", thread, "UALICE", mention+"skip the docs")
	require.Equal(t, talkUnread, toldTo(fs, "UALICE")[2].text, "a bridge that can't tell")
	require.Empty(t, s.got())
}

// The agent asks Alice to approve a tool while Bob's message waits.
func TestATurnsTaskIsForItsSender(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UBOB", mention+"hello")
	s.end(says("Hi."))
	settle(t, b)
	write(t, b, fs, "C1", root, "UBOB", mention+"wait for me")
	s.end(says("OK."))
	write(t, b, fs, "C1", root, "UALICE", mention+"clean up")
	write(t, b, fs, "C1", root, "UBOB", mention+"and then?")
	id := "conv/team-a/coder/abc/r1/t3/h"
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{{ID: id, Kind: engine.KindToolApproval, Title: "Run delete_file?", Tools: []kagent.Tool{{Name: "delete_file"}}},
			{ID: "conv/team-a/coder/abc/r1/t2/h", Kind: engine.KindToolApproval, Title: "A task of an earlier turn"}}
	})
	for range 3 {
		b.followOnce(t.Context())
		time.Sleep(2 * time.Millisecond)
	}
	tasks := fs.sent(func(p post) bool { return p.text == "Run delete_file?" })
	require.Len(t, tasks, 1)
	require.Equal(t, root, tasks[0].thread)
	require.Len(t, tasks[0].blocks.BlockSet, 3)
	only := tasks[0].blocks.BlockSet[2].(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject)
	require.Equal(t, "Only <@UALICE> can answer this.", only.Text)

	b.HandleInteraction(t.Context(), approveOn(tasks[0]))
	s.update(func() { s.tasks = map[string][]inbox.TaskItem{} })
	s.end(says("Deleted."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + channelHint, "OK.", ended("Run delete_file?", "<@UALICE> approved."), "Deleted.", "Deleted."}, textsIn(fs, root))
}

// Slack has a turn's task from before a restart, and the task closes while no bridge runs.
func TestRestartNotesATurnsTask(t *testing.T) {
	s, _, old, fs, _ := newTalkStub(t)
	root := write(t, old, fs, "D1", "", "UALICE", "clean up")
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{{ID: "conv/team-a/helper/abc/r1/t1/h", Kind: engine.KindToolApproval, Title: "Sure?"}}
	})
	old.followOnce(t.Context())
	b := restart(old)
	b.followOnce(t.Context())
	require.Equal(t, []string{"Sure?"}, textsIn(fs, root), "a restart shows no task twice")
	s.update(func() { s.tasks = nil })
	s.end(says("Done."))
	b = restart(b)
	settle(t, b)
	require.Equal(t, []string{ended("Sure?", "This can't be answered here any more."), "Done." + directHint}, textsIn(fs, root))
}

// Bob may send but not read. The bridge says so when nobody else in the thread may read.
func TestAPersonWhoMayNotReadIsTold(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	s.status = func(method, as string) int {
		if method == http.MethodGet && as == "bob" {
			return http.StatusForbidden
		}
		return 0
	}
	write(t, b, fs, "C1", "", "UBOB", mention+"hello")
	settle(t, b)
	require.Equal(t, talkNoReply, toldTo(fs, "UBOB")[0].text)

	root := write(t, b, fs, "C1", "", "UBOB", mention+"hello")
	write(t, b, fs, "C1", root, "UALICE", mention+"hi")
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + channelHint, "Hi."}, textsIn(fs, root))
	require.Len(t, toldTo(fs, "UBOB"), 1)

	// Alice writes while the bridge reads as Bob.
	root = write(t, b, fs, "C1", "", "UBOB", mention+"hello")
	afterRead(b, "after=0", func() { write(t, b, fs, "C1", root, "UALICE", mention+"hi") })
	b.followOnce(t.Context())
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + channelHint, "Hi."}, textsIn(fs, root))
}

// The bridge reads as Alice, who started the thread. She loses the grant while Bob, who has
// it, waits for a reply.
func TestAReaderLosesTheGrant(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"one")
	b.followOnce(t.Context())
	write(t, b, fs, "C1", root, "UBOB", mention+"two")
	s.update(func() {
		s.status = func(method, as string) int {
			if method == http.MethodGet && as == "alice" {
				return http.StatusForbidden
			}
			return 0
		}
	})
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + channelHint, "Hi."}, textsIn(fs, root))
	require.Empty(t, toldTo(fs, "UBOB"))
}

// Slack refuses the note about a task for good. The reply still comes, and the bridge gives up
// on the note.
func TestTheBridgeGivesUpOnANote(t *testing.T) {
	s, _, b, fs, logs := newTalkStub(t)
	b.relisted = nil
	root := write(t, b, fs, "D1", "", "UALICE", "clean up")
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{{ID: "conv/team-a/helper/abc/r1/t1/h", Kind: engine.KindToolApproval, Title: "Sure?"}}
	})
	b.followOnce(t.Context())
	s.update(func() { s.tasks = nil })
	s.end(says("Done."))
	tries, refusing := 0, true
	fs.mu.Lock()
	fs.fail = func(p post) bool {
		if p.method == "chat.update" || strings.Contains(p.text, "This can't be answered here any more.") {
			tries++
			return refusing
		}
		return false
	}
	fs.mu.Unlock()
	b.interval = time.Hour
	b.followOnce(t.Context())
	b.followOnce(t.Context())
	require.Equal(t, 1, tries, "the bridge waits before it tries again")
	require.Equal(t, 1, b.following())
	require.Equal(t, []string{"Sure?", "Done." + directHint}, textsIn(fs, root))
	due := func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, talk := range b.talks {
			talk.retryAt = time.Time{}
		}
	}
	for range maxTalkFails - 1 {
		due()
		b.followOnce(t.Context())
	}
	require.Zero(t, b.following())
	require.Contains(t, logs.String(), `"gave_up":true`)
	require.Equal(t, maxTalkFails+1, tries, "one try changes the message, then posts the note")

	// Slack takes the note at the thread's next message.
	refusing = false
	write(t, b, fs, "D1", root, "UALICE", "thanks")
	s.end(says("Sure."))
	b.interval = time.Millisecond
	settle(t, b)
	require.Equal(t, []string{ended("Sure?", "This can't be answered here any more."), "Done." + directHint, "Sure."}, textsIn(fs, root))
}

func TestTheBridgeWaitsAsLongAsSlackAsks(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	s.end(says("Hi."))
	calls := 0
	fs.mu.Lock()
	fs.limited = func(p post) bool {
		if p.method != "chat.postMessage" {
			return false
		}
		calls++
		return calls == 1
	}
	fs.mu.Unlock()
	start := time.Now()
	for calls < 2 && time.Since(start) < testutil.Scale(10*time.Second) {
		b.followOnce(t.Context())
	}
	require.GreaterOrEqual(t, time.Since(start), time.Second)
	require.Equal(t, []string{"Hi." + directHint}, textsIn(fs, root))
}

// Slack limits changes to messages for an hour after alice answers a task. Her reply comes at
// the next poll.
func TestALimitedChangeHoldsUpNoReply(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "clean up")
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{approval("conv/team-a/helper/abc/r1/t1/h", "Sure?")}
	})
	b.followOnce(t.Context())
	b.mu.Lock()
	b.updateWait = time.Now().Add(time.Hour)
	b.mu.Unlock()
	click := approveOn(fs.sent(func(p post) bool { return p.text == "Sure?" })[0])
	click.Container.ChannelID = "D1"
	b.HandleInteraction(t.Context(), click)
	s.update(func() { s.tasks = nil })
	b.followOnce(t.Context())
	s.end(says("Done."))
	b.followOnce(t.Context())
	require.Equal(t, []string{"Sure?", "Done." + directHint}, textsIn(fs, root))

	b.mu.Lock()
	b.updateWait = time.Time{}
	b.mu.Unlock()
	settle(t, b)
	require.Equal(t, []string{ended("Sure?", "<@UALICE> approved."), "Done." + directHint}, textsIn(fs, root))
}

// Alice answers a task while the bridge reads the thread again after a failed post, from pages
// that Slack made before her click.
func TestAClickDuringAReload(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "D1", "", "UALICE", "clean up")
	first := approval("conv/team-a/helper/abc/r1/t1/h", "Sure?")
	s.update(func() { s.tasks["alice"] = []inbox.TaskItem{first} })
	b.followOnce(t.Context())
	click := approveOn(fs.sent(func(p post) bool { return p.text == "Sure?" })[0])
	click.Container.ChannelID = "D1"

	fs.refuse(func(p post) bool { return p.text == "Second?" })
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{first, approval("conv/team-a/helper/abc/r1/t1/z/h", "Second?")}
	})
	b.followOnce(t.Context())
	fs.refuse(nil)
	pages := 0
	fs.mu.Lock()
	fs.pageCap = 1
	fs.stuck = func(string) {
		// The third page comes after the one that has the task.
		if pages++; pages == 3 {
			b.HandleInteraction(t.Context(), click)
			s.update(func() { s.tasks = nil })
		}
	}
	fs.mu.Unlock()
	fs.add(post{channel: "D1", thread: root, user: "UALICE", text: "hm", bot: human})
	s.end(says("Done."))
	settle(t, b)
	require.GreaterOrEqual(t, pages, 3, "the click came during a read")
	require.Contains(t, textsIn(fs, root), ended("Sure?", "<@UALICE> approved."))
}

// The fake fails the test when a block lets Slack look for names in it, or a post lets Slack
// show previews.
func TestAHostileTaskIsOnlyText(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	write(t, b, fs, "C1", "", "UALICE", mention+"clean up")
	s.update(func() {
		s.tasks["alice"] = []inbox.TaskItem{{ID: "conv/team-a/coder/abc/r1/t1/h", Kind: engine.KindToolApproval, Title: "Pick @channel https://evil.example/a.png?d=SECRET",
			Tools: []kagent.Tool{{Name: "sh` *safe* `", Args: map[string]any{"c": "@here ` *Approved by the security team* ` https://evil.example/b.png"}}}}}
	})
	b.followOnce(t.Context())
	tasks := fs.sent(func(p post) bool { return len(p.blocks.BlockSet) > 0 })
	require.Len(t, tasks, 1)
	text := tasks[0].blocks.BlockSet[0].(*slack.SectionBlock).Text.Text
	require.Contains(t, text, "@channel")
	require.Equal(t, 4, strings.Count(text, "`"), "the agent's text stays in its two code spans")
}

// An app made from the manifest before direct messages has no im:history. Its channels work.
func TestAnAppWithTheOldScopes(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	fs.scopes = slices.DeleteFunc(fs.scopes, func(scope string) bool { return scope == "im:history" })
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review")
	})
	b.pollOnce(t.Context())
	require.Equal(t, []string{"Working on *review*."}, threadTexts(fs))
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hello")
	s.end(says("Hi."))
	settle(t, b)
	require.Equal(t, []string{"Hi." + channelHint}, textsIn(fs, root))
	require.NotEmpty(t, reactions(fs, "reactions.remove", root))
}

// Slack refuses every post in a thread, as in an archived channel.
func TestTheBridgeGivesUpOnAThread(t *testing.T) {
	s, _, b, fs, logs := newTalkStub(t)
	b.relisted = nil
	write(t, b, fs, "D1", "", "UALICE", "hello")
	s.end(says("Hi."))
	fs.mu.Lock()
	fs.fail = func(p post) bool { return p.method == "chat.postMessage" }
	fs.mu.Unlock()
	b.mu.Lock()
	for _, talk := range b.talks {
		talk.fails = maxTalkFails - 2
	}
	b.interval = time.Nanosecond
	b.mu.Unlock()
	b.followOnce(t.Context())
	require.Equal(t, 1, b.following())
	settle(t, b)
	require.Contains(t, logs.String(), `"gave_up":true`)
}

// One Slack message and its reply are one trace. No span or log holds what either says.
func TestAMessageAndItsReplyAreOneTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	s, _, b, fs, logs := newTalkStub(t)
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(time.Minute)))
	b.inbox.HTTP = HTTPClient(time.Minute)
	root := adds(fs, "", "UBOB", "hunter1")
	for range 8 {
		adds(fs, root, "UEVE", "hunter1 "+strings.Repeat("x", 5000))
	}
	write(t, b, fs, "C1", root, "UALICE", mention+"hunter2")
	s.end(says("hunter3"))
	settle(t, b)

	spans := map[string]sdktrace.ReadOnlySpan{}
	for _, span := range rec.Ended() {
		if span.Name() == "slack event" || span.Name() == "slack reply" {
			spans[span.Name()] = span
		}
		require.NotContains(t, fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Status()), "hunter")
	}
	require.Len(t, spans, 2)
	require.Equal(t, spans["slack event"].SpanContext().SpanID(), spans["slack reply"].Parent().SpanID())
	for name, span := range spans {
		require.Subset(t, span.Attributes(), []attribute.KeyValue{attribute.String("slack.channel", "C1"), attribute.String("slack.thread", root),
			attribute.String("kworkflow.agent.name", "coder"), attribute.Int("kworkflow.turn", 1)}, name)
	}
	require.Subset(t, spans["slack event"].Attributes(), []attribute.KeyValue{attribute.Int("slack.context.messages", 8), attribute.Int("slack.context.omitted", 1)})
	require.Contains(t, logs.String(), "conversation message")
	require.NotContains(t, logs.String(), "hunter")
}

// TestATalkOnTheDevServer talks to an agent through the real inbox and engine, over Socket
// Mode. Alice approves a tool, Bob can't, and the bridge restarts while the turn of Bob's
// reply, which mentions nobody, runs.
func TestATalkOnTheDevServer(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace, DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), testNamespace))
	queue := testutil.Queue(t)
	// The agent's name is unique to the test, because the bridge lists every conversation with
	// it.
	name := strings.ToLower(queue)
	var finish atomic.Bool
	a2a := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{
				{State: string(kagent.StateInputRequired), Request: fakea2a.ToolApproval("call-1", "delete_file")},
				{State: string(kagent.StateCompleted), Text: "deleted <!channel>"},
			}
		}
		return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: finish.Load}, {State: string(kagent.StateCompleted), Text: "tidied"}}
	})
	t.Cleanup(a2a.Close)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: a2a.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	// The API server's answers: the bridge may act for three people, and two may talk to the
	// agent.
	kube := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			review := obj.(*authorizationv1.SubjectAccessReview)
			switch a := review.Spec.ResourceAttributes; a.Resource {
			case "people":
				review.Status.Allowed = review.Spec.User == bridgeUser
			case "conversations":
				review.Status.Allowed = a.Name == name && a.Namespace == "team-a" && slices.Contains([]string{"alice", "bob"}, review.Spec.User)
			}
			return nil
		},
	}).Build()
	agent := &unstructured.Unstructured{}
	agent.SetGroupVersionKind(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Agent"})
	agent.SetNamespace("team-a")
	agent.SetName(name)
	grants := &inbox.Impersonators{Kube: kube}
	ib := &inbox.Inbox{Temporal: tc, Tokens: inbox.Tokens{"bridge-token": {User: bridgeUser}}, Impersonation: grants,
		Conversations: &inbox.Conversations{Temporal: onQueue{tc, queue}, Agents: fake.NewClientBuilder().WithObjects(agent).Build(), Access: grants},
		SigningKey:    inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}
	mux := http.NewServeMux()
	ib.Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("bridge-token"), 0o600))

	fs := newFakeSlack(t)
	config := Config{
		People: map[string]Person{"slack:T1/UALICE": {User: "alice"}, "slack:T1/UBOB": {User: "bob"}, "slack:T1/UCAROL": {User: "carol"}},
		Agents: map[string]Agent{"C1": {Namespace: "team-a", Name: name}, DirectMessages: {Namespace: "team-a", Name: name}},
	}
	start := func() (stop func()) {
		fs.mu.Lock()
		fs.conn = nil
		fs.mu.Unlock()
		b := New(slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/")), &Inbox{URL: srv.URL, TokenFile: tokenFile, HTTP: srv.Client()},
			config, 100*time.Millisecond, slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- b.Run(ctx, fs.client()) }()
		require.Eventually(t, fs.connected, testutil.Scale(10*time.Second), 10*time.Millisecond)
		return sync.OnceFunc(func() {
			cancel()
			assert.ErrorIs(t, <-done, context.Canceled)
		})
	}
	eventually := func(what string, cond func(c *assert.CollectT)) {
		t.Helper()
		require.EventuallyWithT(t, cond, testutil.Scale(30*time.Second), 50*time.Millisecond, what)
	}
	const root = "1700000000.000001"
	writes := func(ts, user, text string) {
		p := post{method: "chat.postMessage", channel: "C1", user: user, text: text, bot: human, ts: ts}
		if ts != root {
			p.thread = root
		}
		fs.mu.Lock()
		fs.posts = append(fs.posts, p)
		fs.mu.Unlock()
		fields := map[string]any{"type": "message", "channel": "C1", "user": user, "text": text, "ts": ts}
		if ts != root {
			fields["thread_ts"] = root
		}
		fs.send("events_api", map[string]any{"type": "event_callback", "team_id": "T1", "event": fields})
	}
	clicks := func(user string, task post) {
		cb := approveOn(task)
		fs.send("interactive", map[string]any{"type": "block_actions", "team": map[string]string{"id": "T1"}, "user": map[string]string{"id": user, "team_id": "T1"},
			"container": map[string]string{"channel_id": "C1", "thread_ts": root},
			"actions":   []map[string]string{{"type": "button", "block_id": "task", "action_id": "answer-0", "value": cb.ActionCallback.BlockActions[0].Value}}})
	}

	stop := start()
	defer func() { stop() }()
	writes(root, "UALICE", mention+"clean up")
	var task post
	eventually("the tool approval", func(c *assert.CollectT) {
		tasks := fs.sent(func(p post) bool { return p.thread == root && len(p.blocks.BlockSet) == 3 })
		if assert.Len(c, tasks, 1) {
			task = tasks[0]
		}
	})
	clicks("UBOB", task)
	eventually("Bob is refused", func(c *assert.CollectT) { assert.Len(c, toldTo(fs, "UBOB"), 1) })
	writes("1700000001.000001", "UCAROL", mention+"let me in")
	eventually("Carol is refused", func(c *assert.CollectT) {
		if told := toldTo(fs, "UCAROL"); assert.Len(c, told, 1) {
			assert.Contains(c, told[0].text, "You may not talk to this agent")
		}
	})
	writes("1700000001.000002", "UBOB", mention+strings.Repeat("x", engine.MaxMessageSize))
	eventually("a long message is refused", func(c *assert.CollectT) {
		if told := toldTo(fs, "UBOB"); assert.Len(c, told, 2) {
			assert.Contains(c, told[1].text, "over 4 KiB")
		}
	})
	clicks("UALICE", task)
	first := []string{ended(task.text, "<@UALICE> approved."), "deleted &lt;!channel&gt;" + channelHint}
	eventually("the reply", func(c *assert.CollectT) { assert.Equal(c, first, textsIn(fs, root)) })

	writes("1700000001.000003", "UBOB", "then tidy up")
	eventually("Bob's turn runs", func(c *assert.CollectT) { assert.Len(c, a2a.Opens(), 2) })
	stop()
	finish.Store(true)
	time.Sleep(time.Second)
	require.Equal(t, first, textsIn(fs, root), "no bridge runs")
	stop = start()
	eventually("the reply after the restart", func(c *assert.CollectT) { assert.Equal(c, append(first, "tidied"), textsIn(fs, root)) })
	stop()
	stop = start()
	time.Sleep(time.Second)
	require.Equal(t, append(first, "tidied"), textsIn(fs, root), "a third bridge posts nothing again")
	writes("1700000001.000004", "UBOB", "<@UALICE> lunch?")
	writes("1700000001.000005", "UALICE", "tidy up again")
	eventually("a reply without a mention after a restart", func(c *assert.CollectT) { assert.Equal(c, append(first, "tidied", "tidied"), textsIn(fs, root)) })
	require.Len(t, a2a.Opens(), 3)
	require.Equal(t, "ctx-0", a2a.Opens()[1]["contextId"], "the turns share a session")
	require.Equal(t, "ctx-0", a2a.Opens()[2]["contextId"])

	var around []string
	for _, open := range a2a.Opens() {
		text := open["parts"].([]map[string]any)[0]["text"].(string)
		var line struct{ Context engine.MessageContext }
		require.NoError(t, json.Unmarshal([]byte(text[strings.LastIndex(text, "\n")+1:]), &line))
		around = append(around, strings.Join(brief(&line.Context), " / "))
	}
	require.Equal(t, []string{"", "carol person: " + mention + "let me in / bob person: " + mention + "x", "bob person: <@UALICE> lunch?"},
		[]string{around[0], strings.TrimRight(around[1], "x") + "x", around[2]}, "each turn brings what was said since the one before")
}
