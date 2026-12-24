package slackbridge

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Each reply comes to the bridge that saw the thread start, and to one that started since.
func TestWhichRepliesReachTheAgent(t *testing.T) {
	for name, tc := range map[string]struct {
		root, user, text string
		reaches          bool
		// told is the private note the reply gets.
		told string
	}{
		"a reply":                       {root: mention + "hi", user: "UBOB", text: "go on", reaches: true},
		"a mention in Slack's old form": {root: "hi <@" + fakeBotUser + "|kworkflow>", user: "UBOB", text: "go on", reaches: true},
		"the bot and someone else":      {root: mention + "hi", user: "UBOB", text: mention + "ask <@UALICE>", reaches: true},
		"someone else":                  {root: mention + "hi", user: "UBOB", text: "right, <@UALICE>?"},
		"a group":                       {root: mention + "hi", user: "UBOB", text: "<!subteam^S1> look"},
		"here":                          {root: mention + "hi", user: "UBOB", text: "<!here> look"},
		"the channel":                   {root: mention + "hi", user: "UBOB", text: "<!channel|channel> look"},
		"everyone":                      {root: mention + "hi", user: "UBOB", text: "<!everyone> look"},
		"a channel's name and a link":   {root: mention + "hi", user: "UBOB", text: "see <#C2> and <https://example.com>", reaches: true},
		"a stranger":                    {root: mention + "hi", user: "UEVE", text: "me too"},
		"a stranger who mentions":       {root: mention + "hi", user: "UEVE", text: mention + "me too", told: talkUnmapped},
		"only a file":                   {root: mention + "hi", user: "UBOB", text: "", told: talkNoText},
		"a thread of people":            {root: "lunch?", user: "UBOB", text: "yes"},
		"a thread that calls Alice":     {root: "<@UALICE> lunch?", user: "UBOB", text: "yes"},
		"people, and a mention":         {root: "lunch?", user: "UBOB", text: mention + "where?", reaches: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "C1", "", "UALICE", tc.root)
			s.end(says("Hi."))
			settle(t, b)
			for range 2 {
				before, told := len(s.got()), len(toldTo(fs, tc.user))
				at := write(t, b, fs, "C1", root, tc.user, tc.text)
				got, notes := s.got()[before:], toldTo(fs, tc.user)[told:]
				if tc.reaches {
					require.Len(t, got, 1)
					require.Equal(t, sentMessage{"bob", "team-a/coder/C1:" + root, "C1/" + at, strings.TrimSpace(strings.ReplaceAll(tc.text, mention, ""))}, got[0])
				} else {
					require.Empty(t, got)
				}
				if tc.told == "" {
					require.Empty(t, notes)
				} else {
					require.Len(t, notes, 1)
					require.Equal(t, tc.told, notes[0].text)
				}
				s.end(says("OK."))
				settle(t, b)
				b = restart(b)
				settle(t, b)
			}
		})
	}
}

// A reply also sent to the channel is a reply. Bob's user ID from another workspace isn't Bob.
func TestARepliesSender(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	reply := func(field, value string) {
		b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UBOB", "text": "go on", "ts": "1800000000.000001", "thread_ts": root, field: value}))
	}
	reply("user_team", "T9")
	require.Len(t, s.got(), 1)
	require.Empty(t, toldTo(fs, "UBOB"))
	reply("subtype", "thread_broadcast")
	require.Len(t, s.got(), 2)
}

// Slack's answer lacks the thread's first message, and then every message.
func TestAReadWithoutTheFirstMessage(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	fs.add(post{channel: "C1", thread: "1700000000.000001", user: "UALICE", text: mention + "why?", bot: human})
	write(t, b, fs, "C1", "1700000000.000001", "UBOB", "go on")
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UBOB", "text": "go on", "ts": "1700000000.000004", "thread_ts": "1700000000.000003"}))
	require.Empty(t, s.got())
	require.Empty(t, toldTo(fs, "UBOB"))
}

// People talk, and Bob asks the agent partway. The thread is still theirs, also while the
// agent's turn runs.
func TestAMentionPartwayAnswersOnlyThatMessage(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", "the build is red")
	write(t, b, fs, "C1", root, "UBOB", mention+"why?")
	write(t, b, fs, "C1", root, "UALICE", "I'll look too")
	s.end(says("A flake."))
	settle(t, b)
	require.Equal(t, []string{"A flake." + mentionHint}, textsIn(fs, root))
	write(t, b, fs, "C1", root, "UBOB", "of course")
	b = restart(b)
	write(t, b, fs, "C1", root, "UBOB", "of course")
	require.Len(t, s.got(), 1)
	write(t, b, fs, "C1", root, "UBOB", mention+"fix it")
	require.Len(t, s.got(), 2)
}

// A bot's message that mentions the bridge's starts nothing, and neither do replies to it.
func TestAThreadABotStarts(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	alert := fs.add(post{channel: "C1", text: mention + "the disk is full", bot: "BALERTS"})
	write(t, b, fs, "C1", alert, "UALICE", "on it")
	require.Empty(t, s.got())
	require.Empty(t, toldTo(fs, "UALICE"))
}

// A run's thread that the bridge doesn't follow yet, as after a restart.
func TestAReplyInARunsThreadIsNotForTheAgent(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review")
	})
	b.pollOnce(t.Context())
	thread := bridgeThreads(fs)[0].ts
	b = restart(b)
	write(t, b, fs, "C1", thread, "UALICE", "skip the docs")
	require.Empty(t, s.got())
	require.Empty(t, toldTo(fs, "UALICE"))

	b.pollOnce(t.Context())
	write(t, b, fs, "C1", thread, "UALICE", "skip the docs")
	require.Contains(t, toldTo(fs, "UALICE")[0].text, "The run didn't take your message", "the run gets it once the bridge has the thread")
	require.Empty(t, s.got())
}

func TestABusyThreadIsReadOnce(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	fs.mu.Lock()
	fs.pageCap = 5
	fs.mu.Unlock()
	lunch := write(t, b, fs, "C1", "", "UALICE", "lunch?")
	other := write(t, b, fs, "C2", "", "UALICE", "no agent here")
	for i := range 50 {
		write(t, b, fs, "C1", "", "UBOB", "not a reply")
		write(t, b, fs, "C1", lunch, "UEVE", "a stranger")
		write(t, b, fs, "C1", lunch, "UBOB", "<@UALICE> hm")
		write(t, b, fs, "C2", other, "UBOB", "hm")
		if i == 0 {
			require.Zero(t, fs.reads(), "none of these needs the first message")
		}
		write(t, b, fs, "C1", lunch, "UBOB", fmt.Sprint(i))
	}
	require.Equal(t, 1, fs.reads())
	fs.remove(lunch)
	b = restart(b)
	for i := range 50 {
		write(t, b, fs, "C1", lunch, "UBOB", fmt.Sprint(i))
	}
	require.Equal(t, 2, fs.reads(), "a thread without its first message")
	require.Empty(t, s.got())
}

func TestTheBridgeRemembersOnlySoManyThreads(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	for i := range maxAsides {
		b.asides[fmt.Sprint(i)] = "not_mentioned"
	}
	for range 3 {
		write(t, b, fs, "C1", write(t, b, fs, "C1", "", "UALICE", "lunch?"), "UBOB", "yes")
	}
	require.Equal(t, 3, fs.reads())
	require.Len(t, b.asides, maxAsides)
	require.Empty(t, s.got())
}

// The verdict on a thread follows its first message, for the bridge that has read it and for
// one that hasn't.
func TestAChangedFirstMessage(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	reaches := func(want bool, why string) {
		t.Helper()
		for range 2 {
			before := len(s.got())
			write(t, b, fs, "C1", root, "UBOB", "go on")
			require.Equal(t, want, len(s.got()) > before, why)
			s.end(says("OK."))
			settle(t, b)
			b = restart(b)
			settle(t, b)
		}
		write(t, b, fs, "C1", root, "UBOB", "go on")
		s.end(says("OK."))
		settle(t, b)
	}
	reaches(true, "as written")
	edits(t, b, fs, root, "hi")
	reaches(false, "the mention removed")
	sent := len(s.got())
	edits(t, b, fs, root, mention+"hi there")
	require.Len(t, s.got(), sent, "an edit sends nothing")
	reaches(true, "a mention added")

	reads := fs.reads()
	edits(t, b, fs, root, mention+"hi there")
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "subtype": "message_changed", "channel": "C1", "ts": "1800000000.000002",
		"message":          map[string]any{"type": "message", "user": "UBOB", "text": "go!", "ts": "1800000000.000001", "thread_ts": root},
		"previous_message": map[string]any{"type": "message", "user": "UBOB", "text": "go on", "ts": "1800000000.000001", "thread_ts": root}}))
	write(t, b, fs, "C1", root, "UBOB", "go on")
	require.Equal(t, reads+1, fs.reads(), "a link preview or an edited reply changes nothing, so the bridge reads only what the thread has had")
	s.end(says("OK."))
	settle(t, b)

	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "subtype": "message_changed", "channel": "C1", "ts": "1800000000.000002",
		"message": map[string]any{"type": "message", "user": "UALICE", "text": "hi", "ts": root}}))
	reads = fs.reads()
	write(t, b, fs, "C1", root, "UBOB", "go on")
	require.Equal(t, reads+2, fs.reads(), "a change that doesn't say what the message was")
	s.end(says("OK."))
	settle(t, b)

	fs.remove(root)
	b.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "subtype": "message_deleted", "channel": "C1", "ts": "1800000000.000003", "deleted_ts": root}))
	reaches(false, "deleted")
	require.Empty(t, toldTo(fs, "UBOB"))
	sent = len(s.got())
	write(t, b, fs, "C1", root, "UBOB", mention+"go on")
	require.Len(t, s.got(), sent+1, "a mention still works, because the agent's replies say whose thread it is")
}

// Alice takes the mention out just after Slack answers the read for Bob's reply.
func TestAnEditDuringTheRead(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	s.end(says("Hi."))
	settle(t, b)
	reads := fs.reads()
	edited := make(chan struct{})
	var once sync.Once
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/"), slack.OptionHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(r)
		if strings.HasSuffix(r.URL.Path, "conversations.replies") {
			once.Do(func() {
				go func() {
					defer close(edited)
					edits(t, b, fs, root, "hi")
				}()
				select {
				case <-edited:
				case <-time.After(50 * time.Millisecond):
				}
			})
		}
		return resp, err
	})}))
	write(t, b, fs, "C1", root, "UBOB", "go on")
	require.Greater(t, fs.reads(), reads, "the bridge read the thread")
	<-edited
	sent := len(s.got())
	write(t, b, fs, "C1", root, "UBOB", "go on")
	require.Len(t, s.got(), sent)
}

// Slack fails, then asks the bridge to wait. Replies are dropped without a note, and the
// bridge asks again only when Slack allows it. A run's thread works all the while.
func TestAReplyTheBridgeCantPlace(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	s.end(says("Hi."))
	settle(t, b)
	down, limited := true, false
	fs.mu.Lock()
	fs.fail = func(p post) bool { return down && p.method == "conversations.replies" }
	fs.limited = func(p post) bool { return limited && p.method == "conversations.replies" }
	fs.mu.Unlock()
	set := func(d, l bool) {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		down, limited = d, l
	}
	write(t, b, fs, "C1", root, "UBOB", "go on")
	set(false, true)
	reads := fs.reads()
	start := time.Now()
	for range 20 {
		write(t, b, fs, "C1", root, "UBOB", "go on")
	}
	if time.Since(start) < time.Second {
		require.Equal(t, reads+1, fs.reads(), "Slack asked for a second")
	}
	require.Len(t, s.got(), 1)
	require.Empty(t, toldTo(fs, "UBOB"))

	set(false, false)
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "One?")
	require.Contains(t, threadTexts(fs), ended("One?", "<@UALICE> approved."))
	b.mu.Lock()
	require.LessOrEqual(t, time.Until(b.slackWait), time.Second)
	b.slackWait = time.Now()
	b.mu.Unlock()
	write(t, b, fs, "C1", root, "UBOB", "go on")
	require.Len(t, s.got(), 2)
}

// Slack doesn't answer the read of one thread. Clicks and other threads don't wait for it.
func TestAStuckReadHoldsUpOnlyItsThread(t *testing.T) {
	s, runs, b, fs, _ := newTalkStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", "lunch?")
	reading, release := make(chan struct{}), make(chan struct{})
	fs.stuck = func(ts string) {
		if ts == root {
			close(reading)
			<-release
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		write(t, b, fs, "C1", root, "UBOB", "yes")
	}()
	select {
	case <-reading:
	case <-done:
		t.Fatal("the bridge didn't read the thread")
	}
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "One?")
	require.Contains(t, threadTexts(fs), ended("One?", "<@UALICE> approved."))
	write(t, b, fs, "C1", "", "UALICE", mention+"hi")
	require.Len(t, s.got(), 1)
	close(release)
	<-done
}
