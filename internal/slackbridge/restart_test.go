package slackbridge

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	oldStart = "2020-01-01 00:00:00Z"
	closing  = "run/team-a/w/2"
)

// restart is a new bridge on b's Slack, inbox and config, as after a pod restart.
func restart(b *Bridge) *Bridge {
	return New(b.slack, b.inbox, b.config, b.interval, b.logger)
}

// textsIn are the texts the bridge posted in the thread at ts, in order.
func textsIn(fs *fakeSlack, ts string) []string {
	var out []string
	for _, p := range fs.sent(func(p post) bool { return p.method == "chat.postMessage" && p.thread == ts && p.bot == "" }) {
		out = append(out, p.text)
	}
	return out
}

// bridgeThreads are the threads the bridge opened.
func bridgeThreads(fs *fakeSlack) []post {
	return fs.sent(func(p post) bool { return p.method == "chat.postMessage" && p.thread == "" && p.bot == "" })
}

// TestRestartReusesThreads restarts the bridge while one run waits on two tasks and another
// runs. While the bridge is down, someone decides the second task in the inbox, the other
// run closes, and another app posts a message whose metadata claims the first run. The new
// bridge reads the channel's history a message at a time, reuses both threads, posts each
// change once, and says the second task is no longer open. It doesn't say so of the first
// task, whose click note the old bridge posted.
func TestRestartReusesThreads(t *testing.T) {
	s, old, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}, {ID: closing, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review", approval("task/1", "One?"), approval("task/2", "Two?"))
		s.details[closing] = running("build")
	})
	old.pollOnce(t.Context())
	clickApprove(t, old, fs, "One?")
	threads := bridgeThreads(fs)
	require.Len(t, threads, 2)
	review, build := threads[0].ts, threads[1].ts

	fs.add(post{channel: "C1", text: "Run `" + stubRun + "` started.", bot: "BOTHER",
		metadata: slack.SlackMetadata{EventType: metaType, EventPayload: map[string]any{"run": stubRun, "key": openKey}}})
	s.update(func() {
		s.list[1].Status = completed
		s.details[stubRun] = running("review")
		s.details[closing] = closedAt(time.Now())
	})
	fs.mu.Lock()
	fs.pageCap = 1
	fs.mu.Unlock()

	b := restart(old)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 2, "no thread opens twice")
	require.Equal(t, []string{ended("One?", "<@UALICE> approved."), ended("Two?", noLongerOpen)}, textsIn(fs, review))
	require.Equal(t, []string{"That was my last step, so I'm done."}, textsIn(fs, build))
	fs.mu.Lock()
	defer fs.mu.Unlock()
	require.Equal(t, 4, fs.calls["/api/conversations.history"], "a page for each of the 3 top-level messages, and the old bridge's empty read")
}

// TestPollWaitsForTheScan restarts the bridge while Slack refuses to read the channel's
// history, then the thread. The bridge opens no thread and posts nothing until it has read
// both, then reuses the thread.
func TestPollWaitsForTheScan(t *testing.T) {
	s, old, fs, logs := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	old.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
	before := threadTexts(fs)

	b := restart(old)
	for _, method := range []string{"conversations.history", "conversations.replies"} {
		fs.mu.Lock()
		fs.fail = func(p post) bool { return p.method == method }
		fs.mu.Unlock()
		b.pollOnce(t.Context())
		require.Len(t, bridgeThreads(fs), 1, "while Slack refuses %s", method)
		require.Equal(t, before, threadTexts(fs), "while Slack refuses %s", method)
	}
	require.Contains(t, logs.String(), "read the channel's history")
	require.Contains(t, logs.String(), "reuse thread")

	fs.mu.Lock()
	fs.fail = nil
	fs.mu.Unlock()
	s.update(func() { s.details[stubRun] = running("ship", approval("task/1", "One?")) })
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
	require.Equal(t, before, threadTexts(fs))
	b.settleChecklists(t)
	require.Contains(t, bridgeThreads(fs)[0].text, "Now: *ship*.")
}

// TestRestartFindsARunListedLater restarts the bridge while the reader's list leaves out a
// run that has a thread. The bridge reads no history for it then. When the list shows the
// run again, the bridge looks for its thread and reuses it.
func TestRestartFindsARunListedLater(t *testing.T) {
	s, old, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review")
	})
	old.pollOnce(t.Context())
	s.update(func() {
		s.hiddenFrom = "watcher"
		s.details[stubRun] = running("ship")
	})
	b := restart(old)
	b.pollOnce(t.Context())
	s.update(func() { s.hiddenFrom = "" })
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
	b.settleChecklists(t)
	require.Contains(t, bridgeThreads(fs)[0].text, "Now: *ship*.")
}

func historyCalls(fs *fakeSlack) int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.calls["/api/conversations.history"]
}

// TestInboxBlipKeepsTheSearch lists a closed run without a thread, which the bridge looks
// for once. A failed list doesn't make it read the channel's history for the run again.
func TestInboxBlipKeepsTheSearch(t *testing.T) {
	s, b, fs, _ := newStub(t)
	start := time.Now().Add(-20 * time.Hour).UTC().Format(startLayout)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: closing, Status: completed, Start: start}}
		s.details[closing] = closedAt(time.Now().Add(-19 * time.Hour))
	})
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, 1, historyCalls(fs))

	url := b.inbox.URL
	b.inbox.URL = "http://127.0.0.1:1"
	b.pollOnce(t.Context())
	b.inbox.URL = url
	b.pollOnce(t.Context())
	require.Equal(t, 1, historyCalls(fs), "an inbox blip rescans a closed run that has no thread")
}

// TestScanFailureSyncsThreadedRuns fails the history read for a new run. The channel's
// other runs, whose threads the bridge has, still get their new stage in that poll.
func TestScanFailureSyncsThreadedRuns(t *testing.T) {
	s, b, fs, _ := newStub(t)
	const n = 25
	var ids []string
	s.update(func() {
		for i := range n {
			id := fmt.Sprintf("run/team-a/w/%d", 100+i)
			ids = append(ids, id)
			s.list = append(s.list, inbox.RunItem{ID: id, Status: engine.ExecutionRunning, Start: oldStart})
			s.details[id] = running("review")
		}
	})
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), n)

	fs.mu.Lock()
	fs.fail = func(p post) bool { return p.method == "conversations.history" }
	fs.mu.Unlock()
	s.update(func() {
		s.list = append(s.list, inbox.RunItem{ID: "run/team-a/w/999", Status: engine.ExecutionRunning, Start: oldStart})
		s.details["run/team-a/w/999"] = running("review")
		for _, id := range ids {
			s.details[id] = running("ship")
		}
	})
	b.pollOnce(t.Context())
	b.settleChecklists(t)
	for _, p := range bridgeThreads(fs) {
		require.Contains(t, p.text, "Now: *ship*.")
	}
}

// TestRestartKeepsAFoundThreadThroughAReadMiss restarts the bridge, which finds the run's
// thread, and fails one read of the run. The bridge opens no second thread.
func TestRestartKeepsAFoundThreadThroughAReadMiss(t *testing.T) {
	s, old, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review")
	})
	old.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
	b := restart(old)
	var detail inbox.RunDetail
	s.update(func() { detail = s.details[stubRun]; delete(s.details, stubRun) })
	b.pollOnce(t.Context())
	s.update(func() { s.details[stubRun] = detail })
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1, "a read miss after the scan opens a second thread")
}

// TestPollFindsAForgottenThread forgets a listed run's thread after the reader can't
// read the run for maxMisses polls. The bridge looks for the thread again, once, and when
// the reader can read the run, reuses it.
func TestPollFindsAForgottenThread(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review")
	})
	b.pollOnce(t.Context())
	var detail inbox.RunDetail
	s.update(func() { detail = s.details[stubRun]; delete(s.details, stubRun) })
	for range maxMisses {
		b.pollOnce(t.Context())
	}
	require.Zero(t, b.tracked())
	before := historyCalls(fs)
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	require.Equal(t, 1, historyCalls(fs)-before, "one search for the forgotten run")
	s.update(func() { s.details[stubRun] = detail })
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
}

// TestRestartKeepsTheNewerThread restarts the bridge after a lost answer to a run's first
// post left two threads for the run. The bridge reuses the newer one, which the old bridge
// used.
func TestRestartKeepsTheNewerThread(t *testing.T) {
	s, old, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review")
	})
	stale := fs.add(post{channel: "C1", text: "Run `" + stubRun + "` started.",
		metadata: slack.SlackMetadata{EventType: metaType, EventPayload: map[string]any{"run": stubRun, "key": openKey}}})
	old.searched[stubRun] = true
	old.pollOnce(t.Context())
	threads := bridgeThreads(fs)
	require.Len(t, threads, 2)
	used := threads[1].ts
	require.NotEqual(t, stale, used)
	s.update(func() { s.details[stubRun] = running("ship") })
	b := restart(old)
	b.pollOnce(t.Context())
	b.settleChecklists(t)
	for _, p := range bridgeThreads(fs) {
		require.Equal(t, p.ts == used, strings.Contains(p.text, "Now: *ship*."))
	}
}
