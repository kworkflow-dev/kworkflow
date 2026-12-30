package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// Bridge keeps one Slack thread per run and acts on the inbox for the people who reply or
// click in it. Its handlers take events from any transport, which acknowledges each event
// to Slack before it hands it over.
type Bridge struct {
	*apis
	// ServerThreads says that the server keeps the threads. The bridge then hands over what people do in
	// place of polling and answering (TestWhatPeopleDoInSlackIsNotLost), and still takes /kw. Set it
	// before Run.
	ServerThreads bool

	interval time.Duration
	started  time.Time
	statuses *statuses
	// updates changes first messages and answers.
	updates *updates
	// polls ends the wait for the next poll early.
	polls wake
	// gaps wakes findMissed.
	gaps wake
	// incoming are Slack's requests in webhook mode, which Run handles.
	incoming chan delivery
	// lookEvery is how often a bridge in webhook mode has the threads look for missed messages without a reason.
	lookEvery time.Duration
	// retryLook is when a retry of Slack last started a look for missed messages, in Unix seconds.
	retryLook atomic.Int64

	mu sync.Mutex
	// threads are the runs with a thread, by run ID, and runs the run ID of each thread, by
	// channel and thread timestamp.
	threads map[string]*thread
	runs    map[string]string
	// owed are the replies in runs' threads that no post answers yet, by run ID.
	owed map[string][]reply
	// begun are the runs that people here just asked for, by run ID, which the next poll takes up.
	begun map[string]place
	// asks are by thread. Nothing starts where another request did or may have
	// (TestOneThreadKeepsOneRunAfterALostAnswer).
	asks map[string]threadAsk
	// answering counts the clicks on each task that wait on the inbox, by task ID.
	answering map[string]int
	// talks are the conversations with a turn, a task or a note the thread hasn't had yet,
	// by key.
	talks map[string]*talk
	// lines holds the end of each thread's line of messages. It closes when the last message
	// in line is handled.
	lines map[string]chan struct{}
	// asides says, by talkKey, why a reply in a thread that doesn't mention the bot isn't for
	// the agent, or "" when it is. It holds at most maxAsides threads. The bridge reads no
	// thread's first message before slackWait, when Slack last asked it to wait.
	asides    map[string]string
	slackWait time.Time
	// updateWait is the same for changing a message.
	updateWait time.Time
	// unread holds the threads that the bridge reads for missed replies, by channel/ts, and unlisted the
	// agents whose conversations it asks for first. Each has the time to look back to.
	unread   map[string]time.Time
	unlisted map[Agent]time.Time
	// It reads none before rereadWait, after rereadFails rounds in a row that failed.
	rereadWait  time.Time
	rereadFails int
	// dealt holds the messages, as channel/ts, that converse answered, refused or passed on, from an hour
	// before the last connection on.
	dealt map[string]bool

	// Only the follow goroutine uses these. relisted holds the keys of the conversations the
	// bridge took up from the inbox's list since it started, and is nil once it has stopped
	// asking.
	relisted map[string]bool

	// Only the poll goroutine uses these. searched marks the listed runs whose thread the
	// bridge has looked for in Slack's history, and found holds the threads it found and
	// hasn't reused yet, by run ID.
	searched map[string]bool
	found    map[string]place
	// gone are the runs whose place Slack no longer has.
	gone map[string]bool
	// pending are the runs that the bridge reads until they have a thread or need none, and quiet the
	// listed runs that the inbox said get none any more.
	pending map[string]inbox.RunItem
	quiet   map[string]bool
	// tried is when the bridge last read each run that failed during the restart.
	tried map[string]time.Time
	// cutShort marks the readers whose last list left runs out.
	cutShort map[string]bool
}

// apis are Slack and the inbox, with nothing that a restart would miss.
type apis struct {
	slack  *slack.Client
	inbox  *Inbox
	config Config
	logger *slog.Logger
	// known has, for each Slack account that slack.people doesn't name, whether the inbox knows it and when it
	// said so.
	// shortcut: an entry stays for the life of the process, one for each account that did something. Evict
	// old ones if a bridge ever serves more accounts than fit in memory.
	known sync.Map
	// noGrant keeps unasked's log line to one in a process.
	noGrant sync.Once
	// me is the bridge's own bot, once Slack has named it.
	me atomic.Pointer[slack.AuthTestResponse]

	readMu sync.Mutex
	// readWait is when the bridge may read a thread for a workflow or as context again, after Slack asked it to wait.
	readWait time.Time
	// suspended has a *rate.Sometimes for each Slack user who heard refusedNote.
	suspended sync.Map
}

// spot is a thread in Slack, or a channel when ts is "", and the run that a post there is about.
type spot struct{ run, channel, ts string }

// thread is a run's thread. Its fields other than channel, ts, first, after and shared are
// guarded by Bridge.mu.
type thread struct {
	spot
	// first is the timestamp of the first message the bridge posted for the run, and after its
	// place's. shared says that people used the thread before the run began.
	first, after string
	shared       bool
	// called says whether the first message mentions the bot, as reuse last read it. Only the
	// follow goroutine uses it.
	called bool
	// posted holds the keys of what the thread has posted, or is posting.
	posted map[string]bool
	// tasks holds the tasks whose end the thread doesn't show yet, and notes how those of
	// them that ended did, by task ID. A task whose post failed stays in tasks, since Slack
	// may have stored it, as TestClickOnATaskWhosePostErrored shows.
	tasks map[string]*taskPosts
	notes map[string]string
	// rejecters mention who rejected a task from the thread, by task ID.
	rejecters map[string]string
	// answers says that the run has an agent that answers in the thread.
	answers bool
	// answerPosts are the posts that each answer one reply, by timestamp, and changed what people did to
	// their messages, by the message's timestamp.
	answerPosts map[string]*answerPosted
	changed     map[string]change
	// latest is the timestamp of the newest message in the thread that the bridge knows.
	latest string
	// stopper is the Slack ID of who stopped the run from the thread.
	stopper string
	// shown is the first message's threadPost.shown when the bridge posted or found it.
	shown string
	// calls are the tool calls that the first message shows for the agents in atWork, as the inbox
	// gave them at callsRead.
	calls     *engine.ToolCalls
	atWork    string
	callsRead time.Time
	// since is when the thread began to post news. The first message's metadata holds it, so
	// a restarted bridge posts what came while none ran, and an upgraded one nothing from
	// before it.
	since time.Time
	// unsure says that Slack may have stored a post whose call failed.
	unsure bool
	// closed is when the run closed, closeTries counts the failed posts of its end, and
	// misses counts the reads in a row that the reader wasn't allowed or found no run.
	closed             time.Time
	closeTries, misses int
}

// taskPosts is a task as its thread shows it. ts are the messages with its buttons, more than
// one when Slack lost the answer to a post it stored.
type taskPosts struct {
	title string
	// body is the first block, which stays when the task ends.
	body slack.Block
	ts   []string
	// says is the post's, which the note keeps.
	says []string
	// tries counts the failed updates, and ending says that postNote is at work. noted says
	// that a message in the thread has the note, and missed that the last poll didn't list the
	// task or say how it ended.
	tries                 int
	ending, noted, missed bool
}

func (p *taskPosts) at(ts string) {
	if ts != "" && !slices.Contains(p.ts, ts) {
		p.ts = append(p.ts, ts)
	}
}

// New returns a bridge that polls the inbox every interval.
func New(api *slack.Client, ib *Inbox, config Config, interval time.Duration, logger *slog.Logger) *Bridge {
	b := &Bridge{apis: &apis{slack: api, inbox: ib, config: config, logger: logger}, interval: interval, started: time.Now(), statuses: newStatuses(api, interval, logger),
		threads: map[string]*thread{}, runs: map[string]string{}, owed: map[string][]reply{}, answering: map[string]int{},
		talks: map[string]*talk{}, unread: map[string]time.Time{}, unlisted: map[Agent]time.Time{}, dealt: map[string]bool{}, lines: map[string]chan struct{}{}, asides: map[string]string{}, relisted: map[string]bool{}, searched: map[string]bool{}, cutShort: map[string]bool{}, found: map[string]place{}, begun: map[string]place{}, asks: map[string]threadAsk{}, gone: map[string]bool{}, pending: map[string]inbox.RunItem{}, quiet: map[string]bool{}, tried: map[string]time.Time{}, polls: make(wake, 1), gaps: make(wake, 1), incoming: make(chan delivery), lookEvery: time.Hour}
	b.updates = newUpdates(b.update)
	return b
}

func newThread(run, channel, ts string) *thread {
	return &thread{run: run, channel: channel, ts: ts, posted: map[string]bool{}, tasks: map[string]*taskPosts{}, notes: map[string]string{}, rejecters: map[string]string{},
		answerPosts: map[string]*answerPosted{}, changed: map[string]change{}}
}

var loopProgress, _ = metrics.Provider().Meter("kworkflow").Int64Gauge("kw_slack_loop_progress_timestamp_seconds",
	metric.WithDescription("When each of the bridge's loops last finished a round, or one run or conversation of it."))

// The loops of kw_slack_loop_progress_timestamp_seconds.
const (
	runsLoop          = "runs"
	conversationsLoop = "conversations"
)

// progress says that loop doesn't hang. A round can take long while each of its calls times out
// (TestASlowRoundIsNoHang).
func progress(ctx context.Context, loop string) {
	loopProgress.Record(ctx, time.Now().Unix(), loopIs(loop))
}

func loopIs(loop string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("loop", loop))
}

// every calls f every interval, and when w wakes it, until ctx ends.
func (b *Bridge) every(ctx context.Context, w wake, loop string, f func(context.Context)) error {
	tick := time.NewTicker(b.interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w:
		case <-tick.C:
		}
		f(ctx)
		progress(ctx, loop)
	}
}

// maxReads bounds how many runs a poll reads that no list showed.
const maxReads = 20

// forgetAfter is how long the bridge keeps a closed run's thread. Until then the inbox may
// list the run again, even by a clock an hour behind the bridge's, and a run without a
// thread would get a second one, as TestPollForgetsClosedRuns and
// TestPollKeepsAClosedThreadPastTheListWindow show.
const forgetAfter = inbox.ClosedRunsListed + time.Hour

// maxMisses is how many reads in a row a run's thread outlives when the reader can't read
// the run, as TestPollForgetsClosedRuns and TestPollKeepsAThreadThroughAReadMiss show.
const maxMisses = 3

func (b *Bridge) pollOnce(ctx context.Context) {
	ctx, span := start(ctx, "slack poll")
	defer span.End()
	b.mu.Lock()
	for run, at := range b.begun {
		b.find(run, at)
	}
	clear(b.begun)
	b.mu.Unlock()
	b.hearMissed(ctx)
	listed := map[string]bool{}
	var failed []Channel
	for _, ch := range b.config.Channels {
		progress(ctx, runsLoop)
		var list struct {
			Runs      []inbox.RunItem
			Truncated bool
		}
		if err := b.inbox.read(ctx, "/v1/runs", ch, &list); err != nil {
			b.logger.ErrorContext(ctx, "list runs", "reader", ch.Reader.User, "error", err)
			span.AddEvent("list runs failed", trace.WithAttributes(attribute.String("slack.channel", ch.Channel)))
			fail(span, causeOf(err))
			failed = append(failed, ch)
			continue
		}
		if list.Truncated && !b.cutShort[ch.Reader.User] {
			b.logger.WarnContext(ctx, "the inbox listed only some runs, so the bridge misses the others", "reader", ch.Reader.User)
		}
		b.cutShort[ch.Reader.User] = list.Truncated
		if list.Truncated {
			span.AddEvent("runs cut short", trace.WithAttributes(attribute.String("slack.channel", ch.Channel)))
		}
		list.Runs = append(list.Runs, b.offList(ch, list.Runs)...)
		// The bridge opens no thread for a run until it has looked for one in the channel's
		// history, so a restart doesn't open a second thread for a run, as
		// TestPollWaitsForTheScan and TestRestartFindsARunListedLater show.
		var search []inbox.RunItem
		for _, run := range list.Runs {
			b.mu.Lock()
			if at, ok := placeOf(run.Thread); ok && !b.gone[run.ID] && b.owns(ch, run.ID) && at.channel == ch.Channel {
				b.find(run.ID, at)
			}
			_, has := b.threads[run.ID]
			b.mu.Unlock()
			if _, found := b.found[run.ID]; b.owns(ch, run.ID) && !has && !found && !b.searched[run.ID] {
				search = append(search, run)
			}
		}
		var scanErr error
		if len(search) > 0 {
			if scanErr = b.scan(ctx, ch, search); scanErr != nil {
				b.logger.ErrorContext(ctx, "read the channel's history", "channel", ch.Channel, "error", scanErr)
			} else {
				for _, run := range search {
					b.searched[run.ID] = true
				}
			}
		}
		var restarted []inbox.RunItem
		for _, run := range list.Runs {
			if !b.owns(ch, run.ID) {
				continue
			}
			listed[run.ID] = true
			b.mu.Lock()
			t := b.threads[run.ID]
			closed := t != nil && t.posted[closedKey]
			b.mu.Unlock()
			_, found := b.found[run.ID]
			_, waits := b.pending[run.ID]
			if scanErr != nil && t == nil && !found && !b.searched[run.ID] {
				continue
			}
			if closed || b.quiet[run.ID] {
				continue
			}
			// Runs that closed before the bridge started get no thread, so a restart doesn't
			// post a day of finished runs. A run whose thread the scan found gets its end, and one that
			// failed during the restart may have to post it.
			if t == nil && !found && !waits && b.missed(run) && !failedSince(run, b.started) {
				if failedSince(run, time.Now().Add(-restartGap)) {
					restarted = append(restarted, run)
				}
				continue
			}
			_ = b.read(ctx, ch, run, t)
		}
		// The inbox may be restarting too, so the first read that fails leaves the others for the next
		// poll, which starts with the run it tried longest ago (TestFailuresDuringTheRestart).
		slices.SortStableFunc(restarted, func(x, y inbox.RunItem) int { return b.tried[x.ID].Compare(b.tried[y.ID]) })
		for _, run := range restarted {
			b.tried[run.ID] = time.Now()
			if b.read(ctx, ch, run, nil) != nil {
				break
			}
		}
	}
	for run := range b.searched {
		if _, waits := b.pending[run]; !listed[run] && !waits && !slices.ContainsFunc(failed, func(ch Channel) bool { return b.owns(ch, run) }) {
			delete(b.searched, run)
			delete(b.gone, run)
			delete(b.quiet, run)
			delete(b.tried, run)
		}
	}
	// A run no list showed may be past the end of a page, or closed, or gone. A run whose
	// thread a scan found is read too, as TestRestartFindsARunListedLater shows.
	unlisted := map[string]*thread{}
	for run := range b.found {
		if !listed[run] && len(unlisted) < maxReads {
			unlisted[run] = nil
		}
	}
	b.mu.Lock()
	for run, t := range b.threads {
		if !t.posted[closedKey] && !listed[run] && len(unlisted) < maxReads {
			unlisted[run] = t
		}
	}
	b.mu.Unlock()
	for run, t := range unlisted {
		ch, _ := b.config.channel(run)
		_ = b.read(ctx, ch, inbox.RunItem{ID: run}, t)
	}
	// A closed run isn't read again, so its notes are posted here, as
	// TestPollPostsANoteAfterTheRunCloses shows.
	type note struct {
		t    *thread
		task string
	}
	var notes []note
	b.mu.Lock()
	for _, t := range b.threads {
		for task := range t.notes {
			notes = append(notes, note{t, task})
		}
	}
	b.mu.Unlock()
	for _, n := range notes {
		progress(ctx, runsLoop)
		_ = b.postNote(ctx, n.t, n.task)
	}
	b.mu.Lock()
	closed := slices.DeleteFunc(slices.Collect(maps.Values(b.threads)), func(t *thread) bool { return !t.posted[closedKey] })
	b.mu.Unlock()
	for _, t := range closed {
		b.afterClose(ctx, t)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for run, t := range b.threads {
		if t.posted[closedKey] && time.Since(t.closed) > forgetAfter {
			b.forget(ctx, run, t)
		}
	}
}

// offList are ch's pending runs that listed lacks, up to maxReads.
func (b *Bridge) offList(ch Channel, listed []inbox.RunItem) []inbox.RunItem {
	var out []inbox.RunItem
	for id, run := range b.pending {
		if len(out) < maxReads && b.owns(ch, id) && !slices.ContainsFunc(listed, func(r inbox.RunItem) bool { return r.ID == id }) {
			out = append(out, run)
		}
	}
	return out
}

// missed says whether run closed and is from before the bridge started.
func (b *Bridge) missed(run inbox.RunItem) bool {
	return run.Status != engine.ExecutionRunning && !b.startedSince(run.Start)
}

// restartGap is how old a failure from before the bridge started may be for people to still hear of it.
// The bridge can't tell a restart from the first time it ever runs.
const restartGap = 15 * time.Minute

// failedSince says whether run went wrong after at.
func failedSince(run inbox.RunItem, at time.Time) bool {
	closed, err := time.Parse(startLayout, run.Close)
	return err == nil && wentWrongAs(run.Status) && closed.After(at)
}

// loadWait is how long an open run may go without a place before the bridge opens its thread.
const loadWait = time.Minute

// loads says whether run still loads its Workflow, which says its place. One that takes longer than
// loadWait gets a thread (TestARunThatLoadsHasNoPlaceYet).
func loads(item inbox.RunItem, run inbox.RunDetail) bool {
	at, err := time.Parse(startLayout, item.Start)
	return err == nil && run.Close == nil && len(run.Steps) == 0 && time.Since(at) < loadWait
}

// starts says whether item, which the bridge has no thread for, gets one now, and notes in pending or
// quiet that it doesn't. run is what the inbox says of it.
func (b *Bridge) starts(item inbox.RunItem, run inbox.RunDetail) bool {
	_, found := b.found[item.ID]
	switch {
	case found:
		// Someone asked for the run there, or its thread has begun.
		return true
	case run.Place == ir.PlaceNone:
	case loads(item, run):
		return false
	case run.Place == ir.PlaceWhenNeeded && needsPeople(run):
		// Slack may refuse the thread for now.
		b.pending[item.ID] = item
		return true
	case run.Place != ir.PlaceWhenNeeded && !b.missed(item):
		return true
	case run.Close == nil:
		b.pending[item.ID] = item
		return false
	}
	delete(b.pending, item.ID)
	b.quiet[item.ID] = true
	return false
}

// needsPeople says whether run waits for a person, or ended in a way that people must hear of.
func needsPeople(run inbox.RunDetail) bool {
	if run.Close != nil {
		return run.Declined || wentWrongAs(engine.ExecutionStatus(run.Status))
	}
	return !run.Stopping && (len(run.Tasks) > 0 || run.Elsewhere)
}

// read reads item as ch's reader and syncs its thread t, which may be nil. It returns the error of
// the read.
func (b *Bridge) read(ctx context.Context, ch Channel, item inbox.RunItem, t *thread) error {
	defer progress(ctx, runsLoop)
	run := item.ID
	var detail inbox.RunDetail
	err := b.inbox.read(ctx, runPath(run), ch, &detail)
	if err != nil {
		b.logger.ErrorContext(ctx, "read run", "run", run, "error", err)
		span := trace.SpanFromContext(ctx)
		span.AddEvent("read run failed", trace.WithAttributes(attribute.String("kworkflow.run", run)))
		fail(span, causeOf(err))
		if status := statusOf(err); status == http.StatusNotFound || status == http.StatusForbidden {
			if t == nil {
				delete(b.pending, run)
				// A listed run keeps its found thread through a miss, as
				// TestRestartKeepsAFoundThreadThroughAReadMiss shows.
				if !b.searched[run] {
					b.mu.Lock()
					delete(b.runs, ch.Channel+"/"+b.found[run].ts)
					delete(b.owed, run)
					b.mu.Unlock()
					delete(b.found, run)
				}
				return err
			}
			b.mu.Lock()
			if t.misses++; t.misses >= maxMisses {
				b.giveUp(ctx, lostRun, causeOf(err), t.attributes()...)
				b.forget(ctx, run, t)
				// The bridge looks for a listed run's thread again, as
				// TestPollFindsAForgottenThread shows.
				delete(b.searched, run)
				delete(b.gone, run)
			}
			b.mu.Unlock()
		}
		return err
	}
	if t != nil {
		b.mu.Lock()
		t.misses = 0
		b.mu.Unlock()
	} else if !b.starts(item, detail) {
		return nil
	}
	b.sync(ctx, ch.Channel, run, t, detail)
	return nil
}

// forget drops run's thread t, and gives up on what it never posted. The caller holds b.mu.
func (b *Bridge) forget(ctx context.Context, run string, t *thread) {
	for task := range t.notes {
		b.giveUp(ctx, lostNote, "note_not_posted", append(t.attributes(), attribute.String("kworkflow.task", task))...)
	}
	if len(b.owed[run]) > 0 {
		b.giveUp(ctx, lostReply, "reply_not_answered", t.attributes()...)
	}
	delete(b.owed, run)
	delete(b.threads, run)
	if key := t.channel + "/" + t.ts; b.runs[key] == run {
		delete(b.runs, key)
		delete(b.asks, key)
	}
	b.statuses.want(ctx, t, "")
	if b.updates.forget(t) {
		b.giveUp(ctx, staleChecklist, "message_not_updated", t.attributes()...)
	}
}

// owns says whether ch is the channel item that takes run.
func (b *Bridge) owns(ch Channel, run string) bool {
	owner, _ := b.config.channel(run)
	return owner.Namespace == ch.Namespace && owner.Name == ch.Name && owner.Channel == ch.Channel
}

const startLayout = "2006-01-02 15:04:05Z"

func (b *Bridge) startedSince(start string) bool {
	at, err := time.Parse(startLayout, start)
	return err == nil && !at.Before(b.started.Truncate(time.Second))
}

// clockSkew is how far the inbox's clock may run ahead of the bridge's.
const clockSkew = time.Hour

// scan reads ch's history back to the earliest start of runs, and keeps the newest thread
// the bridge opened for each run in runs in b.found. The bridge looks for a run that started
// after it too, since a bridge before a restart may have opened its thread in the
// same second, or by a clock behind the inbox's. A reply in a thread goes to its run from then on
// (TestAReplyBeforeTheThreadIsRead).
func (b *Bridge) scan(ctx context.Context, ch Channel, runs []inbox.RunItem) error {
	var oldest time.Time
	want := map[string]bool{}
	for i, run := range runs {
		want[run.ID] = true
		// A start the bridge can't read is a zero time, which reads the whole history.
		at, _ := time.Parse(startLayout, run.Start)
		if i == 0 || at.Before(oldest) {
			oldest = at
		}
	}
	from := "0"
	if !oldest.IsZero() {
		from = strconv.FormatInt(oldest.Add(-clockSkew).Unix(), 10)
	}
	ctx, span := start(ctx, "slack scan", attribute.String("slack.channel", ch.Channel), attribute.String("slack.oldest", from))
	defer span.End()
	if _, err := b.self(ctx); err != nil {
		fail(span, causeOf(err))
		return err
	}
	found := 0
	for cursor := ""; ; {
		msgs, next, err := b.page(ctx, spot{channel: ch.Channel}, from, cursor)
		if err != nil {
			fail(span, causeOf(err))
			return err
		}
		// Slack lists the newest message first.
		for _, msg := range msgs {
			run, key, _ := b.ours(msg)
			if _, seen := b.found[run]; key == openKey && want[run] && !seen {
				b.mu.Lock()
				b.find(run, place{channel: ch.Channel, ts: msg.Timestamp})
				b.mu.Unlock()
				found++
			}
		}
		if cursor = next; cursor == "" {
			break
		}
	}
	span.SetAttributes(attribute.Int("slack.threads_found", found))
	return nil
}

// find keeps at as the thread to open for run, unless run has one. A reply there goes to run from
// then on. The caller holds b.mu.
func (b *Bridge) find(run string, at place) {
	if b.threads[run] != nil {
		return
	}
	b.found[run] = at
	if key := at.channel + "/" + at.ts; b.runs[key] == "" {
		b.runs[key] = run
		if at.about != "" {
			ask := b.asks[key]
			ask.about = at.about
			b.asks[key] = ask
		}
	}
}

// self is the bridge's own bot.
func (b *apis) self(ctx context.Context) (*slack.AuthTestResponse, error) {
	if me := b.me.Load(); me != nil {
		return me, nil
	}
	me, err := b.slack.AuthTestContext(ctx)
	if err == nil {
		b.me.Store(me)
	}
	return me, err
}

// metaType is the event type of the metadata on each message the bridge posts to a thread.
// The metadata names the run and the message's key in thread.posted.
const metaType = "kworkflow_post"

// openKey is the key of a thread's first message.
const openKey = "open"

func meta(run string, p threadPost) slack.MsgOption {
	payload := map[string]any{"run": run, "key": p.key}
	if p.title != "" {
		payload["title"] = truncate(p.title, maxTitle)
	}
	if p.key == openKey {
		payload["shown"], payload["newsSince"] = p.shown, p.since.Unix()
	}
	if len(p.says) > 0 {
		payload["says"] = p.says
	}
	p.marks.put(payload)
	if len(p.replies) > 0 {
		var ts []string
		for _, r := range p.replies {
			ts = append(ts, r.ts)
		}
		payload["replies"] = ts
	}
	return slack.MsgOptionMetadata(slack.SlackMetadata{EventType: metaType, EventPayload: payload})
}

// ours returns the run, key and task title in msg's metadata, or empty strings when another
// app or a person posted msg, or before self has the bridge's bot.
func (b *apis) ours(msg slack.Message) (run, key, title string) {
	if me := b.me.Load(); me == nil || msg.BotID == "" || msg.BotID != me.BotID || msg.Metadata.EventType != metaType {
		return "", "", ""
	}
	run, _ = msg.Metadata.EventPayload["run"].(string)
	key, _ = msg.Metadata.EventPayload["key"].(string)
	title, _ = msg.Metadata.EventPayload["title"].(string)
	return run, key, title
}

// repliesTo are the replies that msg, a post of the bridge, answers.
func repliesTo(msg slack.Message) []reply {
	answers, _ := msg.Metadata.EventPayload["replies"].([]any)
	var replies []reply
	for _, ts := range answers {
		replies = append(replies, reply{ts: fmt.Sprint(ts)})
	}
	return replies
}

// saidBy are the keys in threadPost.says of msg, a post of the bridge.
func saidBy(msg slack.Message) []string {
	says, _ := msg.Metadata.EventPayload["says"].([]any)
	var out []string
	for _, key := range says {
		out = append(out, fmt.Sprint(key))
	}
	return out
}

// told records what a post in t says. The caller holds Bridge.mu.
func (t *thread) told(says []string) {
	for _, key := range says {
		t.posted[key] = true
	}
}

// errNoMetadata means the bridge can't tell what a thread already has.
var errNoMetadata = errors.New("slack returned the bridge's own message without its metadata, which can mean the app lacks the metadata.message:read scope")

// threadRead is what Slack has of a thread. root is its first message, or nil when Slack no
// longer has it. ours are the messages the bridge posted.
type threadRead struct {
	root      *slack.Message
	all, ours []slack.Message
}

// readThread reads the thread at ts in channel. It returns what it read along with
// errNoMetadata.
func (b *apis) readThread(ctx context.Context, channel, ts string) (read threadRead, err error) {
	me, err := b.self(ctx)
	if err != nil {
		return threadRead{}, err
	}
	var bare error
	for cursor := ""; ; {
		msgs, next, err := b.page(ctx, spot{channel: channel, ts: ts}, "", cursor)
		if err != nil {
			return threadRead{}, err
		}
		read.all = append(read.all, msgs...)
		for _, msg := range msgs {
			// Slack shows a deleted message that has replies as a tombstone.
			if msg.Timestamp == ts && msg.SubType != removed {
				read.root = &msg
			}
			if msg.BotID == "" || msg.BotID != me.BotID {
				continue
			}
			if msg.Metadata.EventType != metaType {
				bare = errNoMetadata
			}
			read.ours = append(read.ours, msg)
		}
		if cursor = next; cursor == "" {
			return read, bare
		}
	}
}

// removed is the subtype of a tombstone.
const removed = "tombstone"

// page is a page of the messages in at: a thread's, oldest first, or a channel's, newest first. next is
// the cursor of the page after it, or "".
func (b *apis) page(ctx context.Context, at spot, oldest, cursor string) (msgs []slack.Message, next string, err error) {
	if at.ts == "" {
		res, err := b.slack.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{ChannelID: at.channel, Oldest: oldest, Cursor: cursor, Limit: 999, IncludeAllMetadata: true})
		if err != nil {
			return nil, "", err
		}
		if res.HasMore {
			next = res.ResponseMetaData.NextCursor
		}
		return res.Messages, next, nil
	}
	msgs, more, next, err := b.slack.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{ChannelID: at.channel, Timestamp: at.ts, Oldest: oldest, Cursor: cursor, Limit: 1000, IncludeAllMetadata: true})
	if !more {
		next = ""
	}
	return msgs, next, err
}

// reuse rebuilds run's thread at ts in channel from the messages the bridge posted in it. It also
// returns every message in the thread.
func (b *Bridge) reuse(ctx context.Context, channel, run, ts string) (*thread, []slack.Message, error) {
	t := newThread(run, channel, ts)
	t.since = b.started
	all, err := b.recall(ctx, t)
	if err != nil {
		return nil, nil, err
	}
	return t, all, nil
}

// certain reads t again after a post that Slack may have stored, and says whether the bridge can post
// in t. It waits for a read that Slack may answer later
// (TestALostAnswerPostsNoNewsTwice).
func (b *Bridge) certain(ctx context.Context, t *thread) bool {
	b.mu.Lock()
	unsure := t.unsure
	t.unsure = false
	b.mu.Unlock()
	if !unsure {
		return true
	}
	if _, err := b.recall(ctx, t); err != nil {
		b.logger.ErrorContext(ctx, "read a thread again", "run", t.run, "channel", t.channel, "error", err)
		if _, limited := errors.AsType[*slack.RateLimitedError](err); limited || mayHaveWorked(err) {
			b.mu.Lock()
			t.unsure = true
			b.mu.Unlock()
			return false
		}
	}
	return true
}

// mayHaveWorked says whether Slack may have done what a call that failed with err asked for.
func mayHaveWorked(err error) bool {
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok {
		return slices.Contains(unsureCodes, e.Err)
	}
	_, limited := errors.AsType[*slack.RateLimitedError](err)
	return !limited && !errors.Is(err, errNoMetadata)
}

// recall takes in the messages that the bridge posted in t and that t doesn't have. It returns every
// message in the thread.
func (b *Bridge) recall(ctx context.Context, t *thread) ([]slack.Message, error) {
	ctx, span := start(ctx, "slack reuse thread", t.attributes()...)
	defer span.End()
	read, err := b.readThread(ctx, t.channel, t.ts)
	if err != nil {
		fail(span, causeOf(err))
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(read.all) > 0 {
		t.latest = max(t.latest, read.all[len(read.all)-1].Timestamp)
	}
	t.called = read.root != nil && calls(*read.root, b.me.Load().UserID)
	byTime := map[string]slack.Message{}
	for _, msg := range read.all {
		byTime[msg.Timestamp] = msg
	}
	had, posts := maps.Clone(t.posted), 0
	var noted []string
	for _, msg := range read.ours {
		r, key, title := b.ours(msg)
		if r != t.run || had[key] {
			continue
		}
		posts++
		t.posted[key] = true
		t.told(saidBy(msg))
		p := threadPost{key: key, title: title, text: msg.Text}
		p.replies = repliesTo(msg)
		for _, r := range p.replies {
			if from, ok := byTime[r.ts]; !ok {
				t.changed[r.ts] = deleted
			} else if from.Edited != nil && !when(from.Edited.Timestamp).Before(when(msg.Timestamp).Truncate(time.Second)) {
				// Slack gives an edit's time in whole seconds.
				t.changed[r.ts] = edited
			}
		}
		b.heard(t, p.replies)
		if p.answersOne() && (title == agentsWords || len(msg.Blocks.BlockSet) > 0) {
			t.answerPosts[msg.Timestamp] = &answerPosted{threadPost: p, blocks: msg.Blocks.BlockSet}
		}
		switch key {
		case stopKey:
			t.stopper = title
		case openKey:
			t.first = msg.Timestamp
			t.shown, _ = msg.Metadata.EventPayload["shown"].(string)
			if at, ok := msg.Metadata.EventPayload["newsSince"].(float64); ok {
				t.since = time.Unix(int64(at), 0)
			}
		}
		if task, ok := strings.CutPrefix(key, "task/"); ok {
			p := t.tasks[task]
			if p == nil {
				p = &taskPosts{title: title, body: titleBlock(title), says: saidBy(msg)}
				t.tasks[task] = p
			}
			p.at(msg.Timestamp)
			// Slack can return blocks of its own making for a post without any.
			if len(msg.Blocks.BlockSet) > 0 && msg.Blocks.BlockSet[0].BlockType() == slack.MBTSection {
				p.body = msg.Blocks.BlockSet[0]
			}
		}
		if task, ok := strings.CutPrefix(key, "answer/"); ok {
			_, note := splitNote(msg.Text)
			if who, ok := strings.CutSuffix(note, rejected); ok && strings.HasPrefix(who, "<@") {
				t.rejecters[task] = who
			}
			t.notes[task], t.posted["task/"+task] = note, true
			noted = append(noted, task)
		}
	}
	// A failed update, a post stored twice, or 0.32.0 leaves a task's buttons beside its note.
	for _, task := range noted {
		if p := t.tasks[task]; p != nil {
			p.noted = true
		} else {
			delete(t.notes, task)
		}
	}
	span.SetAttributes(attribute.Int("slack.posts", posts))
	return read.all, nil
}

const closedKey = "closed"

// maxCloseTries bounds the tries to post a run's end, so a thread Slack refuses is still
// forgotten, as TestPollGivesUpOnTheClosedNote shows.
const maxCloseTries = 10

// open is the thread that run was asked for in or that the scan found, or a new one. It has the
// run's first message. earlier is every message in it before the bridge took it up.
func (b *Bridge) open(ctx context.Context, channel, run string, detail inbox.RunDetail) (t *thread, earlier []slack.Message, err error) {
	at, found := b.found[run]
	t = newThread(run, channel, "")
	t.since = b.started
	if found {
		t, earlier, err = b.reuse(ctx, channel, run, at.ts)
		if gone, _ := errors.AsType[slack.SlackErrorResponse](err); gone.Err == "thread_not_found" || err == nil && len(earlier) == 0 {
			// Whoever asked deleted the message, so the run gets a thread of its own.
			b.gone[run] = true
			delete(b.found, run)
			b.mu.Lock()
			delete(b.runs, at.channel+"/"+at.ts)
			b.mu.Unlock()
			return nil, nil, errors.New("the message that asked for the run is gone")
		}
		if err != nil {
			return nil, nil, fmt.Errorf("reuse thread: %w", err)
		}
		t.after = at.after
		before := 0
		for _, msg := range earlier {
			if byPerson(msg.BotID, msg.User, msg.SubType) && msg.Timestamp <= t.after {
				before++
			}
		}
		t.shared = before > 1
	} else if detail.Place == ir.PlaceWhenNeeded {
		// The thread starts late, so its first news has all that the run did.
		t.since = time.Time{}
	}
	if !t.posted[openKey] {
		first := firstMessage(detail, t.since, "")
		ts, err := b.send(ctx, t, first)
		if err != nil {
			if mayHaveWorked(err) {
				// The next poll looks for the thread first (TestALostAnswerOpensNoSecondThread).
				delete(b.searched, run)
			}
			return nil, nil, err
		}
		t.ts, t.first, t.shown, t.posted[openKey] = cmp.Or(t.ts, ts), ts, first.shown, true
	}
	delete(b.found, run)
	delete(b.pending, run)
	return t, earlier, nil
}

// sync opens the run's thread if t is nil, and posts each change in detail the thread hasn't
// posted. A post that fails is tried again at the next poll, and the run's end up to
// maxCloseTries times.
func (b *Bridge) sync(ctx context.Context, channel, run string, t *thread, detail inbox.RunDetail) {
	fresh := t == nil
	var earlier []slack.Message
	if fresh {
		var err error
		if t, earlier, err = b.open(ctx, channel, run, detail); err != nil {
			b.logger.ErrorContext(ctx, "open thread", "run", run, "channel", channel, "error", err)
			return
		}
	} else if !b.certain(ctx, t) {
		return
	}
	b.mu.Lock()
	b.threads[run] = t
	if key := channel + "/" + t.ts; b.runs[key] == "" {
		b.runs[key] = run
	}
	t.answers = detail.Agent != ""
	over := t.posted[closedKey]
	b.mu.Unlock()
	if fresh && !over {
		b.catchUp(ctx, t, earlier)
	}
	b.revise(ctx, t, detail)
	turns := b.turnsOf(ctx, t, detail)
	var posts []threadPost
	if !over {
		posts = askedElsewhere(detail)
	}
	for _, task := range detail.Tasks {
		blocks := taskBlocks(task)
		if task.DiscussWith != "" {
			blocks = append(blocks, slack.NewContextBlock("", mrkdwn(discussHint(detail, task.DiscussWith))))
		}
		p := taskPost(task, blocks)
		p.says = titleSays(detail, task)
		posts = append(posts, p)
	}
	// answered reads t.closed and t.tasks together, so they change in one b.mu section.
	b.mu.Lock()
	if !detail.Truncated {
		b.decidedElsewhere(ctx, t, detail)
	}
	stopper := t.stopper
	// The run may have been read before the person stopped it (TestAStopAfterTheRunIsRead).
	detail.Stopping = detail.Stopping || stopper != ""
	replies := b.answerable(t, detail, turns)
	waits := len(b.owed[run]) > len(replies)
	var own []reply
	if detail.Close != nil {
		t.closed = *detail.Close
		posts = append(posts, closingPost(detail, t, replies))
	}
	var did []threadPost
	if !over {
		told := maps.Clone(t.posted)
		for _, p := range posts {
			for _, key := range p.says {
				told[key] = true
			}
		}
		did = news(detail, t.since, told)
		posts = append(slices.Clone(did), posts...)
		if t.shared {
			posts = append([]threadPost{linePost("joined", joined)}, posts...)
		}
	}
	if detail.Close == nil {
		replies = slices.DeleteFunc(replies, func(r reply) bool {
			alone := (r.discussed || r.forAgent(detail)) && !detail.Stopping
			if alone {
				own = append(own, r)
			}
			return alone
		})
		where := standing(detail, stopper)
		if now := detail.Current(); now != nil && slices.ContainsFunc(did, func(p threadPost) bool { return slices.Contains(p.says, isOn(now)) }) {
			where = ""
		}
		if p := answerPost(detail, where, stopper, t.posted, replies); p.key != "" {
			posts = append(posts, p)
		}
	}
	b.mu.Unlock()
	status := ""
	if step := detail.Current(); waits {
		status = answering
	} else if step != nil && step.Agents > 0 {
		status = workingOn(named(detail.Descriptions, step.Name))
	}
	b.statuses.want(ctx, t, status)
	_ = b.post(ctx, t, posts)
	for _, r := range own {
		b.answerReply(ctx, t, detail, r)
	}
	b.paceToolCalls(t, detail)
	b.updates.want(ctx, t, t.first, firstMessage(detail, t.since, b.askedAt(t, detail)))
}

// toolCallsEvery is how often new tool calls may change a run's first message.
const toolCallsEvery = time.Minute

// paceToolCalls gives run the tool calls that t shows, while they are of the same agents and less than
// toolCallsEvery old, or twice that when run has none, as after a failed read. A lower count
// shows at once (TestToolCallsChangeTheFirstMessageOnceAMinute).
func (b *Bridge) paceToolCalls(t *thread, run inbox.RunDetail) {
	step := run.Current()
	if step == nil {
		return
	}
	atWork, now := fmt.Sprint(step.Visit(), " ", step.Agents), b.updates.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	if atWork == t.atWork && t.calls != nil && t.calls.Count > 0 {
		keep := toolCallsEvery
		if step.ToolCalls == nil {
			keep *= 2
		} else if step.ToolCalls.Count < t.calls.Count {
			keep = 0
		}
		if now.Sub(t.callsRead) < keep {
			step.ToolCalls = t.calls
			return
		}
	}
	t.atWork, t.calls, t.callsRead = atWork, step.ToolCalls, now
}

// askedAt is the link to the post in t with the first of run's open tasks that it has, or "" when
// it has none or run is stopping.
func (b *Bridge) askedAt(t *thread, run inbox.RunDetail) string {
	if b.me.Load() == nil || run.Stopping {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, task := range run.Tasks {
		if p := t.tasks[task.ID]; p != nil && len(p.ts) > 0 {
			return b.permalink(t.channel, t.ts, p.ts[0])
		}
	}
	return ""
}

// permalink is the link to the message at ts in a thread, once b.me is known.
func (b *apis) permalink(channel, thread, ts string) string {
	return fmt.Sprintf("%sarchives/%s/p%s?thread_ts=%s&cid=%s", b.me.Load().URL, channel, strings.ReplaceAll(ts, ".", ""), thread, channel)
}

func bold(text string) string { return "*" + escape(text) + "*" }

func hasTask(run inbox.RunDetail, id string) bool {
	return slices.ContainsFunc(run.Tasks, func(item inbox.TaskItem) bool { return item.ID == id })
}

// ending is the line that says how a closed run ended. rejecters and stopper are the thread's.
func ending(run inbox.RunDetail, rejecters map[string]string, stopper string) string {
	step, who, outcome := run.FailedStep, "", ""
	switch {
	case run.Declined && len(run.Decisions) > 0:
		last := run.Decisions[len(run.Decisions)-1]
		step, who, outcome = last.Step, rejecters[last.Task], last.Outcome
	case run.FailureType == engine.ErrRejected:
		outcome = engine.OutcomeRejected
		var people []string
		for task, person := range rejecters {
			if failedAt(run, task) {
				people = append(people, person)
			}
		}
		if len(people) == 1 {
			who = people[0]
		}
	case run.FailureType == engine.ErrHumanDeadline:
		outcome = engine.OutcomeTimedOut
	}
	name := bold(named(run.Descriptions, step))
	switch {
	case outcome == engine.OutcomeTimedOut:
		return fmt.Sprintf("Nobody answered %s in time, so I've stopped.", name)
	case outcome == engine.OutcomeRejected && who != "":
		return fmt.Sprintf("%s said no to %s, so I've stopped.", who, name)
	case outcome == engine.OutcomeRejected:
		return fmt.Sprintf("The answer to %s was no, so I've stopped.", name)
	case run.Declined:
		return "This wasn't approved, so I've stopped."
	case engine.ExecutionStatus(run.Status) == statusCanceled && stopper != "":
		return fmt.Sprintf("I've stopped, as <@%s> asked.", stopper)
	case run.Status != statusFailed:
		return cmp.Or(endings[engine.ExecutionStatus(run.Status)], "I've stopped.")
	}
	const details = "The run ID at the top has the details."
	if run.FailureType == engine.ErrMaxVisits {
		return fmt.Sprintf("I've tried %s as many times as I'm allowed, so I've stopped. %s", name, details)
	}
	what := "I couldn't finish"
	if step != "" {
		what += " " + name
	}
	return fmt.Sprintf("%s: %s. I've stopped. %s", what, cmp.Or(failureReasons[run.FailureType], unknownFailure), details)
}

// failedAt says whether the step that failed run opened task. It is false for a forEach item's
// task, because the run doesn't say which item failed it, as TestAFailedItemNamesNobody shows.
func failedAt(run inbox.RunDetail, task string) bool {
	return run.FailedStep != "" && strings.HasPrefix(task, run.ID+"/s/"+run.FailedStep+"/")
}

// noPreviews keeps Slack from fetching a URL in a post's text or blocks to show a preview.
// An agent can put data in the URL.
var noPreviews = slack.MsgOptionCompose(slack.MsgOptionDisableLinkUnfurl(), slack.MsgOptionDisableMediaUnfurl())

// mrkdwn is text for a block. Slack doesn't look in it for names such as @channel.
func mrkdwn(text string) *slack.TextBlockObject {
	return slack.NewTextBlockObject(slack.MarkdownType, text, false, true)
}

// threadPost is a message for a thread, under its key in thread.posted. A task's has its
// title. blocks show in place of text, and plain when Slack refuses those. alone is the text to
// show without blocks, when it differs from text. asTyped says that Slack formats nothing in the
// text. replies are those it answers. shown is a digest of a post that changes. The first message's
// metadata holds it, so a restarted bridge knows whether Slack has the latest one. since is its
// thread's. says holds what the post tells of the run besides its key, so that no later post tells it
// again.
type threadPost struct {
	key, text     string
	alone         string
	asTyped       bool
	title         string
	blocks, plain []slack.Block
	replies       []reply
	shown         string
	since         time.Time
	says          []string
	// needsBlocks is for a post that is no use without its buttons.
	needsBlocks bool
	// marks go into the metadata of a chat.Post's message.
	marks *marks
}

func linePost(key, text string) threadPost { return threadPost{key: key, text: text} }

const answerInInbox = "Answer this in the inbox."

func taskPost(task inbox.TaskItem, blocks []slack.Block) threadPost {
	title := cmp.Or(task.Title, task.Step)
	return threadPost{key: "task/" + task.ID, text: escape(task.Title), alone: escape(truncate(title, maxText)) + "\n" + answerInInbox, title: title, asTyped: true, blocks: blocks}
}

// options are p for Slack, with blocks or with its text alone.
func (p threadPost) options(blocks []slack.Block) []slack.MsgOption {
	text := p.text
	if len(blocks) == 0 {
		text = cmp.Or(p.alone, text)
	}
	opts := []slack.MsgOption{slack.MsgOptionText(text, false)}
	if len(blocks) > 0 {
		opts = append(opts, slack.MsgOptionBlocks(blocks...))
	}
	if p.asTyped {
		opts = append(opts, slack.MsgOptionDisableMarkdown())
	}
	return opts
}

// show makes call with p's blocks. When Slack refuses what they hold, it makes call with the plain
// ones, and then with none, as TestARunWhoseBlocksSlackRefuses and TestAnAnswerWithoutBlocks
// show. It leaves any other error to the next try, because text alone wouldn't help, or because Slack
// may have stored the post and would show it twice (TestOtherRefusalsKeepTheBlocks,
// TestAReplyKeepsItsBlocks). It returns the blocks that Slack took.
func (b *apis) show(ctx context.Context, at spot, p threadPost, call func(blocks []slack.Block) error) (blocks []slack.Block, err error) {
	forms := slices.DeleteFunc([][]slack.Block{p.blocks, p.plain}, func(blocks []slack.Block) bool { return len(blocks) == 0 })
	var refusal error
	if !p.needsBlocks {
		forms = append(forms, nil)
	}
	for _, blocks = range forms {
		if err = call(blocks); !refusesContent(err) {
			break
		}
		refusal = err
	}
	if err == nil && refusal != nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.plain_text", causeOf(refusal)))
		b.logger.WarnContext(ctx, "post without formatting", "run", at.run, "channel", at.channel, "thread", at.ts, "key", p.key, "error", refusal)
	}
	return blocks, err
}

// send posts p in t's thread, or in t's channel when t has no thread yet, and returns its
// timestamp.
func (b *Bridge) send(ctx context.Context, t *thread, p threadPost) (ts string, err error) {
	blocks, err := b.show(ctx, t.spot, p, func(blocks []slack.Block) (err error) {
		ts, err = b.sendAs(ctx, t, p, blocks)
		return err
	})
	if err == nil && len(p.blocks) > 0 {
		b.keep(t, ts, p, blocks)
	}
	return ts, err
}

// unsureCodes are Slack's errors that leave open whether it did what a call asked for.
var unsureCodes = []string{"internal_error", "fatal_error", "service_unavailable"}

// contentRefusals are Slack's errors about what a message holds. blocks.validate, which checks blocks
// without posting them, answers invalid_arguments when it can't read them.
var contentRefusals = []string{"invalid_blocks", "invalid_blocks_format", "msg_blocks_too_long", "msg_too_long", "block_mismatch", "invalid_arguments"}

func refusesContent(err error) bool {
	e, ok := errors.AsType[slack.SlackErrorResponse](err)
	return ok && slices.Contains(contentRefusals, e.Err)
}

func (b *Bridge) sendAs(ctx context.Context, t *thread, p threadPost, blocks []slack.Block) (string, error) {
	ts, err := b.apis.sendAs(ctx, t.spot, p, blocks)
	b.statuses.posted(ctx, t)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err != nil {
		t.unsure = t.unsure || mayHaveWorked(err)
		return "", err
	}
	t.latest = max(t.latest, ts)
	return ts, nil
}

// sendAs posts p at at with blocks, and returns the message's timestamp.
func (b *apis) sendAs(ctx context.Context, at spot, p threadPost, blocks []slack.Block) (string, error) {
	ctx, span := start(ctx, "slack post", append(at.attributes(), attribute.String("slack.post", p.key))...)
	defer span.End()
	if kind, task, _ := strings.Cut(p.key, "/"); kind == "task" || kind == "answer" {
		span.SetAttributes(attribute.String("kworkflow.task", task))
	}
	if len(p.says) > 0 {
		span.SetAttributes(attribute.StringSlice("slack.says", p.says))
	}
	opts := append(p.options(blocks), meta(at.run, p), noPreviews)
	if at.ts != "" {
		opts = append(opts, slack.MsgOptionTS(at.ts))
	}
	_, ts, err := b.slack.PostMessageContext(ctx, at.channel, opts...)
	if err = called(span, err); err != nil {
		return "", err
	}
	span.SetAttributes(attribute.String("slack.message", ts), attribute.String("slack.thread", cmp.Or(at.ts, ts)))
	return ts, nil
}

// post posts each of posts that t hasn't posted, and returns the errors of those that failed.
func (b *Bridge) post(ctx context.Context, t *thread, posts []threadPost) error {
	var failed error
	limited := false
	for _, p := range posts {
		if limited && p.key != closedKey {
			// The next poll posts the rest in order (TestALimitedPostKeepsTheOrder).
			continue
		}
		task, isTask := strings.CutPrefix(p.key, "task/")
		// A person can click a task as soon as Slack has it, before the post returns, so the
		// thread holds it first, as TestModelClickBeforeTheTaskIsRecorded shows. The inbox
		// lists a decided task until its HumanTask closes. So the thread doesn't post a task
		// again while a click on it waits or once it has a note, as
		// TestNoTaskPostAfterItsDecision shows.
		b.mu.Lock()
		if p.key == closedKey && failed != nil && t.closeTries < maxCloseTries-1 {
			// Nothing posts after the end, so it waits for the line Slack refused
			// (TestTheEndWaitsForARefusedLine).
			t.closeTries++
			b.mu.Unlock()
			continue
		}
		_, noted := t.notes[task]
		skip := t.posted[p.key] || isTask && (noted || t.posted["answer/"+task] || b.answering[task] > 0)
		if !skip {
			t.posted[p.key] = true
			if isTask && t.tasks[task] == nil {
				t.tasks[task] = &taskPosts{title: p.title, body: p.blocks[0], says: p.says}
			}
		}
		shown := t.tasks[task]
		b.mu.Unlock()
		if skip {
			continue
		}
		ts, err := b.send(ctx, t, p)
		if err == nil {
			b.mu.Lock()
			if isTask {
				shown.at(ts)
			}
			t.told(p.says)
			b.heard(t, p.replies)
			countAnswers(ctx, p.replies)
			b.mu.Unlock()
			continue
		}
		failed = errors.Join(failed, err)
		_, limited = errors.AsType[*slack.RateLimitedError](err)
		b.logger.ErrorContext(ctx, "post to thread", "run", t.run, "key", p.key, "error", err)
		b.mu.Lock()
		delete(t.posted, p.key)
		if p.key == closedKey {
			t.closeTries++
			if t.closeTries >= maxCloseTries {
				t.posted[closedKey] = true
				b.giveUp(ctx, lostEnd, causeOf(err), append(t.attributes(), attribute.String("slack.post", closedKey))...)
			}
		}
		b.mu.Unlock()
	}
	return failed
}

// decidedElsewhere notes how each task the thread posted ended, when run no longer lists it
// and no click in the thread noted it, as TestTaskDecidedInTheInbox shows. A task a click is
// still answering waits for the next poll, or for answered when the run closed. The inbox
// reads the run before its tasks, so a poll can miss a task before the run says how it ended.
// Such a task waits for one more poll, and for as long as run.Closing has it, as
// TestADecisionAPollLate shows. The caller holds b.mu.
func (b *Bridge) decidedElsewhere(ctx context.Context, t *thread, run inbox.RunDetail) {
	for task, p := range t.tasks {
		missed := p.missed
		p.missed = false
		if b.answering[task] > 0 || hasTask(run, task) {
			continue
		}
		text := howItEnded(task, run)
		if text == noLongerOpen && (!missed || slices.Contains(run.Closing, task)) {
			p.missed = true
			continue
		}
		b.taskGone(ctx, t, task, text)
	}
}

// The notes on a task that ended in a way the bridge can't tell.
const (
	noLongerOpen = "This can't be answered here any more. It may have been answered in the inbox."
	endedWithRun = "This is over, so it can't be answered any more."
)

// howItEnded is the note on a task that run says is over.
func howItEnded(task string, run inbox.RunDetail) string {
	if i := slices.IndexFunc(run.Decisions, func(d engine.TaskDecision) bool { return d.Task == task }); i >= 0 {
		d := run.Decisions[i]
		switch d.Outcome {
		case engine.OutcomeTimedOut:
			return "Nobody answered in time."
		case engine.OutcomeReplied:
			return "A message sent this back to the agent."
		}
		verb := "Rejected"
		if d.Outcome == engine.OutcomeApproved {
			verb = "Approved"
		}
		if !d.Bridged {
			verb += " in the inbox"
		}
		return verb + "."
	}
	if run.Close != nil {
		return endedWithRun
	}
	return noLongerOpen
}

// taskGone notes how task ended, unless a note waits. Nobody saw a task that Slack never took
// (TestATaskSlackNeverTook). The caller holds b.mu.
func (b *Bridge) taskGone(ctx context.Context, t *thread, task, text string) {
	if t.notes[task] != "" {
		return
	}
	t.notes[task] = text
	if !t.posted["task/"+task] {
		b.giveUp(ctx, lostQuestion, "task_not_posted", append(t.attributes(), attribute.String("kworkflow.task", task))...)
	}
}

// splitNote splits the text of a post that says how a task ended into the task's title and the note.
func splitNote(text string) (title, note string) {
	if title, note, ok := strings.Cut(text, "\n"); ok {
		return title, note
	}
	return "", text
}

// firstLine is text's first line, cut to 80 characters.
func firstLine(text string) string {
	line, _, more := strings.Cut(text, "\n")
	if r := []rune(line); len(r) > 80 {
		line, more = string(r[:80]), true
	}
	if more {
		line = strings.TrimSpace(line) + "…"
	}
	return line
}

// maxUpdates is how many times the bridge tries to change a task's messages before it posts
// the note as a message of its own. A 429 doesn't count.
const maxUpdates = 3

// postNote puts the note on task in place of its buttons, or in a message of its own when
// Slack doesn't take that. It keeps the note to try again when both fail, as
// TestFailedNoteIsPostedLater, TestAnUpdateSlackRefuses and TestConcurrentClicksPostOneNote
// show. It returns no error for a 429 on a change, because an agent's replies don't wait for
// it, as TestALimitedChangeHoldsUpNoReply shows.
func (b *Bridge) postNote(ctx context.Context, t *thread, task string) error {
	key := "answer/" + task
	b.mu.Lock()
	text, p := t.notes[task], t.tasks[task]
	if text == "" || p == nil || p.ending {
		b.mu.Unlock()
		return nil
	}
	p.ending, t.posted[key] = true, true
	at, tries, noted, limited := slices.Clone(p.ts), p.tries, p.noted, false
	b.mu.Unlock()
	full := escape(firstLine(strings.TrimLeft(p.title, "# \n"))) + "\n" + text
	note := styledPost(key, full, p.body, slack.NewContextBlock("", mrkdwn(text)))
	note.title, note.says = p.title, p.says
	var err error
	if len(at) > 0 && tries < maxUpdates {
		for _, ts := range at {
			refused := b.update(ctx, t, ts, note)
			noted = noted || refused == nil
			err = errors.Join(err, refused)
		}
		if _, limited = errors.AsType[*slack.RateLimitedError](err); err != nil && !limited {
			tries++
		}
	}
	if len(at) == 0 || tries >= maxUpdates {
		if noted {
			b.giveUp(ctx, staleButtons, "task_not_updated", append(t.attributes(), attribute.String("kworkflow.task", task))...)
			err = nil
		} else {
			note.blocks = nil
			_, err = b.send(ctx, t, note)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	p.ending, p.tries, p.noted = false, tries, noted
	if err != nil {
		if !noted {
			delete(t.posted, key)
		}
		b.logger.ErrorContext(ctx, "post a decision", "channel", t.channel, "task", task, "error", err)
		if limited {
			return nil
		}
		return err
	}
	delete(t.notes, task)
	delete(t.tasks, task)
	return nil
}

// update changes the bridge's message at ts in t to p. Slack takes the blocks off a message that
// changes to text alone.
func (b *Bridge) update(ctx context.Context, t *thread, ts string, p threadPost) error {
	b.mu.Lock()
	wait := time.Until(b.updateWait)
	b.mu.Unlock()
	if wait > 0 {
		return &slack.RateLimitedError{RetryAfter: wait}
	}
	_, err := b.show(ctx, t.spot, p, func(blocks []slack.Block) error { return b.updateAs(ctx, t.spot, ts, p, blocks) })
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		b.mu.Lock()
		b.updateWait = time.Now().Add(limited.RetryAfter)
		b.mu.Unlock()
	}
	if err != nil {
		b.logger.WarnContext(ctx, "change a message", "run", t.run, "channel", t.channel, "thread", t.ts, "key", p.key, "error", err)
	}
	return err
}

func (b *apis) updateAs(ctx context.Context, at spot, ts string, p threadPost, blocks []slack.Block) error {
	ctx, span := start(ctx, "slack update", append(at.attributes(), attribute.String("slack.post", p.key), attribute.String("slack.message", ts))...)
	defer span.End()
	if task, ok := strings.CutPrefix(p.key, "answer/"); ok {
		span.SetAttributes(attribute.String("kworkflow.task", task))
	}
	// Without parse, an update makes links of the names in the text, which a post doesn't.
	opts := append(p.options(blocks), meta(at.run, p), slack.MsgOptionParse(false))
	_, _, _, err := b.slack.UpdateMessageContext(ctx, at.channel, ts, opts...) //nolint:dogsled // slack-go returns three values the bridge knows
	return called(span, err)
}

// answer is a /v1/tasks/respond body. Each button carries one as its value.
type answer struct {
	ID       string     `json:"id"`
	Approved bool       `json:"approved"`
	Answers  [][]string `json:"answers,omitempty"`
}

// answerAction starts the action ID of a button that answers a task.
const answerAction = "answer-"

// maxButtons is Block Kit's limit on elements in an actions block, and maxValue its limit
// on a button's value.
const (
	maxButtons = 25
	maxValue   = 2000
	maxText    = 3000
	maxLabel   = 75
	// maxTitle bounds the task title the metadata keeps for the note that says the task is
	// no longer open.
	maxTitle = 200
)

// titleBlock is a task's first block when Slack returns its message without blocks.
func titleBlock(title string) slack.Block {
	return slack.NewSectionBlock(mrkdwn(bold(title)), nil, nil)
}

// taskBlocks shows a task with a button for each answer it takes from one click: Approve
// and Reject, or one question's choices. Any other task says to answer in the inbox, and so
// does one that Slack can't show in full, because nobody should approve what they can't see.
func taskBlocks(task inbox.TaskItem) []slack.Block {
	lines := []string{bold(cmp.Or(task.Title, task.Step))}
	for _, q := range task.Questions {
		lines = append(lines, escape(q.Question))
	}
	for _, tool := range task.Tools {
		args, _ := json.Marshal(tool.Args)
		// A backtick would end the code span, and the rest would show as the bridge's own words.
		lines = append(lines, fmt.Sprintf("Tool `%s` with `%s`", escape(strings.ReplaceAll(tool.Name, "`", "'")), escape(strings.ReplaceAll(string(args), "`", `\u0060`))))
	}
	text := strings.Join(lines, "\n")
	whole := utf8.RuneCountInString(text) <= maxText
	var answers []answer
	var labels []string
	switch {
	case task.Kind == engine.KindApproval || task.Kind == engine.KindToolApproval:
		answers, labels = []answer{{ID: task.ID, Approved: true}, {ID: task.ID}}, []string{"Approve", "Reject"}
	case len(task.Questions) == 1 && !task.Questions[0].Multiple && len(task.Questions[0].Choices) <= maxButtons && !slices.Contains(task.Questions[0].Choices, ""):
		for _, choice := range task.Questions[0].Choices {
			answers, labels = append(answers, answer{ID: task.ID, Approved: true, Answers: [][]string{{choice}}}), append(labels, choice)
		}
	}
	var buttons []slack.BlockElement
	for i, a := range answers {
		value, _ := json.Marshal(a)
		whole = whole && utf8.RuneCountInString(labels[i]) <= maxLabel
		if !whole || len(value) > maxValue {
			buttons = nil
			break
		}
		button := slack.NewButtonBlockElement(fmt.Sprint(answerAction, i), string(value), plainText(labels[i]))
		if i == 0 && len(task.Questions) == 0 {
			button.Style = slack.StylePrimary
		}
		buttons = append(buttons, button)
	}
	blocks := []slack.Block{slack.NewSectionBlock(mrkdwn(truncate(text, maxText)), nil, nil)}
	if len(buttons) == 0 {
		where := answerInInbox
		if !whole {
			where = "Slack can't show all of this. Read the rest in the inbox, and answer it there."
		}
		return append(blocks, slack.NewContextBlock("", plainText(where)))
	}
	return append(blocks, slack.NewActionBlock("task", buttons...))
}

// HandleEvent takes a reply in a run's thread to the run, and any other message meant for
// an agent to its conversation, as the person who wrote it.
func (b *Bridge) HandleEvent(ctx context.Context, event slackevents.EventsAPIEvent) {
	b.takeEvent(ctx, event)()
}

// takeEvent puts event in its thread's line and returns what handles it once the messages
// before it are done. So a retry of one message can't let a later one pass it, as
// TestMessagesInAThreadKeepTheirOrder shows. Each call a message makes has a time limit, so
// the line moves on.
func (b *Bridge) takeEvent(ctx context.Context, event slackevents.EventsAPIEvent) func() {
	ctx, span := start(ctx, "slack event")
	msg, ok := event.InnerEvent.Data.(*slackevents.MessageEvent)
	if !ok {
		conclude(ctx, ignored, "not_a_message")
		span.End()
		return func() {}
	}
	ts := threadOf(msg)
	span.SetAttributes(append(inThread(msg.Channel, ts), attribute.String("slack.message", msg.TimeStamp))...)
	enter, leave := b.line(msg.Channel + "/" + ts)
	return func() {
		defer span.End()
		defer leave()
		enter(ctx)
		b.handleMessage(ctx, event.TeamID, msg, func(context bool) (threadRead, error) {
			if context {
				all, err := b.readAround(ctx, msg.Channel, ts)
				return threadRead{all: all}, err
			}
			return b.readThread(ctx, msg.Channel, ts)
		})
	}
}

// line takes the next place in a thread's line. enter waits for those before it, and leave lets
// the next one in.
func (b *Bridge) line(key string) (enter func(context.Context), leave func()) {
	b.mu.Lock()
	before := b.lines[key]
	leave = b.join(key)
	b.mu.Unlock()
	enter = func(ctx context.Context) {
		if before != nil {
			_, wait := start(ctx, "slack wait")
			<-before
			wait.End()
		}
	}
	return enter, leave
}

// join takes the place at the end of a thread's line, and returns what leaves it. The caller holds b.mu.
func (b *Bridge) join(key string) (leave func()) {
	done := make(chan struct{})
	b.lines[key] = done
	return func() {
		b.mu.Lock()
		if b.lines[key] == done {
			delete(b.lines, key)
		}
		b.mu.Unlock()
		close(done)
	}
}

// threadOf is the timestamp of the first message in msg's thread. An edit is in the thread of
// the message it changes, and so is a deletion.
func threadOf(msg *slackevents.MessageEvent) string {
	switch msg.SubType {
	case slack.MsgSubTypeMessageChanged:
		return cmp.Or(msg.Message.ThreadTimestamp, msg.Message.Timestamp)
	case slack.MsgSubTypeMessageDeleted:
		if msg.PreviousMessage != nil {
			return cmp.Or(msg.PreviousMessage.ThreadTimestamp, msg.DeletedTimeStamp)
		}
		return msg.DeletedTimeStamp
	}
	return cmp.Or(msg.ThreadTimeStamp, msg.TimeStamp)
}

// byPerson says whether a person wrote a message with these fields. A reply also sent to the
// channel, or one with a file, is still a reply. Other subtypes are edits, deletions and
// messages from bots.
func byPerson(botID, user, subtype string) bool {
	return botID == "" && user != "" && slices.Contains([]string{"", slack.MsgSubTypeThreadBroadcast, slack.MsgSubTypeFileShare}, subtype)
}

// handleMessage acts on msg. readThread reads its thread, and context says that it is only for context.
func (b *Bridge) handleMessage(ctx context.Context, team string, msg *slackevents.MessageEvent, readThread func(context bool) (threadRead, error)) {
	if !byPerson(msg.BotID, msg.User, msg.SubType) {
		b.reconsider(ctx, msg)
		conclude(ctx, ignored, "not_a_persons_message")
		return
	}
	b.mu.Lock()
	run := b.runs[msg.Channel+"/"+msg.ThreadTimeStamp]
	if t := b.threads[run]; t != nil {
		t.latest = max(t.latest, msg.TimeStamp)
	}
	b.mu.Unlock()
	if run == "" {
		b.converse(ctx, team, msg, readThread)
		return
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", run))
	// A Slack Connect user's own workspace is user_team.
	person, ok := b.who(ctx, cmp.Or(msg.UserTeam, team), msg.User)
	if !b.firstHeard(msg.Channel+"/"+msg.ThreadTimeStamp, msg.Channel+"/"+msg.TimeStamp) {
		conclude(ctx, ignored, "already_heard")
		return
	}
	if !ok {
		conclude(ctx, unmapped, "")
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, runUnmapped)
		return
	}
	b.hear(ctx, run, msg.Channel, msg.ThreadTimeStamp, reply{ts: msg.TimeStamp, user: msg.User}, *msg.Message, person, func() ([]slack.Message, error) {
		read, err := readThread(true)
		return read.all, err
	})
}

// answerUnconfirmed tells a person the inbox failed before it said whether it took their answer.
const answerUnconfirmed = "I don't know whether your answer went through. You can answer the same way again. It counts once."

// rejected ends the note on a task that a person rejected from the thread.
const rejected = " rejected."

const runUnmapped = "I can't match your Slack account to a kworkflow user, so I can't act for you. Ask an operator for a Person record with your Slack account."

// whoami says whom the inbox takes the Slack user of team for, from an answer that it gives now.
func (b *Bridge) whoami(ctx context.Context, team, user string) (string, error) {
	person, _ := b.config.person(team, user)
	who, err := b.inbox.ask(ctx, person)
	from := map[string]string{inbox.SourceRecord: "your Person record", inbox.SourceBridge: "my settings, because no Person record lists your Slack account"}[who.Source]
	switch {
	case err == nil && from != "":
		said := "You are in no group."
		if len(who.Groups) > 0 {
			said = "You are in these groups: " + strings.Join(who.Groups, ", ") + "."
		}
		var accounts []string
		for _, system := range slices.Sorted(maps.Keys(who.Accounts)) {
			label := cmp.Or(map[string]string{engine.GitHubIDAccount: "GitHub user ID", service: "Slack"}[system], system)
			accounts = append(accounts, label+" "+who.Accounts[system])
		}
		if len(accounts) > 0 {
			said += " Your accounts: " + strings.Join(accounts, ", ") + "."
		}
		return fmt.Sprintf("You are *%s* in kworkflow. %s I know this from %s.", escape(who.User), escape(said), from), nil
	case reasonOf(err) == inbox.NoRecord:
		return fmt.Sprintf("I don't know you yet. Ask an operator for a Person record with your Slack account, `%s/%s`.", team, user), err
	case reasonOf(err) == inbox.PersonRefused:
		return "I can't act for you right now. Ask an operator to check your kworkflow account.", err
	case accountNote(err) != "":
		return accountNote(err), err
	case noAnswer(err):
		return "I can't tell right now, because kworkflow doesn't answer me. Try again in a minute.", err
	case err == nil:
		return "I can't tell what kworkflow knows about you. Ask an operator whether the server is as new as I am.", nil
	}
	return "I'm not allowed to look you up. Ask an operator to check my access to kworkflow.", err
}

// clickedAt is where the button of cb is: its message, and the thread of that.
func clickedAt(cb slack.InteractionCallback) (message, channel, thread string) {
	message = cmp.Or(cb.Container.MessageTs, cb.Message.Timestamp)
	return message, cmp.Or(cb.Container.ChannelID, cb.Channel.ID), cmp.Or(cb.Container.ThreadTs, cb.Message.ThreadTimestamp, message)
}

// HandleInteraction answers a task from a click on one of its buttons, as the person who
// clicked.
func (b *Bridge) HandleInteraction(ctx context.Context, cb slack.InteractionCallback) {
	message, channel, thread := clickedAt(cb)
	ctx, span := start(ctx, "slack interaction", append(inThread(channel, thread), attribute.String("slack.message", message))...)
	defer span.End()
	if cb.Type != slack.InteractionTypeBlockActions || len(cb.ActionCallback.BlockActions) == 0 {
		conclude(ctx, ignored, "not_a_button")
		return
	}
	b.mu.Lock()
	run := b.runs[channel+"/"+thread]
	b.mu.Unlock()
	if run != "" {
		span.SetAttributes(attribute.String("kworkflow.run", run))
	}
	button := cb.ActionCallback.BlockActions[0]
	// Slack opens the page itself and tells the bridge.
	if strings.HasPrefix(button.ActionID, linkKey) {
		conclude(ctx, ignored, "opened_a_link")
		return
	}
	var a answer
	invalid := json.Unmarshal([]byte(button.Value), &a)
	if a.ID != "" {
		span.SetAttributes(attribute.String("kworkflow.task", a.ID))
	}
	// A Slack Connect user's own workspace is user.team_id.
	person, ok := b.who(ctx, cmp.Or(cb.User.TeamID, cb.Team.ID), cb.User.ID)
	if !ok {
		conclude(ctx, unmapped, "")
		b.tell(ctx, channel, thread, cb.User.ID, runUnmapped)
		return
	}
	if button.ActionID == stopKey {
		span.SetAttributes(attribute.String("kworkflow.run", button.Value))
		b.stopClicked(ctx, button.Value, channel, thread, cb.User.ID, person)
		return
	}
	if button.ActionID == startAction || button.ActionID == cancelAction {
		b.cardClicked(ctx, button, channel, thread, message, cb.User.ID, person)
		return
	}
	if invalid != nil || a.ID == "" {
		conclude(ctx, ignored, "no_answer_in_button")
		b.logger.WarnContext(ctx, "a button with no answer", "user", cb.User.ID, "error", invalid)
		return
	}
	// A poll while the inbox answers doesn't call the task decided elsewhere, as
	// TestTaskDecidedInTheInbox shows.
	b.mu.Lock()
	b.answering[a.ID]++
	b.mu.Unlock()
	decision, ok := b.respond(ctx, spot{channel: channel, ts: thread}, cb.User.ID, person, a)
	if !ok {
		b.mu.Lock()
		b.answered(ctx, a.ID)
		b.mu.Unlock()
		return
	}
	verb := rejected
	switch {
	case len(decision.Answers) > 0:
		var picked []string
		for _, values := range decision.Answers {
			picked = append(picked, strings.Join(values, ", "))
		}
		verb = " answered " + escape(strings.Join(picked, "; ")) + "."
	case decision.Approved:
		verb = " approved."
	}
	who := "<@" + cb.User.ID + ">"
	note := who + verb
	// The inbox answers an identical retry as it answered the first, so the bridge says who
	// decided once, in the thread it posted the task to, as TestBridge shows.
	b.mu.Lock()
	t := b.taskThread(a.ID)
	repeat := t != nil && t.posted["answer/"+a.ID]
	if t != nil && !repeat {
		if p := t.tasks[a.ID]; p != nil {
			p.at(message)
		}
		t.notes[a.ID] = note
		if verb == rejected {
			t.rejecters[a.ID] = who
		}
	}
	b.answered(ctx, a.ID)
	b.mu.Unlock()
	conclude(ctx, accepted, "")
	switch {
	case repeat:
		conclude(ctx, ignored, "already_decided")
		b.tell(ctx, channel, thread, cb.User.ID, "This is already decided.")
	case t == nil:
		b.tell(ctx, channel, thread, cb.User.ID, note)
	default:
		_ = b.postNote(ctx, t, a.ID)
	}
}

// respond has the inbox take a from person, who clicked in at as user, and tells them when it doesn't.
func (b *apis) respond(ctx context.Context, at spot, user string, person Person, a answer) (decision engine.Decision, ok bool) {
	err := b.inbox.call(ctx, http.MethodPost, "/v1/tasks/respond", person, a, &decision)
	switch {
	case err == nil:
		return decision, true
	case unconfirmedBy(err):
		conclude(ctx, unconfirmed, causeOf(err))
		b.logger.ErrorContext(ctx, "answer a task", "user", user, "task", a.ID, "error", err)
		b.tell(ctx, at.channel, at.ts, user, answerUnconfirmed)
	default:
		b.refusedBy(ctx, "answer a task", user, err)
		b.tell(ctx, at.channel, at.ts, user, refusal("I couldn't take your answer", err))
	}
	return decision, false
}

// answered ends a click's wait on the inbox for task. A closed run isn't read again, so the
// last click on its task notes what decidedElsewhere skipped, as
// TestModelRunClosesWhileAClickWaits shows. The caller holds b.mu.
func (b *Bridge) answered(ctx context.Context, task string) {
	if b.answering[task]--; b.answering[task] > 0 {
		return
	}
	delete(b.answering, task)
	if t := b.taskThread(task); t != nil && !t.closed.IsZero() {
		if _, open := t.tasks[task]; open {
			b.taskGone(ctx, t, task, endedWithRun)
		}
	}
}

// taskThread is the thread the bridge posted task to, or tried to, or nil. The caller holds
// b.mu.
func (b *Bridge) taskThread(task string) *thread {
	for _, t := range b.threads {
		if _, open := t.tasks[task]; open || t.posted["task/"+task] {
			return t
		}
	}
	for _, t := range b.talks {
		if _, open := t.tasks[task]; open || t.posted["task/"+task] {
			return t.thread
		}
	}
	return nil
}

// HandleCommand runs /kw: runs lists the caller's runs, and start starts one.
func (b *Bridge) HandleCommand(ctx context.Context, cmd slack.SlashCommand) {
	ctx, span := start(ctx, "slack command", attribute.String("slack.channel", cmd.ChannelID))
	defer span.End()
	reply := func(text string) {
		ctx, post := start(ctx, "slack command reply")
		defer post.End()
		if err := slack.PostWebhookCustomHTTPContext(ctx, cmd.ResponseURL, webhook, &slack.WebhookMessage{Text: text, ResponseType: slack.ResponseTypeEphemeral, UnfurlLinks: new(bool), UnfurlMedia: new(bool)}); err != nil {
			err = withoutURL(err)
			b.logger.ErrorContext(ctx, "answer a command", "command", cmd.Command, "error", err)
			fail(post, causeOf(err))
			fail(span, causeOf(err))
			b.giveUp(ctx, lostPrivate, causeOf(err), attribute.String("slack.channel", cmd.ChannelID))
		}
	}
	verb, rest, _ := strings.Cut(strings.TrimSpace(cmd.Text), " ")
	if verb != "runs" && verb != "start" && verb != "whoami" {
		conclude(ctx, refused, "usage")
		reply(fmt.Sprintf("Usage: `%[1]s runs`, `%[1]s whoami`, or `%[1]s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	span.SetAttributes(attribute.String("slack.command", verb))
	if verb == "whoami" {
		text, err := b.whoami(ctx, cmd.TeamID, cmd.UserID)
		conclude(ctx, outcomeOf(err), causeOf(err))
		reply(text)
		return
	}
	person, ok := b.who(ctx, cmd.TeamID, cmd.UserID)
	if !ok {
		conclude(ctx, unmapped, "")
		reply(runUnmapped)
		return
	}
	if verb == "runs" {
		var list struct {
			Runs      []inbox.RunItem
			Truncated bool
		}
		if err := b.inbox.call(ctx, http.MethodGet, "/v1/runs", person, nil, &list); err != nil {
			conclude(ctx, outcomeOf(err), causeOf(err))
			reply(refusal("The inbox didn't list your runs", err))
			return
		}
		var runs, called []inbox.RunItem
		for _, r := range list.Runs {
			if r.Parent == "" {
				runs = append(runs, r)
			} else {
				called = append(called, r)
			}
		}
		atLeast, orMore := "", ""
		if list.Truncated {
			atLeast, orMore = "At least ", " or more"
		}
		title := fmt.Sprintf("%s%d runs, newest first", atLeast, len(list.Runs))
		if len(called) > 0 {
			title += fmt.Sprintf(", with the %d%s that another run called at the end", len(called), orMore)
		}
		lines := []string{title + ":"}
		runs = append(runs, called...)
		for _, r := range runs[:min(len(runs), 20)] {
			lines = append(lines, fmt.Sprintf("`%s` %s, started %s", escape(r.ID), strings.ToLower(string(r.Status)), r.Start))
		}
		conclude(ctx, accepted, "")
		reply(strings.Join(lines, "\n"))
		return
	}
	target, input, _ := strings.Cut(strings.TrimSpace(rest), " ")
	ns, workflow, ok := strings.Cut(target, "/")
	// A name of dots would leave the path; Kubernetes names have letters or digits.
	if !ok || strings.Contains(workflow, "/") || strings.Trim(ns, ".") == "" || strings.Trim(workflow, ".") == "" {
		conclude(ctx, refused, "usage")
		reply(fmt.Sprintf("Usage: `%s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	// A retry with the same trigger ID starts no second run, as TestBridge shows.
	body := map[string]any{"input": map[string]any{}, "id": cmd.TriggerID}
	if input = strings.TrimSpace(unescape(input)); input != "" {
		var in map[string]any
		if err := json.Unmarshal([]byte(input), &in); err != nil {
			conclude(ctx, refused, "invalid_input")
			reply("The input must be one JSON object.")
			return
		}
		body["input"] = in
	}
	var started inbox.Started
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(ns)+"/"+url.PathEscape(workflow), person, body, &started); err != nil {
		conclude(ctx, outcomeOf(err), causeOf(err))
		reply(refusal("The inbox didn't start the run", err))
		return
	}
	span.SetAttributes(attribute.String("kworkflow.run", started.ID))
	if started.AlreadyOpen {
		conclude(ctx, refused, "already_open")
		reply(b.alreadyOpen(ctx, started.ID))
		return
	}
	conclude(ctx, accepted, "")
	reply(fmt.Sprintf("Started run `%s`.%s", escape(started.ID), quietStart[started.Place]))
}

// quietStart tells who started a run why it has no thread yet.
var quietStart = map[ir.Place]string{
	ir.PlaceWhenNeeded: " It gets a thread only if it needs a person or fails.",
	ir.PlaceNone:       " It gets no thread. If it needs a person, the task is in the inbox.",
}

// refusedBy records that the inbox refused what user asked for, or failed.
func (b *apis) refusedBy(ctx context.Context, action, user string, err error) {
	conclude(ctx, outcomeOf(err), causeOf(err))
	b.logger.InfoContext(ctx, "the inbox refused", "action", action, "user", user, "error", err)
}

func refusal(what string, err error) string {
	if note := accountNote(err); note != "" {
		return note
	}
	if ie, ok := errors.AsType[*inboxError](err); ok && ie.status < 500 && ie.message != "" {
		return what + ": " + escape(ie.message) + "."
	}
	return what + ". Try again later."
}

// tell posts text that only user sees, in the thread, or in the channel when thread is
// empty. It tries once.
func (b *apis) tell(ctx context.Context, channel, thread, user, text string) {
	err := b.tellWith(ctx, channel, thread, user, slack.MsgOptionText(text, false))
	// A bridge that stops gives nothing up (TestABridgeThatStopsDuringAClick).
	if err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		b.giveUp(ctx, lostPrivate, causeOf(err), inThread(channel, thread)...)
	}
}

func (b *apis) tellWith(ctx context.Context, channel, thread, user string, opts ...slack.MsgOption) error {
	opts = append(slices.Clone(opts), noPreviews)
	if thread != "" {
		opts = append(opts, slack.MsgOptionTS(thread))
	}
	_, err := b.slack.PostEphemeralContext(ctx, channel, user, opts...)
	if err != nil {
		b.logger.ErrorContext(ctx, "post to a person", "channel", channel, "error", err)
		fail(trace.SpanFromContext(ctx), causeOf(err))
	}
	return err
}

// runPath is the inbox path of run, whose ID starts with run/.
func runPath(run string) string { return "/v1/runs/" + strings.TrimPrefix(run, "run/") }

// notCode stands after the first colon of what would be the code of an emoji. It has no width.
const notCode = "\u200b"

// emojiName says whether Slack can have an emoji with name. Between the numbers of a time it has none.
func emojiName(name string) bool {
	other := func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("_+'-", r)
	}
	return strings.Trim(name, "0123456789") != "" && !strings.ContainsFunc(name, other) || name == "100" || name == "1234"
}

var entities = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// escape keeps text from a run, such as a title an agent wrote, from mentioning anyone or
// linking anywhere in Slack's mrkdwn, and from showing an emoji that looks like a mark
// (TestNobodyElseShowsAMark). It leaves URLs whole.
func escape(text string) string {
	parts := strings.Split(text, ":")
	inURL := false
	for i := 1; i < len(parts); i++ {
		switch p := parts[i]; {
		case strings.ContainsAny(p, " \t\n"):
			inURL = false
		case strings.HasPrefix(p, "//") && (strings.HasSuffix(parts[i-1], "http") || strings.HasSuffix(parts[i-1], "https")):
			inURL = true
		case !inURL && i < len(parts)-1 && emojiName(p):
			parts[i] = notCode + p
		}
	}
	return entities.Replace(strings.Join(parts, ":"))
}

var unescape = strings.NewReplacer("&amp;", "&", "&lt;", "<", "&gt;", ">", ":"+notCode, ":").Replace

func truncate(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}
