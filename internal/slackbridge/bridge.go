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
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// Bridge keeps one Slack thread per run and acts on the inbox for the people who reply or
// click in it. Its handlers take events from any transport, which acknowledges each event
// to Slack before it hands it over.
type Bridge struct {
	slack    *slack.Client
	inbox    *Inbox
	config   Config
	interval time.Duration
	logger   *slog.Logger
	started  time.Time
	statuses *statuses

	mu sync.Mutex
	// threads are the runs with a thread, by run ID, and runs the run ID of each thread, by
	// channel and thread timestamp.
	threads map[string]*thread
	runs    map[string]string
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
	// contextWait is the same for reading a thread as context.
	contextWait time.Time
	// updateWait is the same for changing a message.
	updateWait time.Time

	// me is the bridge's own bot, once Slack has named it.
	me atomic.Pointer[slack.AuthTestResponse]

	// Only the follow goroutine uses these. relisted holds the keys of the conversations the
	// bridge took up from the inbox's list since it started, and is nil once it has stopped
	// asking.
	relisted map[string]bool

	// Only the poll goroutine uses these. searched marks the listed runs whose thread the
	// bridge has looked for in Slack's history, and found holds the threads it found and
	// hasn't reused yet, by run ID.
	searched map[string]bool
	found    map[string]string
	// cutShort marks the readers whose last list left runs out.
	cutShort map[string]bool
}

// thread is a run's thread. Its fields other than channel and ts are guarded by Bridge.mu.
type thread struct {
	run, channel, ts string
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
	// descriptions are the run's, as the last poll read them.
	descriptions map[string]string
	// held is the key of the line about an approval stage that waits for the next poll.
	held string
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
	return &Bridge{slack: api, inbox: ib, config: config, interval: interval, logger: logger, started: time.Now(), statuses: newStatuses(api, interval, logger),
		threads: map[string]*thread{}, runs: map[string]string{}, answering: map[string]int{},
		talks: map[string]*talk{}, lines: map[string]chan struct{}{}, asides: map[string]string{}, relisted: map[string]bool{}, searched: map[string]bool{}, cutShort: map[string]bool{}, found: map[string]string{}}
}

func newThread(run, channel, ts string) *thread {
	return &thread{run: run, channel: channel, ts: ts, posted: map[string]bool{}, tasks: map[string]*taskPosts{}, notes: map[string]string{}, rejecters: map[string]string{}}
}

// every calls f every interval until ctx ends.
func (b *Bridge) every(ctx context.Context, f func(context.Context)) error {
	tick := time.NewTicker(b.interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		f(ctx)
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
	listed := map[string]bool{}
	var failed []Channel
	for _, ch := range b.config.Channels {
		var list struct {
			Runs      []inbox.RunItem
			Truncated bool
		}
		if err := b.inbox.call(ctx, http.MethodGet, "/v1/runs", ch.Reader, nil, &list); err != nil {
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
		// The bridge opens no thread for a run until it has looked for one in the channel's
		// history, so a restart doesn't open a second thread for a run, as
		// TestPollWaitsForTheScan and TestRestartFindsARunListedLater show.
		var search []inbox.RunItem
		for _, run := range list.Runs {
			b.mu.Lock()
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
		for _, run := range list.Runs {
			if !b.owns(ch, run.ID) {
				continue
			}
			listed[run.ID] = true
			b.mu.Lock()
			t := b.threads[run.ID]
			closed := t != nil && t.posted[closedKey]
			b.mu.Unlock()
			// Runs that closed before the bridge started get no thread, so a restart doesn't
			// post a day of finished runs. A run whose thread the scan found gets its end.
			_, found := b.found[run.ID]
			if scanErr != nil && t == nil && !found && !b.searched[run.ID] {
				continue
			}
			if t == nil && !found && run.Status != engine.ExecutionRunning && !b.startedSince(run.Start) || closed {
				continue
			}
			b.read(ctx, ch, run.ID, t)
		}
	}
	for run := range b.searched {
		if !listed[run] && !slices.ContainsFunc(failed, func(ch Channel) bool { return b.owns(ch, run) }) {
			delete(b.searched, run)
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
		b.read(ctx, ch, run, t)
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
		_ = b.postNote(ctx, n.t, n.task)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for run, t := range b.threads {
		if t.posted[closedKey] && time.Since(t.closed) > forgetAfter {
			b.forget(ctx, run, t)
		}
	}
}

// read reads run as ch's reader and syncs its thread t, which may be nil.
func (b *Bridge) read(ctx context.Context, ch Channel, run string, t *thread) {
	var detail inbox.RunDetail
	err := b.inbox.call(ctx, http.MethodGet, runPath(run), ch.Reader, nil, &detail)
	if err != nil {
		b.logger.ErrorContext(ctx, "read run", "run", run, "error", err)
		span := trace.SpanFromContext(ctx)
		span.AddEvent("read run failed", trace.WithAttributes(attribute.String("kworkflow.run", run)))
		fail(span, causeOf(err))
		if ie, ok := errors.AsType[*inboxError](err); ok && (ie.status == http.StatusNotFound || ie.status == http.StatusForbidden) {
			if t == nil {
				// A listed run keeps its found thread through a miss, as
				// TestRestartKeepsAFoundThreadThroughAReadMiss shows.
				if !b.searched[run] {
					delete(b.found, run)
				}
				return
			}
			b.mu.Lock()
			if t.misses++; t.misses >= maxMisses {
				mark(ctx, giveUp, causeOf(err), t.attributes()...)
				b.forget(ctx, run, t)
				// The bridge looks for a listed run's thread again, as
				// TestPollFindsAForgottenThread shows.
				delete(b.searched, run)
			}
			b.mu.Unlock()
		}
		return
	}
	if t != nil {
		b.mu.Lock()
		t.misses = 0
		b.mu.Unlock()
	}
	b.sync(ctx, ch.Channel, run, t, detail)
}

// forget drops run's thread t, and logs the notes it never posted. The caller holds b.mu.
func (b *Bridge) forget(ctx context.Context, run string, t *thread) {
	if len(t.notes) > 0 {
		b.logger.ErrorContext(ctx, "gave up on notes", "run", run, "tasks", slices.Collect(maps.Keys(t.notes)))
	}
	for task := range t.notes {
		mark(ctx, giveUp, "note_not_posted", append(t.attributes(), attribute.String("kworkflow.task", task))...)
	}
	delete(b.threads, run)
	delete(b.runs, t.channel+"/"+t.ts)
	b.statuses.want(ctx, t, "")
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
// same second, or by a clock behind the inbox's.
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
	params := slack.GetConversationHistoryParameters{ChannelID: ch.Channel, Oldest: from, Limit: 999, IncludeAllMetadata: true}
	for {
		page, err := b.slack.GetConversationHistoryContext(ctx, &params)
		if err != nil {
			fail(span, causeOf(err))
			return err
		}
		// Slack lists the newest message first.
		for _, msg := range page.Messages {
			run, key, _ := b.ours(msg)
			if _, seen := b.found[run]; key == openKey && want[run] && !seen {
				b.found[run] = msg.Timestamp
				found++
			}
		}
		if !page.HasMore {
			break
		}
		params.Cursor = page.ResponseMetaData.NextCursor
	}
	span.SetAttributes(attribute.Int("slack.threads_found", found))
	return nil
}

// self is the bridge's own bot.
func (b *Bridge) self(ctx context.Context) (*slack.AuthTestResponse, error) {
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

func meta(run, key, title string) slack.MsgOption {
	payload := map[string]any{"run": run, "key": key}
	if title != "" {
		payload["title"] = title
	}
	return slack.MsgOptionMetadata(slack.SlackMetadata{EventType: metaType, EventPayload: payload})
}

// ours returns the run, key and task title in msg's metadata, or empty strings when another
// app or a person posted msg, or before self has the bridge's bot.
func (b *Bridge) ours(msg slack.Message) (run, key, title string) {
	if me := b.me.Load(); me == nil || msg.BotID == "" || msg.BotID != me.BotID || msg.Metadata.EventType != metaType {
		return "", "", ""
	}
	run, _ = msg.Metadata.EventPayload["run"].(string)
	key, _ = msg.Metadata.EventPayload["key"].(string)
	title, _ = msg.Metadata.EventPayload["title"].(string)
	return run, key, title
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
func (b *Bridge) readThread(ctx context.Context, channel, ts string) (read threadRead, err error) {
	me, err := b.self(ctx)
	if err != nil {
		return threadRead{}, err
	}
	var bare error
	params := slack.GetConversationRepliesParameters{ChannelID: channel, Timestamp: ts, Limit: 1000, IncludeAllMetadata: true}
	for {
		msgs, more, cursor, err := b.slack.GetConversationRepliesContext(ctx, &params)
		if err != nil {
			return threadRead{}, err
		}
		read.all = append(read.all, msgs...)
		for _, msg := range msgs {
			// Slack shows a deleted message that has replies as a tombstone.
			if msg.Timestamp == ts && msg.SubType != "tombstone" {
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
		if !more {
			return read, bare
		}
		params.Cursor = cursor
	}
}

// reuse rebuilds run's thread at ts in channel from the messages the bridge posted in it.
func (b *Bridge) reuse(ctx context.Context, channel, run, ts string) (*thread, error) {
	t := newThread(run, channel, ts)
	ctx, span := start(ctx, "slack reuse thread", t.attributes()...)
	defer span.End()
	read, err := b.readThread(ctx, channel, ts)
	if err != nil {
		fail(span, causeOf(err))
		return nil, err
	}
	t.called = read.root != nil && calls(*read.root, b.me.Load().UserID)
	posts := 0
	for _, msg := range read.ours {
		r, key, title := b.ours(msg)
		if r != run {
			continue
		}
		posts++
		t.posted[key] = true
		if task, ok := strings.CutPrefix(key, "task/"); ok {
			p := t.tasks[task]
			if p == nil {
				p = &taskPosts{title: title, body: titleBlock(title)}
				t.tasks[task] = p
			}
			p.at(msg.Timestamp)
			if len(msg.Blocks.BlockSet) > 0 {
				p.body = msg.Blocks.BlockSet[0]
			}
		}
		if task, ok := strings.CutPrefix(key, "answer/"); ok {
			note := msg.Text
			if title, rest, ok := strings.Cut(note, "\n"); ok && strings.HasPrefix(title, "*") {
				note = rest
			}
			if who, ok := strings.CutSuffix(note, rejected); ok && strings.HasPrefix(who, "<@") {
				t.rejecters[task] = who
			}
			t.notes[task], t.posted["task/"+task] = note, true
		}
	}
	// A failed update, a post stored twice, or 0.32.0 leaves a task's buttons beside its note.
	for task := range t.notes {
		if p := t.tasks[task]; p != nil {
			p.noted = true
		} else {
			delete(t.notes, task)
		}
	}
	span.SetAttributes(attribute.Int("slack.posts", posts))
	return t, nil
}

const closedKey = "closed"

// maxCloseTries bounds the tries to post a run's end, so a thread Slack refuses is still
// forgotten, as TestPollGivesUpOnTheClosedNote shows.
const maxCloseTries = 10

// sync opens the run's thread if t is nil, or reuses the one the scan found, and posts each
// change in detail the thread hasn't posted. A post that fails is tried again at the next poll, and the run's end up to
// maxCloseTries times.
func (b *Bridge) sync(ctx context.Context, channel, run string, t *thread, detail inbox.RunDetail) {
	if t == nil {
		if ts, ok := b.found[run]; ok {
			var err error
			if t, err = b.reuse(ctx, channel, run, ts); err != nil {
				b.logger.ErrorContext(ctx, "reuse thread", "run", run, "channel", channel, "error", err)
				return
			}
			delete(b.found, run)
		} else {
			if b.titlePending(detail) {
				return
			}
			t = newThread(run, channel, "")
			ts, err := b.send(ctx, t, openKey, "", opening(run, detail))
			if err != nil {
				b.logger.ErrorContext(ctx, "open thread", "run", run, "channel", channel, "error", err)
				return
			}
			t.ts = ts
		}
		b.mu.Lock()
		b.threads[run], b.runs[channel+"/"+t.ts] = t, run
		b.mu.Unlock()
	}
	status := ""
	if name, _ := place(detail); detail.Working {
		status = workingOn(named(detail.Descriptions, name))
	}
	b.statuses.want(ctx, t, status)
	var posts []threadPost
	b.mu.Lock()
	t.descriptions = detail.Descriptions
	key, text := skips(detail, t.posted)
	b.mu.Unlock()
	if key != "" {
		posts = append(posts, linePost(key, text))
	}
	if key, text := where(detail); key != "" {
		b.mu.Lock()
		// An approval's task says where the run is. It can reach the inbox's list a moment
		// after the run enters the stage, so a line without one waits a poll.
		own := currentTask(detail)
		skip := detail.Kind == ir.KindApproval && (hasTask(detail, own) || t.posted["task/"+own] || t.posted["answer/"+own] || t.held != key)
		t.held = key
		b.mu.Unlock()
		if !skip {
			posts = append(posts, linePost(key, text))
		}
	}
	for _, task := range detail.Tasks {
		blocks := taskBlocks(task)
		if task.DiscussWith != "" {
			blocks = append(blocks, slack.NewContextBlock("", mrkdwn(fmt.Sprintf("Not ready to decide? Reply here with a question or a change, and I'll go back to %s.", bold(named(detail.Descriptions, task.DiscussWith))))))
		}
		posts = append(posts, taskPost(task, blocks))
	}
	// answered reads t.closed and t.tasks together, so they change in one b.mu section.
	b.mu.Lock()
	if !detail.Truncated {
		b.decidedElsewhere(t, detail)
	}
	if detail.Close != nil {
		t.closed = *detail.Close
	}
	b.mu.Unlock()
	if detail.Close != nil {
		b.mu.Lock()
		text := ending(detail, t.rejecters)
		b.mu.Unlock()
		posts = append(posts, linePost(closedKey, text))
	}
	_ = b.post(ctx, t, posts)
}

// titleWait is how long a run's thread waits for its title. A called run can take an hour to
// read its Workflow, which has the title.
const titleWait = time.Minute

// titlePending says that run hasn't reached a step, before which it has no title yet. A run from
// before the bridge started doesn't wait, because it gets no thread once it closes.
func (b *Bridge) titlePending(run inbox.RunDetail) bool {
	key, _ := where(run)
	return key == "" && run.Close == nil && run.Start.After(b.started) && time.Since(run.Start) < titleWait
}

// opening is a thread's first message. The title goes in a rich text element, which Slack shows
// as typed. Notifications show the text instead. A closed run doesn't say its Workflow, so its
// ID does, by the name of its trigger or Workflow.
func opening(id string, run inbox.RunDetail) slack.MsgOption {
	about := cmp.Or(run.Title, run.Workflow, path.Base(path.Dir(id)))
	return slack.MsgOptionCompose(
		slack.MsgOptionText(fmt.Sprintf("I've started on %s.\nRun ID: %s", escape(about), escape(id)), false),
		slack.MsgOptionDisableMarkdown(),
		slack.MsgOptionBlocks(slack.NewRichTextBlock("", slack.NewRichTextSection(
			slack.NewRichTextSectionTextElement("I've started on ", nil),
			slack.NewRichTextSectionTextElement(about, &slack.RichTextSectionTextStyle{Bold: true}),
			slack.NewRichTextSectionTextElement(".\nRun ID: ", nil),
			slack.NewRichTextSectionTextElement(id, &slack.RichTextSectionTextStyle{Code: true}),
		))))
}

// where is the line that says what an open run works on, and its key in thread.posted.
func where(run inbox.RunDetail) (key, line string) {
	name, visit := place(run)
	// The run is about to leave a step it skipped.
	if name == "" || slices.Contains(run.Skipped, engine.Skip{Step: name, Visit: visit}) {
		return "", ""
	}
	key = "step/" + name
	if visit > 0 {
		key = fmt.Sprintf("stage/%s/%d", name, visit)
	}
	line = "Now: "
	switch {
	case run.Kind == ir.KindApproval:
		line = "Waiting for a decision: "
	case run.Kind == ir.KindWaitEvent && run.Descriptions[name] == "":
		line = "Waiting for "
	}
	line += bold(named(run.Descriptions, name))
	// A skipped visit isn't a time the run worked on the stage. A full list may lack some, so
	// the line then doesn't count.
	times := visit
	for _, s := range run.Skipped {
		if s.Step == name {
			times--
		}
	}
	if times > 1 && len(run.Skipped) < engine.MaxSkipped {
		line += fmt.Sprintf(" again (%s time)", ordinal(times))
	}
	return key, line + "."
}

// named is what people read for a step: its description, or its name when it has none.
func named(descriptions map[string]string, step string) string {
	return cmp.Or(descriptions[step], step)
}

func bold(text string) string { return "*" + escape(text) + "*" }

// place is the stage run is in and its visit, or the step of a linear run and 0.
func place(run inbox.RunDetail) (name string, visit int) {
	if run.Stage != "" {
		return run.Stage, run.Visits[run.Stage]
	}
	return run.Step, 0
}

// maxSkipNames is how many steps one line about skipped steps names.
const maxSkipNames = 5

// skips is one line for the steps run skipped since the last such line in posted, and its key,
// which names the last of them. A stage that the run skips each time it comes back gets no
// second line, as TestSkippedSteps shows. A full list may have dropped the visit before, so
// then only a stage's first visit gets one.
func skips(run inbox.RunDetail, posted map[string]bool) (key, line string) {
	var names []string
	for _, s := range run.Skipped {
		key = fmt.Sprintf("skip/%s/%d", s.Step, s.Visit)
		name := bold(named(run.Descriptions, s.Step))
		switch {
		case posted[key]:
			names = nil
		case s.Visit > 1 && (len(run.Skipped) == engine.MaxSkipped || slices.Contains(run.Skipped, engine.Skip{Step: s.Step, Visit: s.Visit - 1})):
		case !slices.Contains(names, name):
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "", ""
	}
	if len(names) > maxSkipNames {
		names = append(names[:maxSkipNames], "others")
	}
	line = strings.Join(names, ", ")
	if last := len(names) - 1; last > 0 {
		line = strings.Join(names[:last], ", ") + " and " + names[last]
	}
	return key, "Skipped " + line + "."
}

func ordinal(n int) string {
	suffix := "th"
	if n%100 < 11 || n%100 > 13 {
		switch n % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return strconv.Itoa(n) + suffix
}

// currentTask is the ID of the task that the approval run is in opens.
func currentTask(run inbox.RunDetail) string {
	if run.Stage == "" {
		return fmt.Sprintf("%s/s/%s/h", run.ID, run.Step)
	}
	return fmt.Sprintf("%s/s/%s/v%d/h", run.ID, run.Stage, run.Visits[run.Stage])
}

func hasTask(run inbox.RunDetail, id string) bool {
	return slices.ContainsFunc(run.Tasks, func(item inbox.TaskItem) bool { return item.ID == id })
}

// ending is the line that says how a closed run ended. rejecters are the thread's.
func ending(run inbox.RunDetail, rejecters map[string]string) string {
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
// title.
type threadPost struct {
	key   string
	opts  []slack.MsgOption
	title string
	body  slack.Block
}

func linePost(key, text string) threadPost {
	return threadPost{key: key, opts: []slack.MsgOption{slack.MsgOptionText(text, false)}}
}

func taskPost(task inbox.TaskItem, blocks []slack.Block) threadPost {
	return threadPost{"task/" + task.ID, []slack.MsgOption{slack.MsgOptionText(escape(task.Title), false), slack.MsgOptionBlocks(blocks...)}, cmp.Or(task.Title, task.Step), blocks[0]}
}

// send posts a message in t's thread, or in t's channel when t has no thread yet, and returns
// its timestamp. key and title go in its metadata.
func (b *Bridge) send(ctx context.Context, t *thread, key, title string, opts ...slack.MsgOption) (string, error) {
	ctx, span := start(ctx, "slack post", append(t.attributes(), attribute.String("slack.post", key))...)
	defer span.End()
	if kind, task, _ := strings.Cut(key, "/"); kind == "task" || kind == "answer" {
		span.SetAttributes(attribute.String("kworkflow.task", task))
	}
	opts = append(opts, noPreviews, meta(t.run, key, title))
	if t.ts != "" {
		opts = append(opts, slack.MsgOptionTS(t.ts))
	}
	_, ts, err := b.slack.PostMessageContext(ctx, t.channel, opts...)
	b.statuses.posted(ctx, t)
	if err != nil {
		fail(span, causeOf(err))
		return "", err
	}
	span.SetAttributes(attribute.String("slack.message", ts), attribute.String("slack.thread", cmp.Or(t.ts, ts)))
	return ts, nil
}

// post posts each of posts that t hasn't posted, and returns the errors of those that failed.
func (b *Bridge) post(ctx context.Context, t *thread, posts []threadPost) error {
	var failed error
	for _, p := range posts {
		task, isTask := strings.CutPrefix(p.key, "task/")
		// A person can click a task as soon as Slack has it, before the post returns, so the
		// thread holds it first, as TestModelClickBeforeTheTaskIsRecorded shows. The inbox
		// lists a decided task until its HumanTask closes. So the thread doesn't post a task
		// again while a click on it waits or once it has a note, as
		// TestNoTaskPostAfterItsDecision shows.
		b.mu.Lock()
		_, noted := t.notes[task]
		skip := t.posted[p.key] || isTask && (noted || t.posted["answer/"+task] || b.answering[task] > 0)
		if !skip {
			t.posted[p.key] = true
			if isTask && t.tasks[task] == nil {
				t.tasks[task] = &taskPosts{title: p.title, body: p.body}
			}
		}
		shown := t.tasks[task]
		b.mu.Unlock()
		if skip {
			continue
		}
		ts, err := b.send(ctx, t, p.key, truncate(p.title, maxTitle), p.opts...)
		if err == nil {
			if isTask {
				b.mu.Lock()
				shown.at(ts)
				b.mu.Unlock()
			}
			continue
		}
		failed = errors.Join(failed, err)
		b.logger.ErrorContext(ctx, "post to thread", "run", t.run, "key", p.key, "error", err)
		b.mu.Lock()
		delete(t.posted, p.key)
		if p.key == closedKey {
			t.closeTries++
			if t.closeTries >= maxCloseTries {
				t.posted[closedKey] = true
				b.logger.ErrorContext(ctx, "gave up on the closed note", "run", t.run, "error", err)
				mark(ctx, giveUp, causeOf(err), append(t.attributes(), attribute.String("slack.post", closedKey))...)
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
// Such a task waits for one more poll, as TestADecisionAPollLate shows. The caller holds b.mu.
func (b *Bridge) decidedElsewhere(t *thread, run inbox.RunDetail) {
	for task, p := range t.tasks {
		missed := p.missed
		p.missed = false
		if b.answering[task] > 0 || hasTask(run, task) {
			continue
		}
		text := howItEnded(task, run)
		if text == noLongerOpen && !missed {
			p.missed = true
			continue
		}
		gone(t, task, text)
	}
}

// The notes on a task that ended in a way the bridge can't tell.
const (
	noLongerOpen = "This can't be answered here any more. It may have been answered in the inbox."
	endedWithRun = "This is over, so it can't be answered any more."
)

// howItEnded is the note on a task that run says is over.
func howItEnded(task string, run inbox.RunDetail) string {
	if i := slices.IndexFunc(run.Transitions, func(m engine.Transition) bool { return m.RepliedTask == task }); i >= 0 {
		return fmt.Sprintf("A message sent this back to %s.", bold(named(run.Descriptions, run.Transitions[i].To)))
	}
	if i := slices.IndexFunc(run.Decisions, func(d engine.TaskDecision) bool { return d.Task == task }); i >= 0 {
		d := run.Decisions[i]
		if d.Outcome == engine.OutcomeTimedOut {
			return "Nobody answered in time."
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

// gone notes how task ended, unless a note waits. The caller holds b.mu.
func gone(t *thread, task, text string) {
	if t.notes[task] == "" {
		t.notes[task] = text
	}
}

// oneLine is title's first line, without a heading's marks and cut to 80 characters.
func oneLine(title string) string {
	line, _, more := strings.Cut(strings.TrimLeft(title, "# \n"), "\n")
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
	full := bold(oneLine(p.title)) + "\n" + text
	var err error
	if len(at) > 0 && tries < maxUpdates {
		for _, ts := range at {
			refused := b.update(ctx, t, ts, key, truncate(p.title, maxTitle),
				slack.MsgOptionText(full, false), slack.MsgOptionBlocks(p.body, slack.NewContextBlock("", mrkdwn(text))))
			noted = noted || refused == nil
			err = errors.Join(err, refused)
		}
		if _, limited = errors.AsType[*slack.RateLimitedError](err); err != nil && !limited {
			tries++
		}
	}
	if len(at) == 0 || tries >= maxUpdates {
		if noted {
			mark(ctx, giveUp, "task_not_updated", append(t.attributes(), attribute.String("kworkflow.task", task))...)
			err = nil
		} else {
			_, err = b.send(ctx, t, key, "", slack.MsgOptionText(full, false))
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

// update changes the bridge's message at ts in t, with key and title for its metadata.
func (b *Bridge) update(ctx context.Context, t *thread, ts, key, title string, opts ...slack.MsgOption) error {
	b.mu.Lock()
	wait := time.Until(b.updateWait)
	b.mu.Unlock()
	if wait > 0 {
		return &slack.RateLimitedError{RetryAfter: wait}
	}
	ctx, span := start(ctx, "slack update", append(t.attributes(), attribute.String("slack.post", key),
		attribute.String("kworkflow.task", strings.TrimPrefix(key, "answer/")), attribute.String("slack.message", ts))...)
	defer span.End()
	// Without parse, an update makes links of the names in the text, which a post doesn't.
	opts = append(opts, slack.MsgOptionParse(false), meta(t.run, key, title))
	_, _, _, err := b.slack.UpdateMessageContext(ctx, t.channel, ts, opts...) //nolint:dogsled // slack-go returns three values the bridge knows
	if err != nil {
		fail(span, causeOf(err))
	}
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		b.mu.Lock()
		b.updateWait = time.Now().Add(limited.RetryAfter)
		b.mu.Unlock()
	}
	return err
}

// answer is a /v1/tasks/respond body. Each button carries one as its value.
type answer struct {
	ID       string     `json:"id"`
	Approved bool       `json:"approved"`
	Answers  [][]string `json:"answers,omitempty"`
}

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
	case len(task.Questions) == 1 && !task.Questions[0].Multiple && len(task.Questions[0].Choices) <= maxButtons:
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
		button := slack.NewButtonBlockElement(fmt.Sprintf("answer-%d", i), string(value), slack.NewTextBlockObject(slack.PlainTextType, labels[i], false, false))
		if i == 0 && len(task.Questions) == 0 {
			button.Style = slack.StylePrimary
		}
		buttons = append(buttons, button)
	}
	blocks := []slack.Block{slack.NewSectionBlock(mrkdwn(truncate(text, maxText)), nil, nil)}
	if len(buttons) == 0 {
		where := "Answer this in the inbox."
		if !whole {
			where = "Slack can't show all of this. Read the rest in the inbox, and answer it there."
		}
		return append(blocks, slack.NewContextBlock("", slack.NewTextBlockObject(slack.PlainTextType, where, false, false)))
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
	key := msg.Channel + "/" + ts
	done := make(chan struct{})
	b.mu.Lock()
	before := b.lines[key]
	b.lines[key] = done
	b.mu.Unlock()
	return func() {
		defer span.End()
		defer func() {
			b.mu.Lock()
			if b.lines[key] == done {
				delete(b.lines, key)
			}
			b.mu.Unlock()
			close(done)
		}()
		if before != nil {
			_, wait := start(ctx, "slack wait")
			<-before
			wait.End()
		}
		b.handleMessage(ctx, event.TeamID, msg)
	}
}

// threadOf is the timestamp of the first message in msg's thread. An edit is in the thread of
// the message it changes, and so is the deletion of a first message.
func threadOf(msg *slackevents.MessageEvent) string {
	switch msg.SubType {
	case slack.MsgSubTypeMessageChanged:
		return cmp.Or(msg.Message.ThreadTimestamp, msg.Message.Timestamp)
	case slack.MsgSubTypeMessageDeleted:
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

func (b *Bridge) handleMessage(ctx context.Context, team string, msg *slackevents.MessageEvent) {
	if !byPerson(msg.BotID, msg.User, msg.SubType) {
		b.reconsider(msg)
		conclude(ctx, ignored, "not_a_persons_message")
		return
	}
	b.mu.Lock()
	run := b.runs[msg.Channel+"/"+msg.ThreadTimeStamp]
	var descriptions map[string]string
	if t := b.threads[run]; t != nil {
		descriptions = t.descriptions
	}
	b.mu.Unlock()
	if run == "" {
		b.converse(ctx, team, msg)
		return
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", run))
	// A Slack Connect user's own workspace is user_team.
	person, ok := b.config.person(cmp.Or(msg.UserTeam, team), msg.User)
	if !ok {
		conclude(ctx, unmapped, "")
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, runUnmapped)
		return
	}
	if msg.Text == "" {
		conclude(ctx, refused, "no_text")
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, "I can only read text, so I didn't get your file.")
		return
	}
	body := map[string]string{"text": unescape(msg.Text), "id": msg.Channel + "/" + msg.TimeStamp}
	var sent inbox.SentMessage
	if err := b.inbox.call(ctx, http.MethodPost, runPath(run)+"/messages", person, body, &sent); err != nil {
		b.refused(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, "take a message", messageRefusal(err), err)
		return
	}
	reason := ""
	if sent.WaitsAt != "" {
		reason = "waits_at_approval"
	}
	conclude(ctx, accepted, reason)
	if err := b.slack.AddReactionContext(ctx, "white_check_mark", slack.NewRefToMessage(msg.Channel, msg.TimeStamp)); err != nil {
		b.logger.WarnContext(ctx, "react to a message", "run", run, "error", err)
	}
	if sent.WaitsAt != "" {
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, fmt.Sprintf(
			"I have your message. An agent can read it once someone has decided %s.", bold(named(descriptions, sent.WaitsAt))))
	}
}

// answerUnconfirmed tells a person the inbox failed before it said whether it took their answer.
const answerUnconfirmed = "I don't know whether your answer went through. Check in the inbox."

// rejected ends the note on a task that a person rejected from the thread.
const rejected = " rejected."

const runUnmapped = "I can't match your Slack account to a kworkflow user, so I can't act for you. Ask an operator to add you to the bridge's people."

// HandleInteraction answers a task from a click on one of its buttons, as the person who
// clicked.
func (b *Bridge) HandleInteraction(ctx context.Context, cb slack.InteractionCallback) {
	channel, thread := cmp.Or(cb.Container.ChannelID, cb.Channel.ID), cmp.Or(cb.Container.ThreadTs, cb.Message.ThreadTimestamp)
	ctx, span := start(ctx, "slack interaction", append(inThread(channel, thread), attribute.String("slack.message", cmp.Or(cb.Container.MessageTs, cb.Message.Timestamp)))...)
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
	var a answer
	invalid := json.Unmarshal([]byte(cb.ActionCallback.BlockActions[0].Value), &a)
	if a.ID != "" {
		span.SetAttributes(attribute.String("kworkflow.task", a.ID))
	}
	// A Slack Connect user's own workspace is user.team_id.
	person, ok := b.config.person(cmp.Or(cb.User.TeamID, cb.Team.ID), cb.User.ID)
	if !ok {
		conclude(ctx, unmapped, "")
		b.tell(ctx, channel, thread, cb.User.ID, runUnmapped)
		return
	}
	if invalid != nil || a.ID == "" {
		conclude(ctx, ignored, "no_answer_in_button")
		b.logger.WarnContext(ctx, "a button with no answer", "user", cb.User.ID, "error", invalid)
		return
	}
	var decision engine.Decision
	// A poll while the inbox answers doesn't call the task decided elsewhere, as
	// TestTaskDecidedInTheInbox shows.
	b.mu.Lock()
	b.answering[a.ID]++
	b.mu.Unlock()
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/tasks/respond", person, a, &decision); err != nil {
		b.mu.Lock()
		b.answered(a.ID)
		b.mu.Unlock()
		if unconfirmedBy(err) {
			conclude(ctx, unconfirmed, causeOf(err))
			b.logger.ErrorContext(ctx, "answer a task", "user", cb.User.ID, "task", a.ID, "error", err)
			b.tell(ctx, channel, thread, cb.User.ID, answerUnconfirmed)
			return
		}
		b.refused(ctx, channel, thread, cb.User.ID, "answer a task", refusal("I couldn't take your answer", err), err)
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
			p.at(cmp.Or(cb.Container.MessageTs, cb.Message.Timestamp))
		}
		t.notes[a.ID] = note
		if verb == rejected {
			t.rejecters[a.ID] = who
		}
	}
	b.answered(a.ID)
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

// answered ends a click's wait on the inbox for task. A closed run isn't read again, so the
// last click on its task notes what decidedElsewhere skipped, as
// TestModelRunClosesWhileAClickWaits shows. The caller holds b.mu.
func (b *Bridge) answered(task string) {
	if b.answering[task]--; b.answering[task] > 0 {
		return
	}
	delete(b.answering, task)
	if t := b.taskThread(task); t != nil && !t.closed.IsZero() {
		if _, open := t.tasks[task]; open {
			gone(t, task, endedWithRun)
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
			// The URL is a credential, and an error from the HTTP client quotes it.
			if e, ok := errors.AsType[*url.Error](err); ok {
				err = e.Err
			}
			b.logger.ErrorContext(ctx, "answer a command", "command", cmd.Command, "error", err)
			fail(post, causeOf(err))
			fail(span, causeOf(err))
		}
	}
	verb, rest, _ := strings.Cut(strings.TrimSpace(cmd.Text), " ")
	if verb != "runs" && verb != "start" {
		conclude(ctx, refused, "usage")
		reply(fmt.Sprintf("Usage: `%[1]s runs`, or `%[1]s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	span.SetAttributes(attribute.String("slack.command", verb))
	person, ok := b.config.person(cmd.TeamID, cmd.UserID)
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
	var started struct{ ID string }
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(ns)+"/"+url.PathEscape(workflow), person, body, &started); err != nil {
		conclude(ctx, outcomeOf(err), causeOf(err))
		reply(refusal("The inbox didn't start the run", err))
		return
	}
	span.SetAttributes(attribute.String("kworkflow.run", started.ID))
	conclude(ctx, accepted, "")
	reply(fmt.Sprintf("Started run `%s`.", escape(started.ID)))
}

// refused tells user why the inbox refused action, or that it failed.
func (b *Bridge) refused(ctx context.Context, channel, thread, user, action, why string, err error) {
	conclude(ctx, outcomeOf(err), causeOf(err))
	b.logger.InfoContext(ctx, "the inbox refused", "action", action, "user", user, "error", err)
	b.tell(ctx, channel, thread, user, why)
}

// messageRefusal says why a run didn't get a message.
func messageRefusal(err error) string {
	if unconfirmedBy(err) {
		return "I don't know whether I got your message. If nothing comes of it, send it again."
	}
	if ie, ok := errors.AsType[*inboxError](err); ok && ie.status == http.StatusNotFound {
		return "I couldn't take your message: this is long over, or you don't have access to it."
	}
	return refusal("I couldn't take your message", err)
}

func refusal(what string, err error) string {
	if ie, ok := errors.AsType[*inboxError](err); ok && ie.status < 500 && ie.message != "" {
		return what + ": " + escape(ie.message) + "."
	}
	return what + ". Try again later."
}

// tell posts text that only user sees, in the thread, or in the channel when thread is
// empty.
func (b *Bridge) tell(ctx context.Context, channel, thread, user, text string) {
	opts := []slack.MsgOption{noPreviews, slack.MsgOptionText(text, false)}
	if thread != "" {
		opts = append(opts, slack.MsgOptionTS(thread))
	}
	if _, err := b.slack.PostEphemeralContext(ctx, channel, user, opts...); err != nil {
		b.logger.ErrorContext(ctx, "post to a person", "channel", channel, "error", err)
		fail(trace.SpanFromContext(ctx), causeOf(err))
	}
}

// webhook answers /kw. It isn't an HTTPClient, because otelhttp records the full URL and a
// response URL is a credential, as TestCommandSpansHideTheResponseURL shows.
var webhook = &http.Client{Timeout: 30 * time.Second}

// runPath is the inbox path of run, whose ID starts with run/.
func runPath(run string) string { return "/v1/runs/" + strings.TrimPrefix(run, "run/") }

// escape keeps text from a run, such as a title an agent wrote, from mentioning anyone or
// linking anywhere in Slack's mrkdwn.
var escape = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace

var unescape = strings.NewReplacer("&amp;", "&", "&lt;", "<", "&gt;", ">").Replace

func truncate(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}
