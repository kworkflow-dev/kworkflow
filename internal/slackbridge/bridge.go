package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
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

	mu sync.Mutex
	// threads are the runs with a thread, by run ID, and runs the run ID of each thread, by
	// channel and thread timestamp.
	threads map[string]*thread
	runs    map[string]string
}

// thread is a run's thread, and the keys of what it has posted there. posted is guarded by
// Bridge.mu.
type thread struct {
	channel, ts string
	posted      map[string]bool
}

// New returns a bridge that polls the inbox every interval.
func New(api *slack.Client, ib *Inbox, config Config, interval time.Duration, logger *slog.Logger) *Bridge {
	return &Bridge{slack: api, inbox: ib, config: config, interval: interval, logger: logger, started: time.Now(),
		threads: map[string]*thread{}, runs: map[string]string{}}
}

// poll posts what changed in each channel's runs until ctx ends.
func (b *Bridge) poll(ctx context.Context) error {
	tick := time.NewTicker(b.interval)
	defer tick.Stop()
	for {
		b.pollOnce(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (b *Bridge) pollOnce(ctx context.Context) {
	listed, complete := map[string]bool{}, true
	for _, ch := range b.config.Channels {
		var list struct {
			Runs      []inbox.RunItem
			Truncated bool
		}
		if err := b.inbox.call(ctx, http.MethodGet, "/v1/runs", ch.Reader, nil, &list); err != nil {
			b.logger.ErrorContext(ctx, "list runs", "reader", ch.Reader.User, "error", err)
			complete = false
			continue
		}
		if list.Truncated {
			b.logger.WarnContext(ctx, "the inbox listed only some runs, so the bridge misses the others", "reader", ch.Reader.User)
			complete = false
		}
		for _, run := range list.Runs {
			listed[run.ID] = true
			if owner, _ := b.config.channel(run.ID); owner.Namespace != ch.Namespace || owner.Name != ch.Name || owner.Channel != ch.Channel {
				continue
			}
			b.mu.Lock()
			t := b.threads[run.ID]
			closed := t != nil && t.posted[closedKey]
			b.mu.Unlock()
			// Runs that closed before the bridge started get no thread, so a restart doesn't
			// post a day of finished runs.
			if t == nil && run.Status != "RUNNING" && !b.startedSince(run.Start) || closed {
				continue
			}
			var detail inbox.RunDetail
			if err := b.inbox.call(ctx, http.MethodGet, runPath(run.ID), ch.Reader, nil, &detail); err != nil {
				b.logger.ErrorContext(ctx, "read run", "run", run.ID, "error", err)
				continue
			}
			b.sync(ctx, ch.Channel, run.ID, t, detail)
		}
	}
	if !complete {
		return
	}
	// The inbox lists a closed run for a day, as its TestListRunsReadsRunningAndRecentlyClosedRuns
	// shows, so a closed run it stops listing has been closed that long.
	b.mu.Lock()
	defer b.mu.Unlock()
	for run, t := range b.threads {
		if t.posted[closedKey] && !listed[run] {
			delete(b.threads, run)
			delete(b.runs, t.channel+"/"+t.ts)
		}
	}
}

func (b *Bridge) startedSince(start string) bool {
	at, err := time.Parse("2006-01-02 15:04:05Z", start)
	return err == nil && !at.Before(b.started.Truncate(time.Second))
}

const closedKey = "closed"

// sync opens the run's thread if t is nil, and posts each change in detail the thread
// hasn't posted. A post that fails is tried again at the next poll.
func (b *Bridge) sync(ctx context.Context, channel, run string, t *thread, detail inbox.RunDetail) {
	if t == nil {
		_, ts, err := b.slack.PostMessageContext(ctx, channel, slack.MsgOptionText(fmt.Sprintf("Run `%s` started.", escape(run)), false))
		if err != nil {
			b.logger.ErrorContext(ctx, "open thread", "run", run, "channel", channel, "error", err)
			return
		}
		t = &thread{channel: channel, ts: ts, posted: map[string]bool{}}
		b.mu.Lock()
		b.threads[run], b.runs[channel+"/"+ts] = t, run
		b.mu.Unlock()
	}
	type post struct {
		key  string
		opts []slack.MsgOption
	}
	var posts []post
	switch {
	case detail.Stage != "":
		visit := detail.Visits[detail.Stage]
		posts = append(posts, post{fmt.Sprintf("stage/%s/%d", detail.Stage, visit),
			[]slack.MsgOption{slack.MsgOptionText(fmt.Sprintf("Stage *%s*, visit %d.", escape(detail.Stage), visit), false)}})
	case detail.Step != "":
		posts = append(posts, post{"step/" + detail.Step,
			[]slack.MsgOption{slack.MsgOptionText(fmt.Sprintf("Step *%s*.", escape(detail.Step)), false)}})
	}
	for _, task := range detail.Tasks {
		posts = append(posts, post{"task/" + task.ID,
			[]slack.MsgOption{slack.MsgOptionText(escape(task.Title), false), slack.MsgOptionBlocks(taskBlocks(task)...)}})
	}
	if detail.Close != nil {
		text := fmt.Sprintf("Run %s.", strings.ToLower(detail.Status))
		if detail.FailedStep != "" {
			text = fmt.Sprintf("Run %s at step *%s*.", strings.ToLower(detail.Status), escape(detail.FailedStep))
		}
		posts = append(posts, post{closedKey, []slack.MsgOption{slack.MsgOptionText(text, false)}})
	}
	for _, p := range posts {
		b.mu.Lock()
		posted := t.posted[p.key]
		b.mu.Unlock()
		if posted {
			continue
		}
		if _, _, err := b.slack.PostMessageContext(ctx, channel, append(p.opts, slack.MsgOptionTS(t.ts))...); err != nil {
			b.logger.ErrorContext(ctx, "post to thread", "run", run, "key", p.key, "error", err)
			continue
		}
		b.mu.Lock()
		t.posted[p.key] = true
		b.mu.Unlock()
	}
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
)

// taskBlocks shows a task with a button for each answer it takes from one click: Approve
// and Reject, or one question's choices. Any other task says to answer in the inbox.
func taskBlocks(task inbox.TaskItem) []slack.Block {
	lines := []string{"*" + escape(cmp.Or(task.Title, task.Step)) + "*"}
	for _, q := range task.Questions {
		lines = append(lines, escape(q.Question))
	}
	for _, tool := range task.Tools {
		args, _ := json.Marshal(tool.Args)
		lines = append(lines, fmt.Sprintf("Tool `%s` with `%s`", escape(tool.Name), escape(string(args))))
	}
	text := truncate(strings.Join(lines, "\n"), maxText)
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
		if len(value) > maxValue {
			buttons = nil
			break
		}
		button := slack.NewButtonBlockElement(fmt.Sprintf("answer-%d", i), string(value), slack.NewTextBlockObject(slack.PlainTextType, truncate(labels[i], 75), false, false))
		if i == 0 && len(task.Questions) == 0 {
			button.Style = slack.StylePrimary
		}
		buttons = append(buttons, button)
	}
	blocks := []slack.Block{slack.NewSectionBlock(slack.NewTextBlockObject(slack.MarkdownType, text, false, false), nil, nil)}
	if len(buttons) == 0 {
		return append(blocks, slack.NewContextBlock("", slack.NewTextBlockObject(slack.PlainTextType, "Answer this in the inbox.", false, false)))
	}
	return append(blocks, slack.NewActionBlock("task", buttons...))
}

// HandleEvent takes a reply in a run's thread to the run, as the person who wrote it.
func (b *Bridge) HandleEvent(ctx context.Context, event slackevents.EventsAPIEvent) {
	msg, ok := event.InnerEvent.Data.(*slackevents.MessageEvent)
	// A reply also sent to the channel, or one with a file, is still a reply. Other subtypes
	// are edits, deletions and messages from bots.
	if !ok || msg.BotID != "" || msg.ThreadTimeStamp == "" || msg.SubType != "" && msg.SubType != "thread_broadcast" && msg.SubType != "file_share" {
		return
	}
	b.mu.Lock()
	run := b.runs[msg.Channel+"/"+msg.ThreadTimeStamp]
	b.mu.Unlock()
	if run == "" {
		return
	}
	// A Slack Connect user's own workspace is user_team.
	person, ok := b.config.person(cmp.Or(msg.UserTeam, event.TeamID), msg.User)
	if !ok {
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, unmapped)
		return
	}
	if msg.Text == "" {
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, "The run takes only text, so it didn't get your file.")
		return
	}
	body := map[string]string{"text": unescape(msg.Text), "id": msg.Channel + "/" + msg.TimeStamp}
	if err := b.inbox.call(ctx, http.MethodPost, runPath(run)+"/messages", person, body, nil); err != nil {
		b.refused(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, "The run didn't take your message", err)
		return
	}
	if err := b.slack.AddReactionContext(ctx, "white_check_mark", slack.NewRefToMessage(msg.Channel, msg.TimeStamp)); err != nil {
		b.logger.WarnContext(ctx, "react to a message", "run", run, "error", err)
	}
}

const unmapped = "Your Slack account isn't mapped to a kworkflow person, so you can read this run but not act on it. Ask an operator to add you to the bridge's people."

// HandleInteraction answers a task from a click on one of its buttons, as the person who
// clicked.
func (b *Bridge) HandleInteraction(ctx context.Context, cb slack.InteractionCallback) {
	if cb.Type != slack.InteractionTypeBlockActions || len(cb.ActionCallback.BlockActions) == 0 {
		return
	}
	channel, thread := cmp.Or(cb.Container.ChannelID, cb.Channel.ID), cmp.Or(cb.Container.ThreadTs, cb.Message.ThreadTimestamp)
	// A Slack Connect user's own workspace is user.team_id.
	person, ok := b.config.person(cmp.Or(cb.User.TeamID, cb.Team.ID), cb.User.ID)
	if !ok {
		b.tell(ctx, channel, thread, cb.User.ID, unmapped)
		return
	}
	var a answer
	if err := json.Unmarshal([]byte(cb.ActionCallback.BlockActions[0].Value), &a); err != nil || a.ID == "" {
		b.logger.WarnContext(ctx, "a button with no answer", "user", cb.User.ID, "error", err)
		return
	}
	var decision engine.Decision
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/tasks/respond", person, a, &decision); err != nil {
		b.refused(ctx, channel, thread, cb.User.ID, "The inbox didn't take your answer", err)
		return
	}
	verb := "rejected"
	switch {
	case len(decision.Answers) > 0:
		var picked []string
		for _, values := range decision.Answers {
			picked = append(picked, strings.Join(values, ", "))
		}
		verb = "answered " + escape(strings.Join(picked, "; "))
	case decision.Approved:
		verb = "approved"
	}
	note := fmt.Sprintf("<@%s> %s.", cb.User.ID, verb)
	// The inbox answers an identical retry as it answered the first, so the bridge says who
	// decided once, in the thread it posted the task to, as TestBridge shows.
	b.mu.Lock()
	t := b.taskThread(a.ID)
	repeat := t != nil && t.posted["answer/"+a.ID]
	if t != nil {
		t.posted["answer/"+a.ID] = true
	}
	b.mu.Unlock()
	switch {
	case repeat:
		b.tell(ctx, channel, thread, cb.User.ID, "This task is already decided.")
	case t == nil:
		b.tell(ctx, channel, thread, cb.User.ID, note)
	default:
		b.say(ctx, t.channel, t.ts, note)
	}
}

// taskThread is the thread the bridge posted task to, or nil. The caller holds b.mu.
func (b *Bridge) taskThread(task string) *thread {
	for _, t := range b.threads {
		if t.posted["task/"+task] {
			return t
		}
	}
	return nil
}

// HandleCommand runs /kw: runs lists the caller's runs, and start starts one.
func (b *Bridge) HandleCommand(ctx context.Context, cmd slack.SlashCommand) {
	reply := func(text string) {
		if err := slack.PostWebhookContext(ctx, cmd.ResponseURL, &slack.WebhookMessage{Text: text, ResponseType: slack.ResponseTypeEphemeral}); err != nil {
			b.logger.ErrorContext(ctx, "answer a command", "command", cmd.Command, "error", err)
		}
	}
	verb, rest, _ := strings.Cut(strings.TrimSpace(cmd.Text), " ")
	if verb != "runs" && verb != "start" {
		reply(fmt.Sprintf("Usage: `%[1]s runs`, or `%[1]s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	person, ok := b.config.person(cmd.TeamID, cmd.UserID)
	if !ok {
		reply(unmapped)
		return
	}
	if verb == "runs" {
		var list struct {
			Runs      []inbox.RunItem
			Truncated bool
		}
		if err := b.inbox.call(ctx, http.MethodGet, "/v1/runs", person, nil, &list); err != nil {
			reply(refusal("The inbox didn't list your runs", err))
			return
		}
		lines := []string{fmt.Sprintf("%d runs, newest first:", len(list.Runs))}
		for _, r := range list.Runs[:min(len(list.Runs), 20)] {
			lines = append(lines, fmt.Sprintf("`%s` %s, started %s", escape(r.ID), strings.ToLower(r.Status), r.Start))
		}
		reply(strings.Join(lines, "\n"))
		return
	}
	target, input, _ := strings.Cut(strings.TrimSpace(rest), " ")
	ns, workflow, ok := strings.Cut(target, "/")
	// A name of dots would leave the path; Kubernetes names have letters or digits.
	if !ok || strings.Contains(workflow, "/") || strings.Trim(ns, ".") == "" || strings.Trim(workflow, ".") == "" {
		reply(fmt.Sprintf("Usage: `%s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	// A retry with the same trigger ID starts no second run, as TestBridge shows.
	body := map[string]any{"input": map[string]any{}, "id": cmd.TriggerID}
	if input = strings.TrimSpace(unescape(input)); input != "" {
		var in map[string]any
		if err := json.Unmarshal([]byte(input), &in); err != nil {
			reply("The input must be one JSON object.")
			return
		}
		body["input"] = in
	}
	var started struct{ ID string }
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(ns)+"/"+url.PathEscape(workflow), person, body, &started); err != nil {
		reply(refusal("The inbox didn't start the run", err))
		return
	}
	reply(fmt.Sprintf("Started run `%s`.", escape(started.ID)))
}

// refused tells user why the inbox refused them, or that it failed.
func (b *Bridge) refused(ctx context.Context, channel, thread, user, what string, err error) {
	b.logger.InfoContext(ctx, "the inbox refused", "action", what, "user", user, "error", err)
	b.tell(ctx, channel, thread, user, refusal(what, err))
}

func refusal(what string, err error) string {
	if ie, ok := errors.AsType[*inboxError](err); ok && ie.status < 500 && ie.message != "" {
		return what + ": " + escape(ie.message) + "."
	}
	return what + ". Try again later."
}

// tell posts text in the thread that only user sees.
func (b *Bridge) tell(ctx context.Context, channel, thread, user, text string) {
	if _, err := b.slack.PostEphemeralContext(ctx, channel, user, slack.MsgOptionText(text, false), slack.MsgOptionTS(thread)); err != nil {
		b.logger.ErrorContext(ctx, "post to a person", "channel", channel, "error", err)
	}
}

func (b *Bridge) say(ctx context.Context, channel, thread, text string) {
	if _, _, err := b.slack.PostMessageContext(ctx, channel, slack.MsgOptionText(text, false), slack.MsgOptionTS(thread)); err != nil {
		b.logger.ErrorContext(ctx, "post to thread", "channel", channel, "error", err)
	}
}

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
