package thread

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/mask"
)

const (
	// workKey starts the key of a post about what an agent does. The task's ID and the number of the first piece of its
	// work that the post shows follow.
	workKey = "work/"
	// maxTools is how many tool calls one post lists, maxInput how many characters of a call's input, and maxName of
	// its name.
	maxTools = 20
	maxInput = 150
	maxName  = 60
	// maxWords and wordsStart bound an agent's words in one post. With the tools they keep the post in one message,
	// which is the only kind that changes (TestTheWorstPostIsOneMessage).
	maxWords   = 2000
	wordsStart = 1800
	// maxWorked is how many tasks the thread remembers the progress of.
	maxWorked = 100
	// workFor is how long one ShowWork runs before the workflow cancels it and starts the next, so that none outlasts a
	// stopping worker (TestNoActivityOutlastsAStoppingWorker).
	workFor = engine.LongestActivity - 30*time.Second
	// stopBy is how soon ShowWork ends at the latest once the workflow cancels it, and heartbeatFor how long it may
	// go without a heartbeat.
	stopBy       = 5 * time.Second
	heartbeatFor = 5 * time.Second
)

// Pace is how fast the posts about an agent's work go out. Read is how often a task is read, Change how often a post
// changes at most, and Post how often a new one comes.
type Pace struct{ Read, Change, Post time.Duration }

func (p Pace) withDefaults() Pace {
	return Pace{Read: cmp.Or(p.Read, 5*time.Second), Change: cmp.Or(p.Change, 10*time.Second), Post: cmp.Or(p.Post, time.Minute)}
}

// WorkCall shows what the agents at Tasks do for Run, whose current step Title names. Shown is how much of each
// task's kagent.Task.Work other posts have, by the task's ID.
type WorkCall struct {
	Run   string
	Title string
	Tasks []engine.AgentTask
	Shown map[string]int `json:",omitempty"`
}

// showing is a task as its posts show it. The newest post is message, with the work from number from to until.
type showing struct {
	engine.AgentTask
	from, until int
	message     string
	digest      string
	changed     time.Time
	// retry is when the chat service lets us try again, and unsure the SendBy of a try whose answer was lost.
	retry, unsure time.Time
	// ended says that the task waits or is over, and done that its posts show all of its work.
	ended, done bool
}

type workShow struct {
	a      *Activities
	c      Call[WorkCall]
	tasks  []*showing
	posted time.Time
	quiet  bool
	// read says that the posts of an earlier try were looked for.
	read bool
	// again says that a try before this one may have posted.
	again bool
	warn  func(string, ...any)
}

// ShowWork posts what the agents of c.Call.Tasks write and which tools they use, and changes the newest post of each,
// until they all wait or end, or the workflow cancels it. It returns the next Shown. The agent's words stay out of
// Temporal's history.
//
// It heartbeats on its own, so that no call to the chat service or to kagent can make Temporal lose it
// (TestAHungCallDoesNotHoldUpTheWork). After a failure Temporal calls it again. It reads the thread for the newest post
// of each task, and goes on with that, and its first post asks the bridge to look for one that a lost answer hid
// (TestAWorkerThatDiesBetweenAPostAndItsAnswer).
func (a *Activities) ShowWork(ctx context.Context, c Call[WorkCall]) (map[string]int, error) {
	log := activity.GetLogger(ctx)
	return a.showWork(ctx, c, activity.GetInfo(ctx).Attempt > 1, func() { activity.RecordHeartbeat(context.WithoutCancel(ctx)) }, log.Warn)
}

func (a *Activities) showWork(ctx context.Context, c Call[WorkCall], again bool, heartbeat func(), warn func(string, ...any)) (map[string]int, error) {
	w := &workShow{a: a, c: c, again: again, warn: warn}
	for _, task := range c.Call.Tasks {
		w.tasks = append(w.tasks, &showing{AgentTask: task, from: c.Call.Shown[task.ID]})
	}
	if a.ReadTask == nil || len(c.Call.Tasks) == 0 {
		return w.shown(), nil
	}
	beating, stopBeating := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBeating()
	go func() {
		for tick := time.NewTicker(time.Second); ; {
			select {
			case <-tick.C:
				heartbeat()
			case <-beating.Done():
				return
			}
		}
	}()
	look := time.NewTicker(a.Pace.withDefaults().Read)
	defer look.Stop()
	for {
		last := false
		select {
		case <-look.C:
		case <-ctx.Done():
			last = true
		}
		var ended bool
		func() {
			// A look that the cancel finds under way ends, and the last one works after it. None takes longer than stopBy.
			lookCtx := ctx
			if last {
				lookCtx = context.WithoutCancel(ctx)
			}
			lookCtx, stop := context.WithTimeout(lookCtx, stopBy)
			defer stop()
			ended = w.look(lookCtx, last)
		}()
		if last || ended {
			return w.shown(), nil
		}
		w.quiet = true
	}
}

func (w *workShow) shown() map[string]int {
	out := map[string]int{}
	for _, s := range w.tasks {
		out[s.ID] = s.from
	}
	return out
}

// look shows what is new, and says whether no agent works any more.
func (w *workShow) look(ctx context.Context, last bool) bool {
	if !w.read && !w.recover(ctx) {
		return false
	}
	ended := true
	for _, s := range w.tasks {
		if s.done {
			continue
		}
		task, err := w.a.ReadTask(ctx, s.AgentTask)
		if err != nil {
			w.warn("read a task of a run", "run", w.c.Call.Run, "error", err)
			ended = false
			continue
		}
		state := task.Status.State
		s.ended = state.IsTerminal() || state == kagent.StateInputRequired
		work := saved(task.Work())
		w.show(ctx, s, work, last && !s.ended)
		s.done = s.ended && s.from >= len(work)
		ended = ended && s.done
	}
	return ended
}

// recover reads the thread for the newest post of each task, which a try before this one made. A task goes on with
// that post when the workflow doesn't have it as done, which is when Shown is at most where the post begins. It
// says whether the thread could be read.
func (w *workShow) recover(ctx context.Context) bool {
	since := w.c.Call.Tasks[0].Began
	for _, s := range w.tasks {
		if s.Began.Before(since) {
			since = s.Began
		}
	}
	found := map[string]chat.Message{}
	read := chat.ReadCall{Place: w.c.Place, Since: since}
	for {
		page, ok := do(w.callContext(ctx), w.a, "read thread", Call[chat.ReadCall]{Place: w.c.Place, Call: read, Cause: w.c.Cause}, (*chat.Client).ReadThread)
		switch {
		case !ok || page.Outcome == chat.Refused:
			w.read = true
			return true
		case page.Outcome != chat.Done:
			return false
		}
		for _, m := range page.Messages {
			if id, _, ok := workKeyOf(m.Key); ok && m.Person == nil && m.Run == w.c.Call.Run {
				found[id] = m
			}
		}
		if page.Next == "" {
			break
		}
		read.Cursor = page.Next
	}
	for _, s := range w.tasks {
		if m, ok := found[s.ID]; ok {
			if _, from, _ := workKeyOf(m.Key); from >= s.from {
				s.from, s.message = from, m.ID
			}
		}
	}
	w.read = true
	if w.again {
		w.posted = time.Now()
	}
	return true
}

// workKeyOf is the task and the first piece of work of a post with key.
func workKeyOf(key string) (task string, from int, ok bool) {
	rest, ok := strings.CutPrefix(key, workKey)
	if !ok {
		return "", 0, false
	}
	i := strings.LastIndex(rest, "/")
	if i < 0 {
		return "", 0, false
	}
	from, err := strconv.Atoi(rest[i+1:])
	return rest[:i], from, err == nil
}

// callContext puts the calls after the first of a ShowWork in no sampled trace, so that one call every few seconds
// leaves none (TestAWorkLeavesOneTrace).
func (w *workShow) cause() string {
	if w.quiet {
		return ""
	}
	return w.c.Cause
}

func (w *workShow) callContext(ctx context.Context) context.Context {
	if !w.quiet {
		return ctx
	}
	sc := spanContext(w.c.Cause)
	if !sc.IsValid() {
		sc = trace.SpanContextFromContext(ctx)
	}
	return trace.ContextWithRemoteSpanContext(ctx, sc.WithTraceFlags(sc.TraceFlags().WithSampled(false)))
}

// saved is work without the text at its end. That is the step's answer, or not whole yet.
func saved(work []kagent.Work) []kagent.Work {
	for len(work) > 0 && work[len(work)-1].Call == nil {
		work = work[:len(work)-1]
	}
	return work
}

// show brings the posts of s up to date with work. With pause, the workflow wants the last post whole, so what runs
// now goes to the next ShowWork, below what comes in between.
func (w *workShow) show(ctx context.Context, s *showing, work []kagent.Work, pause bool) {
	pace := w.a.Pace.withDefaults()
	to := len(work)
	if i := slices.IndexFunc(work[min(s.from, to):], func(w kagent.Work) bool { return w.Call != nil && !w.Call.Done }); pause && i >= 0 {
		to = s.from + i
	}
	final := s.ended || pause
	if pause && s.message == "" && !slices.ContainsFunc(work[min(s.from, to):to], func(w kagent.Work) bool { return w.Call != nil }) {
		return // The words come with the call that they are about.
	}
	for s.from < to {
		end, recent := to, time.Since(w.posted) < pace.Post
		// A text after a call begins a new stretch, which gets a post of its own unless there was one just now.
		for i := max(s.from+1, s.until); i < to && !recent; i++ {
			if work[i].Call == nil && work[i-1].Call != nil {
				end = i
				break
			}
		}
		closes := end < to || final
		if recent && s.message == "" && !closes {
			return
		}
		shows := w.put(ctx, s, work, end, closes)
		if !closes || !shows {
			return
		}
		s.from, s.until, s.message, s.digest = end, 0, "", ""
	}
	if pause && s.message != "" && s.from < len(work) {
		// The post begins with the call that still runs, so that call stays in it.
		w.put(ctx, s, work, s.from+1, true)
		s.from, s.until, s.message, s.digest = s.from+1, 0, "", ""
	}
}

// put has the newest post of s show work from s.from to end, and says whether it does.
func (w *workShow) put(ctx context.Context, s *showing, work []kagent.Work, end int, closes bool) bool {
	now := time.Now()
	if now.Before(s.retry) {
		return false
	}
	post := chat.Post{Key: fmt.Sprint(workKey, s.ID, "/", s.from), Run: w.c.Call.Run, Parts: w.parts(s, work[s.from:end], now, closes)}
	digest := digestOf(post)
	if s.message != "" && (s.digest == digest || !closes && now.Sub(s.changed) < w.a.Pace.withDefaults().Change) {
		return s.digest == digest
	}
	try := chat.Attempt{SendBy: now.Add(stopBy), Unsure: s.unsure}
	if s.message == "" && w.again && s.unsure.IsZero() {
		try.Unsure = now
	}
	var out chat.Result
	ctx = w.callContext(ctx)
	if s.message == "" {
		posted, _ := do(ctx, w.a, "post", Call[chat.PostCall]{Place: w.c.Place, Call: chat.PostCall{Attempt: try, Place: w.c.Place, Post: post}, Cause: w.cause()}, (*chat.Client).Post)
		if out = posted.Result; out.Outcome == chat.Done && len(posted.Messages) == 1 {
			s.message, w.posted, w.quiet = posted.Messages[0], now, true
			if !try.Unsure.IsZero() {
				digest = "" // It can be a post of an earlier try, with other words.
			}
		} else if out.Outcome == chat.Done {
			out = chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}
		}
	} else {
		out, _ = do(ctx, w.a, "change", Call[chat.ChangeCall]{Place: w.c.Place, Call: chat.ChangeCall{Attempt: try, Place: w.c.Place, Message: s.message, Post: post}, Cause: w.cause()}, (*chat.Client).Change)
	}
	switch out.Outcome {
	case chat.Done:
		s.digest, s.changed, s.unsure, s.until = digest, now, time.Time{}, end
		return true
	case chat.Uncertain:
		s.unsure = try.SendBy
		s.retry = now.Add(cmp.Or(out.Wait, w.a.Pace.withDefaults().Read))
	case chat.Later:
		s.retry = now.Add(cmp.Or(out.Wait, w.a.Pace.withDefaults().Read))
	case chat.Refused:
		// The next stretch gets a post of its own, and the run goes on.
		w.warn("the chat service refused a post of a run's work", "run", w.c.Call.Run, "post", post.Key, "reason", out.Reason)
		s.from, s.until, s.message, s.digest, s.unsure = end, 0, "", "", time.Time{}
	}
	return false
}

// parts is the post of s about work: a line that names the piece of work where a reader needs it, the agent's words,
// and under them its tool calls. Everything the agent wrote has its secrets hidden before anything is cut, because a
// cut can leave the start of one that nothing recognizes (TestASecretOverTheLimitStaysHidden).
func (w *workShow) parts(s *showing, work []kagent.Work, now time.Time, closes bool) []chat.Part {
	var said []string
	var tools []chat.Tool
	for _, item := range work {
		if item.Call == nil {
			said = append(said, item.Text)
			continue
		}
		mark := chat.Working
		switch {
		case item.Call.Failed:
			mark = chat.Failed
		case item.Call.Done:
			mark = chat.Did
		case closes:
			mark = chat.ToDo
		}
		tools = append(tools, chat.Tool{Name: oneLine(item.Call.Name, maxName), Input: oneLine(mask.Secrets(item.Call.Input), maxInput), Mark: mark})
	}
	var parts []chat.Part
	if s.from == 0 || len(w.tasks) > 1 {
		began := s.Began
		if began.IsZero() {
			began = now
		}
		parts = append(parts, chat.Part{Line: append(line{strong(w.c.Call.Title), raw(" · ")}, timed("started", began, now)...), Small: true})
	}
	if len(said) > 0 {
		parts = append(parts, chat.Part{Markdown: engine.Excerpt(mask.Secrets(strings.Join(said, "\n\n")), maxWords, wordsStart), Quote: true})
	}
	if before := max(0, len(tools)-maxTools); len(tools) > 0 {
		parts = append(parts, chat.Part{Tools: tools[before:], Before: before})
	}
	return parts
}

// oneLine is text on one line with at most n characters.
func oneLine(text string, n int) string {
	r := []rune(strings.Join(strings.Fields(text), " "))
	if len(r) > n {
		r = append(r[:n-1], '…')
	}
	return string(r)
}

// workTasks are the tasks of the agents that work on the run's current step, when its thread shows their work.
func (t *thread) workTasks() []engine.AgentTask {
	if t.unread || t.run == nil || t.run.Detail != ir.DetailFull || !t.Closed.IsZero() || t.over() || t.run.Stopping {
		return nil
	}
	step := t.run.Current()
	if step == nil || step.Agents == 0 || step.ToolCalls == nil {
		return nil
	}
	return step.ToolCalls.Tasks
}

// followWork shows the work of the agents of the run's current step, in posts below the latest message. After a message of
// a person or a post of the thread's own, the work goes on below it (TestAThreadShowsTheWorkOfAFullRun).
func (t *thread) followWork(ctx workflow.Context) {
	var a *Activities
	var started []engine.AgentTask
	for t.begin(ctx, func() bool { return len(t.workTasks()) > 0 && t.runAt.After(t.settled) && len(t.Posts) == 0 }) {
		started = slices.Clone(t.workTasks())
		wrote, sent := t.Wrote, t.sent
		t.watching = true
		watch, stop := workflow.WithCancel(ctx)
		options := workflow.ActivityOptions{StartToCloseTimeout: engine.LongestActivity, HeartbeatTimeout: heartbeatFor, WaitForCancellation: true,
			RetryPolicy: &temporal.RetryPolicy{InitialInterval: 5 * time.Second, MaximumInterval: time.Minute}}
		shown := workflow.ExecuteActivity(workflow.WithActivityOptions(watch, options), a.ShowWork,
			Call[WorkCall]{Place: t.in.Place, Call: WorkCall{Run: t.Run, Title: named(t.run.Descriptions, t.run.Current().Name), Tasks: started, Shown: t.Worked}, Cause: t.cause})
		_, _ = workflow.AwaitWithTimeout(ctx, workFor, func() bool {
			now := t.workTasks()
			return shown.IsReady() || t.stopping || len(now) == 0 || t.Wrote != wrote || t.sent != sent || !slices.EqualFunc(now, started, func(a, b engine.AgentTask) bool { return a.ID == b.ID })
		})
		if shown.IsReady() {
			// The run says soon that the turn is over. Until a read shows more work, there is none.
			t.settled = t.runAt
			readSoon(ctx, &t.readRun)
		}
		stop()
		var now map[string]int
		if err := shown.Get(ctx, &now); err == nil {
			t.Worked = now
		} else if ctx.Err() == nil {
			workflow.GetLogger(ctx).Warn("show a run's work", "run", t.Run, "error", err)
		}
		t.watching = false
		t.busy--
	}
}

// holds says that the posts wait until the agent's last work shows, because a question or the end comes after it.
func (t *thread) holds() bool { return t.watching && len(t.workTasks()) == 0 }
