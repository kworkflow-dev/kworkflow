package thread

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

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
	// lookahead is how many bytes after the ones that a post shows are masked with them.
	lookahead = 4096
	// maxAgents is how many agents of a step a thread shows, the first to tell their tasks. A message that several of
	// them share is not built (TestAThreadShowsFewAgents).
	maxAgents = 5
	// lookFor is how long one look takes at most, and lateBy how late a look may begin before the one that came
	// before it is taken to have died.
	lookFor = 10 * time.Second
	lateBy  = 20 * time.Second
	// lastLookFor is how long the thread's posts wait for the last look at an agent's work (TestAnApprovalIsNotHeldUp), and
	// lingerFor how long that look goes on trying after that, because the chat service limits it or kagent doesn't answer, unless
	// the thread is over.
	lastLookFor = 8 * time.Second
	lingerFor   = 2 * time.Minute
	// newAgentsEvery is how many looks pass between two searches for an agent that began while others work. A step
	// with parts, which start agents later and a moment apart, searches at each look while fewer than maxAgents work
	// (TestAnAgentThatBeginsLaterShows, TestTwoAgentsThatBeginTogetherShow).
	newAgentsEvery = 12
)

// workOptions have Temporal call ShowWork again after each look, which adds no history and holds no worker's slot
// meanwhile. A look that dies is called again too, with the state of the one before.
var workOptions = workflow.ActivityOptions{StartToCloseTimeout: lateBy + 5*time.Second, WaitForCancellation: true,
	RetryPolicy: &temporal.RetryPolicy{InitialInterval: 5 * time.Second, MaximumInterval: time.Minute}}

// Pace is how fast the posts about an agent's work go out. Read is how often a task is read, Change how often a post
// changes at most, and Post how often a new one comes in a thread.
type Pace struct{ Read, Change, Post time.Duration }

func (p Pace) withDefaults() Pace {
	return Pace{Read: cmp.Or(p.Read, 5*time.Second), Change: cmp.Or(p.Change, 10*time.Second), Post: cmp.Or(p.Post, time.Minute)}
}

// WorkCall shows what the agents of Run's step Step do. Title says what the step is. Shown is how much of each
// task's kagent.Task.Work other posts have, by the task's ID. A new post takes the thread's status away, so Status is
// what the thread says again after it while the agent works (TestAStatusComesBackAfterAPost).
type WorkCall struct {
	Run    string
	Step   string
	Title  string
	Status string
	Shown  map[string]int `json:",omitempty"`
}

// workState is what a look hands to the next in its heartbeat: IDs, numbers and times. None of the agent's words.
type workState struct {
	Tasks []*taskWork
	// Due is when the next look is due.
	Due time.Time
	// Unread says that the posts of an earlier look may be missing here: it died, or an earlier ShowWork ended.
	Unread bool
	// Parts says that the step is a parallel or a forEach.
	Parts bool
}

// taskWork is a task as its posts show it. The newest post is Message, with the work from number From to Until.
type taskWork struct {
	engine.AgentTask
	From, Until     int
	Message, Digest string
	// Changed is when the newest post changed, and Posted when it came. The pace of new posts is for each task
	// (TestAThreadShowsFewAgents).
	Changed, Posted time.Time
	// Retry is when the chat service lets us try again, and Unsure the SendBy of a try whose answer was lost.
	Retry, Unsure time.Time
	// Ended says that the task waits or is over, and Done that its posts show all of its work.
	Ended, Done bool
	// Lost says that an earlier ShowWork may have posted for the task, and its post is not in the thread yet.
	Lost bool
}

func (st *workState) shown() map[string]int {
	out := map[string]int{}
	for _, s := range st.Tasks {
		out[taskRef(s.AgentTask)] = s.From
	}
	return out
}

func (st *workState) active() (n int) {
	for _, s := range st.Tasks {
		if !s.Done {
			n++
		}
	}
	return n
}

type workShow struct {
	a     *Activities
	c     Call[WorkCall]
	st    *workState
	pace  Pace
	quiet bool
	died  bool
	warn  func(string, ...any)
}

// ShowWork posts what the agents of c.Call.Step write and which tools they use, and changes the newest post of each.
// It makes one look and then has Temporal call it again, as ShowStatus does, until all that the agents did shows. Its
// state is in the heartbeat. The agent's words stay out of Temporal's history.
//
// A look that begins long after it was due follows a dead one, so it reads the thread for the newest post of each task,
// and its first post asks the bridge to look for one that a lost answer hid (TestAWorkerThatDiesBetweenAPostAndItsAnswer).
func (a *Activities) ShowWork(ctx context.Context, c Call[WorkCall]) (map[string]int, error) {
	info := activity.GetInfo(ctx)
	var st workState
	if info.Attempt > 1 && activity.HasHeartbeatDetails(ctx) && activity.GetHeartbeatDetails(ctx, &st) != nil {
		st = workState{}
	}
	wait, done := a.look(ctx, c, &st, int(info.Attempt), activity.GetLogger(ctx).Warn)
	activity.RecordHeartbeat(context.WithoutCancel(ctx), st)
	if done || ctx.Err() != nil {
		return st.shown(), nil
	}
	return nil, temporal.NewApplicationErrorWithOptions("the agent may still work", "Again", temporal.ApplicationErrorOptions{NextRetryDelay: wait, Category: temporal.ApplicationErrorCategoryBenign})
}

// look makes the look number attempt of a ShowWork. It says how long to wait for the next, and whether all shows.
func (a *Activities) look(ctx context.Context, c Call[WorkCall], st *workState, attempt int, warn func(string, ...any)) (wait time.Duration, done bool) {
	pace := a.Pace.withDefaults()
	if a.ReadTask == nil || a.Tasks == nil {
		return 0, true
	}
	ctx, stop := context.WithTimeout(ctx, lookFor)
	defer stop()
	// A look after the first calls in no sampled trace (TestAWorkLeavesOneTrace).
	w := &workShow{a: a, c: c, st: st, pace: pace, quiet: attempt > 1, warn: warn}
	if attempt > 1 && (st.Due.IsZero() || time.Now().After(st.Due.Add(lateBy))) {
		st.Unread, w.died = true, true
	}
	st.Due = time.Now().Add(pace.Read)
	if len(st.Tasks) == 0 {
		if added, err := w.more(ctx); err != nil || !added {
			return pace.Read, false
		}
	}
	if st.Unread && !w.recover(ctx) {
		return pace.Read, false
	}
	for _, s := range st.Tasks {
		if !s.Done {
			w.look(ctx, s)
		}
	}
	wait = pace.Read
	if st.active() < maxAgents && (st.active() == 0 || st.Parts || attempt%newAgentsEvery == 0) {
		if added, err := w.more(ctx); err == nil && !added && st.active() == 0 {
			return 0, true
		}
	}
	for _, s := range st.Tasks {
		if !s.Done && s.Retry.After(time.Now()) {
			wait = max(wait, time.Until(s.Retry))
		}
	}
	st.Due = time.Now().Add(wait)
	return wait, false
}

// more adds the agents of the step that the state lacks, up to maxAgents at work, and says whether there are any.
func (w *workShow) more(ctx context.Context) (added bool, err error) {
	found, err := w.a.Tasks(ctx, w.c.Call.Run)
	if err != nil {
		w.warn("read the tasks of a run", "run", w.c.Call.Run, "error", err)
		return false, err
	}
	if found.Step != w.c.Call.Step {
		return false, nil
	}
	w.st.Parts = found.Parts
	for _, task := range found.Tasks {
		if w.st.active() >= maxAgents || slices.ContainsFunc(w.st.Tasks, func(s *taskWork) bool { return taskRef(s.AgentTask) == taskRef(task) }) {
			continue
		}
		from, known := w.c.Call.Shown[taskRef(task)]
		w.st.Tasks = append(w.st.Tasks, &taskWork{AgentTask: task, From: from, Lost: known})
		w.st.Unread = true
		added = true
	}
	return added, nil
}

// look reads s's task and shows what is new.
func (w *workShow) look(ctx context.Context, s *taskWork) {
	task, err := w.a.ReadTask(ctx, s.AgentTask)
	if err != nil {
		w.warn("read a task of a run", "run", w.c.Call.Run, "error", err)
		return
	}
	state := task.Status.State
	s.Ended = state.IsTerminal() || state == kagent.StateInputRequired
	work := saved(task.Work())
	w.show(ctx, s, work)
	s.Done = s.Ended && s.From >= len(work)
}

// callChat is a call to the chat service in the trace of what started ShowWork, or in none after the first look.
func callChat[In, Out any](ctx context.Context, w *workShow, name string, in In, send func(*chat.Client, context.Context, In) Out) (Out, bool) {
	c := Call[In]{Place: w.c.Place, Call: in, Cause: w.c.Cause}
	if w.quiet {
		ctx, c.Cause = unsampled(ctx, w.c.Cause), ""
	}
	return do(ctx, w.a, name, c, send)
}

// recover reads the thread for the newest post of each task, which a look before this one made. A task goes on with
// that post when the workflow doesn't have it as done, which is when Shown is at most where the post begins. A task
// without a post may have one that the chat service doesn't show yet.
func (w *workShow) recover(ctx context.Context) bool {
	since := time.Now()
	for _, s := range w.st.Tasks {
		if !s.Done && s.Began.Before(since) {
			since = s.Began
		}
	}
	type newest struct {
		message string
		from    int
	}
	found := map[string]newest{}
	read := chat.ReadCall{Place: w.c.Place, Since: since}
	for {
		page, ok := callChat(ctx, w, "read thread", read, (*chat.Client).ReadThread)
		switch {
		case !ok || page.Outcome == chat.Refused:
			w.st.Unread = false
			return true
		case page.Outcome != chat.Done:
			return false
		}
		for _, m := range page.Messages {
			if id, from, ok := workKeyOf(m.Key); ok && m.Person == nil && m.Run == w.c.Call.Run {
				found[id] = newest{m.ID, from}
				for _, s := range w.st.Tasks {
					if taskRef(s.AgentTask) == id && m.At.After(s.Posted) {
						s.Posted = m.At
					}
				}
			}
		}
		if page.Next == "" {
			break
		}
		read.Cursor = page.Next
	}
	for _, s := range w.st.Tasks {
		if n, ok := found[taskRef(s.AgentTask)]; ok {
			if n.from >= s.From {
				s.From, s.Message = n.from, n.message
			}
		} else if !s.Done && s.Message == "" && (s.Lost || w.died) {
			s.Unsure = time.Now()
		}
	}
	w.st.Unread = false
	return true
}

// taskRef names a task by its namespace, agent and ID, because a task's ID is only unique on its kagent server
// (TestTwoAgentsWithTheSameTaskID).
func taskRef(t engine.AgentTask) string { return t.Namespace + "/" + t.Agent + "/" + t.ID }

// workKeyOf is the task and the first piece of work of a post with key.
func workKeyOf(key string) (task string, from int, ok bool) {
	rest, ok := strings.CutPrefix(key, workKey)
	i := strings.LastIndex(rest, "/")
	if i < 0 {
		return "", 0, false
	}
	from, err := strconv.Atoi(rest[i+1:])
	return rest[:i], from, ok && err == nil
}

// saved is work without the text at its end. That is the step's answer, or not whole yet.
func saved(work []kagent.Work) []kagent.Work {
	for len(work) > 0 && work[len(work)-1].Call == nil {
		work = work[:len(work)-1]
	}
	return work
}

// show brings the posts of s up to date with work. A post stays open while a call in it runs, so that the call shows
// how it ended there, whatever came between. A stretch of work after a call gets a post of its own once a minute has
// passed since the thread's last, and else joins the newest.
func (w *workShow) show(ctx context.Context, s *taskWork, work []kagent.Work) {
	to := len(work)
	for s.From < to {
		end, recent := to, time.Since(s.Posted) < w.pace.Post
		running := false
		for i := s.From; i < to && !recent; i++ {
			running = running || work[i].Call != nil && !work[i].Call.Done
			if s.Message != "" && i >= max(s.From+1, s.Until) && !running && work[i].Call == nil && work[i-1].Call != nil {
				end = i
				break
			}
		}
		closes := end < to || s.Ended
		if s.Message == "" && recent {
			return
		}
		shows := w.put(ctx, s, work, end, closes)
		if !closes || !shows {
			return
		}
		s.From, s.Until, s.Message, s.Digest = end, 0, "", ""
	}
}

// put has the newest post of s show work from s.From to end, and says whether it does.
func (w *workShow) put(ctx context.Context, s *taskWork, work []kagent.Work, end int, closes bool) bool {
	now := time.Now()
	if now.Before(s.Retry) {
		return false
	}
	post := chat.Post{Key: fmt.Sprint(workKey, taskRef(s.AgentTask), "/", s.From), Run: w.c.Call.Run, Parts: w.parts(s, work[s.From:end], now, closes)}
	digest := digestOf(post)
	if s.Message != "" && (s.Digest == digest || !closes && now.Sub(s.Changed) < w.pace.Change) {
		return s.Digest == digest
	}
	try := chat.Attempt{SendBy: now.Add(lookFor), Unsure: s.Unsure}
	var out chat.Result
	if s.Message == "" {
		posted, _ := callChat(ctx, w, "post", chat.PostCall{Attempt: try, Place: w.c.Place, Post: post}, (*chat.Client).Post)
		if out = posted.Result; out.Outcome == chat.Done {
			s.Message, s.Posted = posted.Messages[0], now
			if !s.Ended {
				callChat(ctx, w, "status", chat.StatusCall{Place: w.c.Place, Text: w.c.Call.Status}, (*chat.Client).Status)
			}
			if !try.Unsure.IsZero() {
				digest = "" // It can be a post of an earlier try, with other words.
			}
		}
	} else {
		out, _ = callChat(ctx, w, "change", chat.ChangeCall{Attempt: try, Place: w.c.Place, Message: s.Message, Post: post}, (*chat.Client).Change)
	}
	switch out.Outcome {
	case chat.Done:
		s.Digest, s.Changed, s.Unsure, s.Until = digest, now, time.Time{}, end
		return true
	case chat.Uncertain:
		s.Unsure = try.SendBy
		s.Retry = now.Add(cmp.Or(out.Wait, w.pace.Read))
	case chat.Later:
		s.Retry = now.Add(cmp.Or(out.Wait, w.pace.Read))
	case chat.Refused:
		// The next stretch gets a post of its own, and the run goes on.
		w.warn("the chat service refused a post of a run's work", "run", w.c.Call.Run, "post", post.Key, "reason", out.Reason)
		s.From, s.Until, s.Message, s.Digest, s.Unsure = end, 0, "", "", time.Time{}
	}
	return false
}

// parts is the post of s about work: a line that names the piece of work where a reader needs it, the agent's words,
// and under them its tool calls. The secrets in everything the agent wrote are hidden before
// anything is cut, so that a cut can't leave the start of one that nothing recognizes. TestASecretOverTheLimitStaysHidden
// cuts at each place around the limit.
func (w *workShow) parts(s *taskWork, work []kagent.Work, now time.Time, closes bool) []chat.Part {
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
		tools = append(tools, chat.Tool{Name: item.Call.Name, Input: item.Call.Input, Mark: mark})
	}
	var parts []chat.Part
	if s.From == 0 || w.st.active() > 1 {
		parts = append(parts, chat.Part{Line: append(line{strong(w.c.Call.Title), raw(" · ")}, timed("started", s.Began, now)...), Small: true})
	}
	if len(said) > 0 {
		parts = append(parts, chat.Part{Markdown: engine.Excerpt(hiding(strings.Join(said, "\n\n"), maxWords), maxWords, wordsStart), Quote: true})
	}
	if before := max(0, len(tools)-maxTools); len(tools) > 0 {
		for i := before; i < len(tools); i++ {
			tools[i].Name, tools[i].Input = oneLine(hiding(tools[i].Name, maxName), maxName), oneLine(hiding(tools[i].Input, maxInput), maxInput)
		}
		parts = append(parts, chat.Part{Tools: tools[before:], Before: before})
	}
	return parts
}

// hiding is the start of text without its secrets, with the n characters that show and some more, so that a secret
// that starts in them is whole. A look masks no more than what the post shows, however much the agent wrote
// (TestAPostMasksOnlyWhatItShows).
func hiding(text string, n int) string {
	return mask.Secrets(text[:min(len(text), n+lookahead)])
}

// oneLine is text on one line with at most n characters.
func oneLine(text string, n int) string {
	r := []rune(strings.Join(strings.Fields(text), " "))
	if len(r) > n {
		r = append(r[:n-1], '…')
	}
	return string(r)
}

// working says which step the thread shows the agents of: the run's current step, when its Workflow asks for
// conversation.detail full and agents work on it.
func (t *thread) working() (step string, ok bool) {
	if t.unread() || t.run == nil || t.run.Detail != ir.DetailFull || !t.Closed.IsZero() || t.over() || t.run.Stopping {
		return "", false
	}
	now := t.run.Current()
	if now == nil || now.Agents == 0 {
		return "", false
	}
	return now.Name, true
}

// followWork shows the work of the agents of the run's current step. The thread's posts wait for the last look at that
// work for lastLookFor, and the look goes on after that for lingerFor if the chat service or kagent holds it up.
func (t *thread) followWork(ctx workflow.Context) {
	var a *Activities
	var step string
	for t.begin(ctx, func() bool {
		now, ok := t.working()
		step = now
		return ok && t.runAt.After(t.settled) && len(t.Posts) == 0
	}) {
		watch, stop := workflow.WithCancel(ctx)
		// The posts hold from the start, so the last work comes above a question (TestTheQuestionComesAfterTheLastWork).
		t.holding = true
		shown := workflow.ExecuteActivity(workflow.WithActivityOptions(watch, workOptions), a.ShowWork,
			Call[WorkCall]{Place: t.in.Place, Call: WorkCall{Run: t.Run, Step: step, Title: named(t.run.Descriptions, step), Status: statusWorking + named(t.run.Descriptions, step), Shown: t.Worked}, Cause: t.cause})
		_ = workflow.Await(ctx, func() bool {
			now, ok := t.working()
			return shown.IsReady() || t.stopping || !ok || now != step
		})
		if !shown.IsReady() && !t.stopping {
			_, _ = workflow.AwaitWithTimeout(ctx, lastLookFor, shown.IsReady)
		}
		t.holding = false
		if !shown.IsReady() && !t.stopping && t.Closed.IsZero() && !t.over() {
			_, _ = workflow.AwaitWithTimeout(ctx, lingerFor-lastLookFor, func() bool {
				_, next := t.working()
				return shown.IsReady() || t.stopping || next || !t.Closed.IsZero()
			})
		}
		if shown.IsReady() {
			// The run says at its next read whether another turn began.
			t.settled = t.runAt
		}
		stop()
		var now map[string]int
		if err := shown.Get(ctx, &now); err == nil {
			if t.Worked == nil {
				t.Worked = map[string]int{}
			}
			maps.Copy(t.Worked, now)
		} else if ctx.Err() == nil {
			workflow.GetLogger(ctx).Warn("show a run's work", "run", t.Run, "error", err)
		}
		if text, _ := t.atWork(); text == "" {
			t.stale, t.status = true, true
		}
		t.busy--
	}
}
