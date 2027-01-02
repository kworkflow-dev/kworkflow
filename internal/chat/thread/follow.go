package thread

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// followRun reads the run after each signal, and slowly without one. The run signals before it is over and before
// the inbox lists a new task, so a second read follows (TestWhatTheInboxShowsLate).
func (t *thread) followRun(ctx workflow.Context) {
	for t.begin(ctx, func() bool { return t.readRun && t.Run != "" }) {
		signaled, slow := t.runSignaled, t.slow
		t.readRun, t.runSignaled, t.slow = false, false, false
		t.see(ctx, retried)
		if t.opening() || slow && t.About != "" && !t.known() {
			// An opener that ended tells nobody any more (TestAnOpenerThatEndsBeforeItTells).
			t.askOpener(ctx)
		}
		if signaled && t.Closed.IsZero() {
			readSoon(ctx, &t.readRun)
		}
		t.busy--
	}
}

// see reads the run, and says whether that worked.
func (t *thread) see(ctx workflow.Context, options workflow.ActivityOptions) bool {
	var a *Activities
	var seen RunSeen
	began := workflow.Now(ctx)
	err := t.await(ctx, workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), a.ReadRun, Call[RunCall]{Place: t.in.Place, Call: RunCall{Run: t.Run, Digest: t.digest}, Cause: t.cause}), &seen, &t.runUnread)
	t.runUnread = err != nil || seen.Outcome != chat.Done
	t.denied = seen.Outcome != chat.Done && final(seen.Reason)
	switch {
	case !t.runUnread:
		t.failedAt = time.Time{}
	case t.failedAt.IsZero():
		t.failedAt = began
	}
	if err != nil {
		return false
	}
	if seen.Outcome != chat.Done {
		t.refused(ctx, seen.Reason, began)
		return t.over()
	}
	if began.Before(t.runAt) {
		// The other of two reads at once began later.
		return true
	}
	if seen.Run != nil {
		t.run, t.digest, t.stirred = seen.Run, seen.Digest, true
	}
	t.asker = seen.Asker
	t.settleAt(began)
	if t.run.Close != nil {
		t.Closed = *t.run.Close
	}
	t.runAt, t.refusedAt, t.decide = began, time.Time{}, true
	return true
}

// await waits for read, and has unread say when that takes unreadFor.
func (t *thread) await(ctx workflow.Context, read workflow.Future, seen any, unread *bool) error {
	// AwaitWithTimeout would leave its timer to fire after each read, which costs the thread history.
	timing, stop := workflow.WithCancel(ctx)
	defer stop()
	late := workflow.NewTimer(timing, unreadFor)
	if workflow.Await(ctx, func() bool { return read.IsReady() || late.IsReady() }) == nil && !read.IsReady() {
		*unread = true
	}
	return read.Get(ctx, seen)
}

// final says that the thread gives its run up when why refuses each read for as long as loseAfter
// (TestARunThatNobodyMayRead).
func final(why chat.Reason) bool {
	return why == chat.Gone || why == chat.Forbidden || why == chat.PersonRefused || why == chat.NotShown
}

// refused notes that the thread may not read its run. One that ended long ago isn't listed any more,
// and people still write in its thread.
func (t *thread) refused(ctx workflow.Context, why chat.Reason, at time.Time) {
	if t.refusedAt.IsZero() {
		t.refusedAt = at
	}
	lost := final(why) && !at.Before(t.refusedAt.Add(loseAfter))
	if lost && !t.over() {
		giveUp(ctx, t.in.Place, lostRun, why, "", "")
		t.Told[closedKey], t.Closed = true, at
	}
	if t.over() {
		t.run, t.runAt, t.decide = &inbox.RunDetail{ID: t.Run, Close: &t.Closed}, at, true
	}
}

// followTurns reads what the run's agent answered, after a signal, at the end of a reply's time, and
// slowly without either.
func (t *thread) followTurns(ctx workflow.Context) {
	var a *Activities
	for t.begin(ctx, func() bool { return t.readTurns && t.firstTurn() != nil }) {
		t.readTurns = false
		began := workflow.Now(ctx)
		if first := *t.firstTurn(); t.Closed.IsZero() {
			call := chat.TurnsCall{Place: t.in.Place, Person: first.Person, Run: t.Run, After: first.Turn - 1}
			var out chat.Turns
			err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.ReadTurns, Call[chat.TurnsCall]{Place: t.in.Place, Call: call, Cause: first.Cause}).Get(ctx, &out)
			if err != nil || out.Outcome != chat.Done && out.Reason != chat.Over {
				workflow.GetLogger(ctx).Warn("read a run's answers", "run", t.Run, "reason", out.Reason, "error", err)
			}
			for _, turn := range out.Conversation.Turns {
				t.turns[turn.N] = turn
			}
			if out.Reason == chat.PersonRefused {
				t.missAnswers(ctx, first)
			} else {
				t.turnsAt = began
			}
			t.decide = true
		}
		t.busy--
	}
}

// missAnswers gives up the answers to first's writer, whom their record refuses, and tells only them. The thread
// then reads the turn that the next person waits for (TestARecordThatRefusesARunsAnswer).
func (t *thread) missAnswers(ctx workflow.Context, first Reply) {
	giveUp(ctx, t.in.Place, lostReply, chat.PersonRefused, "", first.Cause)
	t.Owed = slices.DeleteFunc(t.Owed, func(r Reply) bool { return r.Turn > 0 && r.Person == first.Person })
	t.readTurns = true
	t.tellOne(ctx, first.Person, words(personRefused), first.Cause)
}

// firstTurn is the message with the earliest turn that the thread waits for, or nil.
func (t *thread) firstTurn() *Reply {
	var first *Reply
	for i, r := range t.Owed {
		if r.Turn > 0 && (first == nil || r.Turn < first.Turn) {
			first = &t.Owed[i]
		}
	}
	return first
}

// expect reads the turns once r's time is up, so that r gets an answer (TestASlowAgent).
func (t *thread) expect(ctx workflow.Context, r Reply) {
	if r.Turn == 0 {
		return
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Sleep(ctx, r.By.Sub(workflow.Now(ctx))) == nil {
			t.readTurns = true
		}
	})
}

// say decides what the thread tells, each time that something changed.
func (t *thread) say(ctx workflow.Context) {
	for workflow.Await(ctx, func() bool { return t.decide }) == nil {
		t.decide = false
		t.endTurnTasks(ctx)
		if t.run == nil {
			t.showEnded(ctx)
			t.sayTalk(ctx)
			continue
		}
		run := *t.run
		switch {
		case t.moved():
			t.sayMoved(ctx, run)
			continue
		case t.opening():
			if !t.Told[firstKey] {
				t.queue(ctx, post{Key: firstKey, Run: t.Run, Parts: []chat.Part{{Line: words(opening)}}}, t.cause)
				t.Told[openingKey] = true
			}
			continue
		}
		// The run may have been read before the person stopped it (TestAStopAfterTheRunIsRead).
		run.Stopping = run.Close == nil && (run.Stopping || t.Stopper != "")
		t.revise(ctx, run)
		t.tookEvents(run)
		t.reviseEvents(ctx, run)
		t.endTasks(ctx, run)
		t.onIt(ctx, run)
		t.showEnded(ctx)
		t.sayTalk(ctx)
		t.offer(ctx, run)
		// While a post waits, what the run does meanwhile gathers, so that one post tells it all.
		if len(t.Posts) == 0 {
			t.tell(ctx, run)
		}
		t.showGoing(ctx, run)
		if t.First != "" && t.digest != "" {
			first := firstMessage(run, t.askedAt(run), workflow.Now(ctx))
			if t.Told[openingKey] {
				first.Parts = append(first.Parts, chat.Part{Line: words(fellBack), Small: true})
			}
			t.want(ctx, t.First, first, t.cause)
		}
	}
}

// askedAt leads to the post of a task that run waits for, or is nil.
func (t *thread) askedAt(run inbox.RunDetail) *chat.Link {
	for _, task := range run.Tasks {
		if i := t.task(task.ID); i >= 0 && t.Tasks[i].Message != "" && !run.Stopping {
			return &chat.Link{Place: t.in.Place, Message: t.Tasks[i].Message}
		}
	}
	return nil
}

func (t *thread) task(id string) int {
	return slices.IndexFunc(t.Tasks, func(task Task) bool { return task.ID == id })
}

func (t *thread) answer(id string) *Answer {
	if i := slices.IndexFunc(t.Answers, func(a Answer) bool { return a.ID == id }); i >= 0 {
		return &t.Answers[i]
	}
	return nil
}

// comes says whether the click on what may still reach the thread. The bridge tells of it only once the
// inbox has it, so the run can show the click first (TestTheRunShowsAClickFirst).
func (t *thread) comes(ctx workflow.Context, what string) bool {
	now := workflow.Now(ctx)
	if t.clicks[what].IsZero() {
		t.clicks[what] = now.Add(clickWait)
		readSoon(ctx, &t.decide)
	}
	return now.Before(t.clicks[what])
}

// endTasks notes on each task that run no longer lists how it ended.
func (t *thread) endTasks(ctx workflow.Context, run inbox.RunDetail) {
	for i := range t.Tasks {
		task := &t.Tasks[i]
		if task.Turn > 0 || len(task.Note) > 0 {
			continue
		}
		open := slices.IndexFunc(run.Tasks, func(open inbox.TaskItem) bool { return open.ID == task.ID })
		if run.Close == nil && (run.Truncated || open >= 0) {
			task.Missed = time.Time{}
			if task.Paused && open >= 0 {
				task.Paused = false
				if len(task.Open.Parts) == 0 {
					// The thread grew too large to keep it (TestAHeldPostThatTheThreadForgot).
					var p post
					p, task.Body = taskPost(run, run.Tasks[open], nil)
					task.Open, task.Open.Run = p.Post, t.Run
				}
				t.want(ctx, task.Message, task.Open, task.Cause)
			}
			continue
		}
		d := decisionOn(run, task.ID)
		how := task.howItEnded(run)
		// The inbox lists a task that opened again a little after the run stops reading, so a task that a message
		// ended on an open run waits like one that left the list.
		unsure := how == noLongerOpen || d != nil && d.Outcome == engine.OutcomeReplied && run.Close == nil
		switch {
		case d != nil && d.Outcome == engine.OutcomeReplied && reads(run) != "" && d.Step == reads(run):
			// The agent answers the message that ended the task. It opens again for the same text, or ends in a
			// note for a new one (TestATaskIsNotOverWhileTheAgentAnswers).
			task.Missed = time.Time{}
			if !task.Paused && task.Message != "" && len(task.Open.Parts) > 0 {
				task.Paused = true
				t.want(ctx, task.Message, task.held(), task.Cause)
			}
			continue
		case d != nil && d.Bridged && d.Outcome != engine.OutcomeTimedOut && d.Outcome != engine.OutcomeReplied && t.comes(ctx, task.ID):
			continue
		case unsure && (task.Missed.IsZero() || !t.runAt.After(task.Missed) || slices.Contains(run.Closing, task.ID)):
			// The inbox reads a run before its tasks, so one read can miss how the task ended. It is
			// also too early to say while the run waits for the task (TestHowATaskEnds).
			if task.Missed.IsZero() {
				task.Missed = t.runAt
				readSoon(ctx, &t.readRun)
			}
			continue
		}
		task.Note = words(how)
	}
}

// onIt adds that I'm on it to the note of the last approval, when an agent went on from it at once. The thread then says
// nothing else of that approval (TestWhenImOnIt).
func (t *thread) onIt(ctx workflow.Context, run inbox.RunDetail) {
	now, last := run.Current(), len(run.Decisions)-1
	if last < 0 || now == nil || now.Kind != ir.KindAgent || now.Agents == 0 || now.Since == nil || run.Stopping {
		return
	}
	d := run.Decisions[last]
	from := stepOf(run.Steps, func(s engine.StepState) bool { return s.Name == d.Step })
	if d.Outcome != engine.OutcomeApproved || !t.Told[taskKey+d.Task] || from == nil || from.Ended == nil || now.Back != nil && now.Back.From != d.Step {
		return
	}
	if stepOf(run.Steps, func(s engine.StepState) bool {
		return s.Name != now.Name && s.Name != d.Step && s.Since != nil && !s.Since.Before(*from.Ended)
	}) != nil {
		return
	}
	t.Told[cameOut(from.Visit())], t.Told[isOn(now)] = true, true
	for _, list := range [][]Task{t.Tasks, t.Decided} {
		for i := range list {
			if task := &list[i]; task.ID == d.Task && len(task.Note) > 0 && !slices.Contains(task.Note, raw(onIt)) {
				task.Note = append(task.Note, raw(onIt))
				if task.Message != "" {
					t.want(ctx, task.Message, task.ended(), task.Cause)
				}
			}
		}
	}
}

// showEnded has the message of each task that is over say so.
func (t *thread) showEnded(ctx workflow.Context) {
	t.Tasks = slices.DeleteFunc(t.Tasks, func(task Task) bool {
		if len(task.Note) == 0 {
			return false
		}
		at := t.waiting(taskKey + task.ID)
		switch {
		case task.Message != "":
			t.want(ctx, task.Message, task.ended(), task.Cause)
			return t.Shown[task.Message] == gone
		case at < 0:
			// Its post took several messages, or none.
			t.queue(ctx, task.apart(), task.Cause)
			return true
		case t.unsent(at):
			// Nobody saw it, so nobody needs to hear how it ended (TestATaskNobodySaw).
			t.Posts = slices.Delete(t.Posts, at, at+1)
			return true
		}
		return false
	})
}

// tell queues what run did and the thread hasn't told: news, what it waits for, how it ended, and
// answers.
func (t *thread) tell(ctx workflow.Context, run inbox.RunDetail) {
	over := t.over()
	if t.digest != "" {
		// Somebody asked for the run in a thread that was there before it.
		t.queue(ctx, post{Post: firstMessage(run, nil, workflow.Now(ctx))}, "")
		if t.Shared {
			t.queue(ctx, linePost(joinedKey, words(joined)), "")
		}
	}
	if run.Close != nil && !over {
		// The last line names who said no or stopped the run.
		unknown := slices.ContainsFunc(t.Tasks, func(task Task) bool { return task.Turn == 0 && len(task.Note) == 0 })
		if unknown || t.Stopper == "" && engine.ExecutionStatus(run.Status) == statusCanceled && t.comes(ctx, stopKey) {
			return
		}
	}
	var posts []post
	if !over {
		posts = askedElsewhere(run)
	}
	size, changed := 0, false
	for _, item := range run.Tasks {
		if t.Told[taskKey+item.ID] {
			continue
		}
		lead, says := t.newVersion(run, item)
		p, body := taskPost(run, item, lead)
		if t.Asker != "" {
			p.Parts = append([]chat.Part{{Line: line{person(t.Asker)}}}, p.Parts...)
		}
		p.says, changed = append(p.says, says...), changed || len(lead) > 0
		if size += sizeOf(p.Post); size > maxTexts && size > sizeOf(p.Post) {
			// The next look has the others.
			break
		}
		posts = append(posts, p)
		open := p.Post
		open.Run = t.Run
		t.Tasks = append(t.Tasks, Task{ID: item.ID, Title: cmp.Or(item.Title, item.Step), Body: body, Document: item.Document, Open: open})
	}
	replies := t.answerable(run, workflow.Now(ctx))
	if run.Close != nil && !over {
		refused := slices.DeleteFunc(slices.Clone(replies), func(r Reply) bool { return r.Number > 0 })
		owed := slices.Clone(replies)
		for _, a := range t.Answers {
			// The thread has said that these failed, and nobody took them since.
			owed = append(owed, slices.DeleteFunc(a.all(), func(r Reply) bool { return !r.Discussed || !run.Waits(r.Number) })...)
		}
		how := sentences(ending(run, t.Rejecters, t.Stopper), lost(run, owed), became(run, refused))
		posts = append(posts, answering(closingPost(run, how, t.Told), replies))
	}
	var own, read []Reply
	if run.Close == nil && !run.Stopping {
		for _, r := range replies {
			switch {
			case r.Discussed:
				read = append(read, r)
			case r.forAgent(run):
				own = append(own, r)
			}
		}
	}
	var did []post
	if !over {
		for _, p := range posts {
			for _, key := range p.says {
				t.Told[key] = true
			}
		}
		if len(read) > 0 {
			t.answerRead(ctx, run, read, changed)
		}
		seen := run
		seen.Shown = t.shownEvents(run)
		did = news(seen, t.Began, workflow.Now(ctx), t.Told)
	}
	if run.Close == nil || over {
		together := slices.DeleteFunc(slices.Clone(replies), func(r Reply) bool {
			return slices.ContainsFunc(slices.Concat(own, read), func(o Reply) bool { return o.ID == r.ID })
		})
		posts = append(posts, t.answers(run, did, together)...)
	}
	for _, p := range did {
		t.queue(ctx, p, t.cause)
	}
	if !over {
		// After "Your turn", because an event that the run got since then takes it back (TestAnEventComesAfterYourTurn).
		t.tellEvents(ctx, run)
	}
	for _, p := range posts {
		t.queue(ctx, p, cmp.Or(causeAmong(replies, p.Answers), t.cause))
	}
	for _, r := range own {
		// An agent's words can seem to answer a post that goes out before them.
		under := !t.Wrote.After(r.At) && (r.words == "" || len(t.Posts) == 0 && !t.Latest.After(r.At))
		a := answerFor(run, r, under)
		t.Answers = append(t.Answers, a)
		t.queueAnswer(ctx, a)
	}
	t.heardAll(ctx, replies)
}

func causeAmong(replies []Reply, answered []string) string {
	for _, r := range replies {
		if slices.Contains(answered, r.ID) {
			return r.Cause
		}
	}
	return ""
}

func answering(p post, replies []Reply) post {
	for _, r := range replies {
		p.Answers = append(p.Answers, r.ID)
		if !slices.Contains(p.writers, r.Person) {
			p.writers = append(p.writers, r.Person)
		}
	}
	return p
}

// answers is the post that answers replies together, after where the run is. The first one after
// somebody stopped the run says who did. It is nothing when there is nothing to say.
func (t *thread) answers(run inbox.RunDetail, did []post, replies []Reply) []post {
	where := standing(run, t.Stopper)
	if now := run.Current(); now != nil && slices.ContainsFunc(did, func(p post) bool { return slices.Contains(p.says, isOn(now)) }) {
		where = nil
	}
	key := ""
	switch {
	case run.Close == nil && t.Stopper != "" && !t.Told[stopKey]:
		key = stopKey
	case len(replies) > 0:
		key = heardKey + replies[0].ID
	default:
		return nil
	}
	unanswered := line(nil)
	if run.Close == nil {
		unanswered = missed(run, replies)
	}
	return []post{answering(linePost(key, sentences(where, became(run, replies), unanswered)), replies)}
}

// heardAll forgets replies, which a post answers.
func (t *thread) heardAll(ctx workflow.Context, replies []Reply) {
	for _, r := range replies {
		switch {
		case r.words != "":
			count(ctx, answers, "outcome", "answered")
		case r.quiet:
			count(ctx, answers, "outcome", "quiet")
		case r.Turn > 0:
			count(ctx, answers, "outcome", "fixed")
		}
	}
	t.Owed = slices.DeleteFunc(t.Owed, func(o Reply) bool {
		return slices.ContainsFunc(replies, func(r Reply) bool { return r.ID == o.ID })
	})
}

// answerable are the messages that run says enough about to answer. A read from before the run took a
// message, or before it closed, doesn't (TestAnAnswerWaitsForAReadThatHasTheMessage). A message that the
// run's agent has waits for its turn, up to its time limit, and for the turns before it.
func (t *thread) answerable(run inbox.RunDetail, now time.Time) []Reply {
	var out []Reply
	waits, size := false, 0
	item, atApproval := asked(run)
	for _, r := range t.Owed {
		// An answer from before the interrupted agent had the message can say otherwise.
		turn := t.turns[r.Turn]
		r.quiet = !r.Pressed.IsZero() && run.Fate(r.Number) == engine.FateTaken || turn.State == engine.TurnDone && engine.SaidNothing(turn.Reply)
		switch {
		case run.Close != nil:
		case r.Late:
			if !run.Stopping && run.Messages < engine.MaxMessages {
				continue
			}
		case r.Number > run.Messages || now.Before(r.Pressed.Add(stopsWithin)) && run.Fate(r.Number) == engine.FateTurnEnd || r.Turn > 0 && waits || !t.settle(&r, run.Stopping):
			waits = waits || r.Turn > 0
			continue
		case r.Discussed && !run.Stopping && (reads(run) != "" || atApproval && (item == nil || run.Fate(r.Number) == engine.FateDiscussed)):
			// The status line says that I'm reading it, and the answer comes once I have it.
			continue
		}
		size += sizeOf(r.words)
		if out = append(out, r); len(out) == maxAnswered || size > maxTexts {
			break
		}
	}
	return out
}

// settle takes the agent's answer to r, and says whether there is nothing more to wait for. When the run
// is stopping, an answer from before would say that it goes on (TestAnAnswerAfterAStop). An answer to a
// text that its writer changed can repeat what they took out (TestAnAnswerToAnOlderText).
func (t *thread) settle(r *Reply, stopping bool) bool {
	if r.Turn == 0 || stopping {
		return true
	}
	turn := t.turns[r.Turn]
	if turn.Text != "" && digestOf(turn.Text) != r.Digest {
		r.Did = edited
	}
	switch {
	case r.Did == edited || r.quiet:
	case turn.State == engine.TurnDone:
		r.words = strings.TrimSpace(turn.Reply)
		if long := []rune(r.words); len(long) > maxAnswer {
			// One more than a post shows, so that it says that there is more.
			r.words = string(long[:maxAnswer+1])
		}
	case turn.State != engine.TurnFailed:
		return !t.turnsAt.Before(r.By)
	}
	return true
}

// revise keeps the posts true that answer one message: what they quote, and what they say of a message
// that closes an approval (TestWhatAPersonDeletesGoes, TestAReplyThatLosesToADecision).
func (t *thread) revise(ctx workflow.Context, run inbox.RunDetail) {
	t.Answers = slices.DeleteFunc(t.Answers, func(a Answer) bool {
		at := t.waiting(heardKey + a.ID)
		if a.Did != deleted || a.Discussed || at < 0 || !t.unsent(at) {
			return false
		}
		t.Posts = slices.Delete(t.Posts, at, at+1)
		return true
	})
	for i := range t.Answers {
		a := &t.Answers[i]
		if !a.Final && (a.Number <= run.Messages || run.Close != nil) {
			// People see an answer of the run's agent as it was when they got the post, which can be long after the
			// agent wrote it (TestAnAnswerThatWaitsStaysTrue).
			a.Fate, a.Final = became(run, a.all()), a.Message != ""
			if a.Discussed {
				a.Final = run.Close != nil || !run.Waits(a.Number) && !run.AsksAgain()
			}
		}
		if a.Agent && a.Words == "" && a.Did != deleted {
			continue
		}
		p := a.post(t.Run)
		if at := t.waiting(p.Key); at >= 0 && t.unsent(at) {
			t.Posts[at].Post = p
		} else if a.Message != "" {
			t.want(ctx, a.Message, p, a.Cause)
		} else if a.Discussed && a.changed() {
			t.queueAnswer(ctx, *a)
		}
	}
}
