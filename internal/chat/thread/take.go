package thread

import (
	"cmp"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

const (
	// lagFor is how far back a read of the thread goes before the last one, because a chat service can
	// show a message late.
	lagFor = 10 * time.Minute
	// lateRoot is how long after a thread's first message was written its delivery makes the thread read whether
	// somebody replied meanwhile. A reply that came before it found no thread to go to
	// (TestAReplyThatCameBeforeALateMessage).
	lateRoot = 5 * time.Second
	// rootEvery is how often the thread looks for its first message, for as long as holdFor.
	rootEvery = 10 * time.Second
	// tryEvery is how long a message waits after all the tries of an activity to give it to the run failed.
	tryEvery = time.Minute
	// lateAfter is how long the first tries go on until the writer hears that their message waits.
	lateAfter = time.Minute
	// lateKey starts the key of the post that says so.
	lateKey = "late/"
	// behindKey starts the key of the post that says that the thread can't read what it is behind with.
	behindKey = "behind/"
	// notYet is the outcome of an event that the thread has to take again.
	notYet = "not_yet"
)

// urgent says that q needs nothing of what came before it. A status or a stop has to work also behind a
// message that is stuck and in a thread that can't be read (TestStatusAndStopDoNotWait).
func (t *thread) urgent(q Queued) bool {
	if q.Kind == chat.Clicked {
		return q.Click.Action == chat.Answer || q.Click.Action == chat.Stop
	}
	return t.Run != "" && q.Kind == chat.Written && command(q.Message.Text) != "" && !t.full()
}

// takeUrgent acts on each urgent event by itself, so that none holds up another. A thread that is about to continue
// as new can wait minutes for a slow activity, so until then these still begin (TestAStopWhileTheThreadContinues).
func (t *thread) takeUrgent(ctx workflow.Context) {
	at := -1
	for t.beginWhen(ctx, func() bool {
		at = slices.IndexFunc(t.Queue, t.urgent)
		return at >= 0 && (!t.stopping || t.busy > 0)
	}) {
		q := t.Queue[at]
		t.Queue = slices.Delete(t.Queue, at, at+1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			t.took(ctx, q, t.take(ctx, q))
			t.busy--
		})
	}
}

func (t *thread) took(ctx workflow.Context, q Queued, outcome string) {
	count(ctx, events, "kind", string(q.Kind), "outcome", outcome)
	t.decide = true
}

// takeAll acts on the other events one at a time and in the order of the chat.
func (t *thread) takeAll(ctx workflow.Context) {
	for t.begin(ctx, func() bool {
		return !t.full() && (len(t.Queue) > 0 && !t.urgent(t.Queue[0]) || len(t.Queue) == 0 && t.Behind != nil)
	}) {
		if len(t.Queue) == 0 || !t.Queue[0].Read {
			t.catchUp(ctx)
			if len(t.Queue) == 0 && t.Behind != nil {
				t.busy--
				if _, err := workflow.AwaitWithTimeout(ctx, tryEvery, func() bool { return len(t.Queue) > 0 }); err != nil {
					return
				}
				continue
			}
		} else {
			q := t.Queue[0]
			t.Queue = slices.Delete(t.Queue, 0, 1)
			outcome := t.take(ctx, q)
			if outcome == notYet {
				t.takeBack(q)
				t.busy--
				if t.pauseFor(ctx, q) != nil {
					return
				}
				continue
			}
			t.took(ctx, q, outcome)
		}
		t.busy--
	}
}

// pauseFor waits until it is time to try q again. The first time, the writer then hears that q waits
// (TestAMessageWhoseHandlingFailed).
func (t *thread) pauseFor(ctx workflow.Context, q Queued) error {
	if t.Told[lateKey+q.Message.ID] {
		return workflow.Sleep(ctx, tryEvery)
	}
	if err := workflow.Sleep(ctx, q.Came.Add(lateAfter).Sub(workflow.Now(ctx))); err != nil {
		return err
	}
	asked, _ := t.asks(q.Click)
	if len(t.Queue) > 0 && t.Queue[0].Message.ID == q.Message.ID && t.Queue[0].Kind == q.Kind && !t.began(cmp.Or(asked, q.Message.ID)) {
		why := late
		if q.Click != nil {
			why = lateClick
		}
		t.queue(ctx, linePost(lateKey+q.Message.ID, line{person(q.person()), raw(why)}), q.Cause)
	}
	return nil
}

// takeBack puts q first in the queue again, as its writer left it. The messages after it wait too, because
// the run gets them in order.
func (t *thread) takeBack(q Queued) {
	gone := false
	t.Queue = slices.DeleteFunc(t.Queue, func(later Queued) bool {
		if later.Click != nil || later.Message.ID != q.Message.ID {
			return false
		}
		if gone = gone || later.Kind == chat.Deleted; later.Kind == chat.Edited {
			q.Message = later.Message
		}
		return true
	})
	if !gone {
		t.Queue = slices.Insert(t.Queue, 0, q)
	}
}

// catchUp reads the thread, because a message from before the first in the queue may come later or
// never (TestAReplyThatNobodyDelivered). While the thread can't be read, new messages wait, but not
// longer than holdFor (TestAThreadThatNobodyCanRead).
func (t *thread) catchUp(ctx workflow.Context) {
	var a *Activities
	began := workflow.Now(ctx)
	came := began
	var first Queued
	if t.Behind != nil {
		first, came = *t.Behind, t.Behind.Came
	}
	if len(t.Queue) > 0 {
		t.Queue[0].Read = true
		first = t.Queue[0]
	}
	if len(t.Queue) > 0 && first.Kind == chat.Written && first.Message.ID == t.in.Place.Thread {
		t.Rooted = true
		m, came := first.Message, workflow.GetInfo(ctx).WorkflowStartTime
		if came.Sub(m.At) < lateRoot || came.Sub(m.Edited) < lateRoot {
			return
		}
	}
	for i := range t.Queue {
		t.Queue[i].Read = true
	}
	call := ThreadCall{Cut: t.Cut, Asked: began}
	if t.Rooted && !t.Read.IsZero() {
		call.Since = t.Read
		if t.Behind != nil && t.Behind.Message.At.Before(call.Since) {
			call.Since = t.Behind.Message.At
		}
		call.Since = call.Since.Add(-lagFor)
	}
	if first.Direct {
		call.Asked = time.Time{}
	}
	for _, q := range t.Queue {
		if q.Message.Mention && q.Message.At.Before(call.Asked) {
			call.Asked = q.Message.At
		}
		// A click passes on or starts what a message says now.
		if id, at := t.asks(q.Click); id != "" {
			call.Watch = append(call.Watch, id)
			if at.Before(call.Since) {
				call.Since = at
			}
		}
	}
	for _, h := range t.Heard {
		if !h.At.Before(call.Since) {
			call.Known = append(call.Known, h)
		}
	}
	left := max(first.Came.Add(holdFor).Sub(began), time.Second)
	if t.Behind != nil {
		left = holdFor
	}
	options := retried
	options.ScheduleToCloseTimeout = left
	root := false
	for {
		var seen ThreadSeen
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), a.ReadThread, Call[ThreadCall]{Place: t.in.Place, Call: call, Cause: first.Cause}).Get(ctx, &seen)
		if err != nil || seen.Outcome != chat.Done && seen.Reason != chat.Gone {
			reason := seen.Reason
			if err != nil {
				reason = chat.Unreadable
			}
			t.Unread = true
			if t.Behind != nil && (seen.Outcome == chat.Refused || !began.Before(t.Behind.Came.Add(keepFor))) {
				// (TestABacklogInAThreadThatNobodyCanRead)
				giveUp(ctx, t.in.Place, lostEvents, reason, "", t.Behind.Cause)
				t.queue(ctx, linePost(behindKey+t.Behind.Message.ID, words(lostTrack)), t.Behind.Cause)
				t.Behind = nil
			}
			if len(t.Queue) == 0 {
				return
			}
			giveUp(ctx, t.in.Place, unordered, reason, "", first.Cause)
			// It stays so until a read works, or the opener tells the run (TestAThreadThatStaysUnread).
			t.Blind = t.Blind || !t.Rooted
			t.Rooted = true
			return
		}
		for _, m := range seen.New {
			kind := chat.Written
			if t.heard(m.ID) != nil {
				kind = chat.Edited
			}
			t.hear(Queued{Kind: kind, Place: t.in.Place, Direct: first.Direct, Message: m, Came: came, Read: true})
		}
		for _, id := range seen.Gone {
			t.changed(ctx, Queued{Kind: chat.Deleted, Message: chat.Message{ID: id}})
		}
		if seen.Root {
			if root = true; !t.Rooted || t.Blind {
				t.Called = seen.Called
			}
		} else if seen.Rootless {
			root, t.Rootless = true, true
		}
		for _, key := range seen.Keys {
			t.Told[key] = true
		}
		if seen.Run != "" && t.Run == "" {
			first := Shows{Run: seen.Run, First: seen.First, Began: seen.Began}
			if first.First == "" {
				// Somebody deleted it.
				first.First, first.Digest = t.in.Place.Thread, gone
			}
			t.shows(ctx, first)
		}
		if call.Cursor = seen.Next; call.Cursor == "" {
			t.Behind = nil
			break
		}
		if last := len(seen.New) - 1; t.bounded && !call.Since.IsZero() && last >= 0 && !t.room() {
			// The rest comes with a later read, before anything that was written after this.
			at := seen.New[last].At
			t.Behind = &Queued{Kind: chat.Written, Place: t.in.Place, Direct: first.Direct, Message: chat.Message{ID: seen.New[last].ID, At: at}, Came: came, Cause: first.Cause}
			for i := range t.Queue {
				t.Queue[i].Read = !t.Queue[i].when().After(at)
			}
			break
		}
	}
	t.Read, t.Unread = began, false
	if root {
		t.place()
	}
	slices.SortStableFunc(t.Queue, func(a, b Queued) int { return a.when().Compare(b.when()) })
	if t.Run != "" || t.Rooted || root {
		t.Rooted = true
		return
	}
	// A thread that doesn't know its first message can't say what a reply is about
	// (TestAReplyComesBeforeTheOpener).
	if began.After(first.Came.Add(holdFor)) {
		t.Rooted, t.Blind = true, true
		return
	}
	for i := range t.Queue {
		t.Queue[i].Read = false
	}
	_, _ = workflow.AwaitWithTimeout(ctx, rootEvery, func() bool { return t.Run != "" })
}

// place has the thread act on the messages that it couldn't place before.
func (t *thread) place() {
	t.Blind, t.Queue, t.Unplaced = false, append(t.Unplaced, t.Queue...), nil
}

// asks is the message that a click is for, and when it was written.
func (t *thread) asks(c *chat.Click) (id string, at time.Time) {
	if c == nil {
		return "", at
	}
	switch c.Action {
	case chat.PassOn:
		if a := t.answer(c.Value); a != nil {
			return a.ID, a.At
		}
	case chat.Start:
		if card := t.card(c.Value); card != nil && !card.Gone {
			return card.ID, card.At
		}
	}
	return "", at
}

// person is who did q, or "".
func (q Queued) person() string {
	switch {
	case q.Click != nil:
		return q.Click.Person.ID
	case q.Message.Person != nil:
		return q.Message.Person.ID
	}
	return ""
}

// when is the moment in the chat at which q happened.
func (q Queued) when() time.Time {
	switch q.Kind {
	case chat.Written:
		return q.Message.At
	case chat.Edited:
		return q.Message.Edited
	case chat.Clicked:
		return q.Click.At
	}
	return q.Came
}

// take does what q asks for, and says what became of it.
func (t *thread) take(ctx workflow.Context, q Queued) string {
	m := q.Message
	switch {
	case q.Kind == chat.Edited || q.Kind == chat.Deleted:
		return t.changed(ctx, q)
	case q.Kind == chat.Clicked:
		return t.clicked(ctx, q)
	case t.began(m.ID):
		t.Starting = nil
		return "started"
	case t.Run == "" || t.Unsure == m.ID:
		return t.ask(ctx, q)
	case m.At.Before(t.Since):
		return "before_the_run"
	}
	if m.Person == nil {
		return "no_person"
	}
	if m.At.After(t.Latest) {
		t.Latest = m.At
	}
	if m.Person.User == "" {
		t.tellOne(ctx, m.Person.ID, line{raw(unmapped)}, q.Cause)
		return "unmapped"
	}
	r := Reply{ID: m.ID, Person: m.Person.ID, At: m.At, Text: m.Text, Cause: q.Cause}
	switch word := command(m.Text); {
	case word == statusWord:
		where, _ := t.where(ctx)
		if !t.tellOne(ctx, r.Person, where, q.Cause) {
			r.Refusal = words(noNote)
			t.Owed = append(t.Owed, r)
		}
	case word == stopWord:
		// A run that can't be read may still be stoppable.
		if where, ends := t.where(ctx); ends {
			if !t.tellOne(ctx, r.Person, where, q.Cause) {
				r.Refusal = words(noNote)
				t.Owed = append(t.Owed, r)
			}
		} else if !t.tellOne(ctx, r.Person, words(askStop), q.Cause, stopButton(t.Run)) {
			r.Refusal = line{raw(noAsk), code(stopWord), raw(noAskEnd)}
			t.Owed = append(t.Owed, r)
		}
	case m.Text == "":
		r.Refusal = words(noText)
		t.Owed = append(t.Owed, r)
		return "no_text"
	default:
		return t.pass(ctx, r, q)
	}
	return "taken"
}

// where says where the run is now, and whether it is over or stopping.
func (t *thread) where(ctx workflow.Context) (where line, ends bool) {
	// A slow read can be waiting out a rate limit, and somebody waits here
	// (TestASlowReadHoldsUpNobody).
	options := retried
	options.ScheduleToCloseTimeout = time.Minute
	if !t.see(ctx, options) || t.run == nil {
		return words(noStatus), false
	}
	if t.run.Close != nil {
		return ending(*t.run, t.Rejecters, t.Stopper), true
	}
	return standing(*t.run, t.Stopper), t.run.Stopping || t.Stopper != ""
}

// tellOne shows l to one person, and says whether they can have seen it. The chat keeps no trace of such a
// note. When its answer is lost it goes out once more, because to say it twice is better than to seem to
// ignore them (TestANoteWhoseAnswerIsLost).
func (t *thread) tellOne(ctx workflow.Context, who string, l line, cause string, buttons ...chat.Button) bool {
	var a *Activities
	place := t.in.Place
	if len(t.Told) == 0 && !slices.ContainsFunc(t.Heard, func(h Heard) bool { return h.ID != place.Thread }) {
		// A chat service can hide such a note in a thread without replies.
		place.Thread = ""
	}
	call := chat.TellCall{Place: place, Person: who, Post: chat.Post{Run: t.Run, Parts: []chat.Part{{Line: l}}, Buttons: buttons}}
	lost := false
	for try := range 6 {
		var out chat.Result
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.TellPerson, Call[chat.TellCall]{Place: t.in.Place, Call: call, Cause: cause}).Get(ctx, &out); err != nil {
			out = lostAnswer
		}
		switch {
		case out.Outcome == chat.Uncertain && !lost:
			lost = true
			continue
		case out.Outcome != chat.Later:
			return lost || out.Outcome != chat.Refused
		}
		if workflow.Sleep(ctx, min(max(out.Wait, time.Second<<try), time.Minute)) != nil {
			break
		}
	}
	return lost
}

// pass gives r, which q wrote, to the run and its agent.
func (t *thread) pass(ctx workflow.Context, r Reply, q Queued) string {
	sent := t.message(ctx, t.patience(r.ID), r, chat.RunMessageCall{Answer: true, Context: true})
	t.readRun = true
	switch {
	case waits(ctx, sent.Result, q):
		// The run takes a message with one ID once, so trying on can't double it
		// (TestAMessageWhoseHandlingFailed).
		return notYet
	case sent.OtherWork:
		t.tellOne(ctx, r.Person, words(askOther), r.Cause)
		return "request_in_a_runs_thread"
	case sent.Outcome == chat.Done:
		r.Number, r.Held, r.Turn, r.By = sent.Sent.Number, sent.Sent.Held, sent.Sent.Turn, workflow.Now(ctx).Add(engine.RunTurnTimeout)
		r.wrote(r.Text)
		t.Owed = append(t.Owed, r)
		t.expect(ctx, r)
		return "taken"
	case sent.Reason == chat.Unmapped:
		t.tellOne(ctx, r.Person, words(unmapped), r.Cause)
		return "unmapped"
	case sent.Reason == chat.Over:
		r.Late = true
	default:
		r.Refusal = words(messageRefusal(sent.Result))
	}
	r.wrote(r.Text)
	t.Owed = append(t.Owed, r)
	return "refused"
}

// waits says that what q asks for is tried again, because it can still work.
func waits(ctx workflow.Context, r chat.Result, q Queued) bool {
	if r.Outcome != chat.Later && r.Outcome != chat.Uncertain || r.Reason == chat.Full || !workflow.Now(ctx).Before(q.Came.Add(keepFor)) {
		return false
	}
	workflow.GetLogger(ctx).Warn("a message waits", "reason", r.Reason, "trace_id", spanContext(q.Cause).TraceID())
	return true
}

// patience is how long an activity goes on with what message asks for. It ends the first time when the
// writer has to hear that they wait (TestAMessageWhoseHandlingFailed).
func (t *thread) patience(message string) workflow.ActivityOptions {
	options := retried
	if !t.Told[lateKey+message] {
		options.ScheduleToCloseTimeout = lateAfter
	}
	return options
}

func (t *thread) message(ctx workflow.Context, options workflow.ActivityOptions, r Reply, call chat.RunMessageCall) RunMessaged {
	var a *Activities
	call.Place, call.Person, call.Message, call.Text, call.Run = t.in.Place, r.Person, r.ID, r.Text, t.Run
	message := RunMessage{RunMessageCall: call, Subject: Subject{About: t.About}}
	if t.run != nil {
		message.Subject.Workflow, message.Subject.Title = t.run.Workflow, t.run.Title
	}
	var out RunMessaged
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), a.MessageRun, Call[RunMessage]{Place: t.in.Place, Call: message, Cause: r.Cause}).Get(ctx, &out); err != nil {
		out.Result = lostAnswer
	}
	return out
}

// changed notes what a person did to their message since the thread took it.
func (t *thread) changed(ctx workflow.Context, q Queued) string {
	id, did := q.Message.ID, edited
	if id == t.in.Place.Thread {
		// It decides as it reads now which replies are for the bot, but no edit makes a request of what was
		// said before it (TestAChangedFirstMessage).
		if q.Kind != chat.Edited || !q.Message.Mention {
			t.Called = time.Time{}
		} else if t.Called.IsZero() {
			t.Called = q.Message.Edited
		}
	}
	t.withdraw(ctx, id)
	if q.Kind == chat.Deleted {
		did = deleted
		t.Owed = slices.DeleteFunc(t.Owed, func(r Reply) bool { return r.ID == id })
		t.Kept = slices.DeleteFunc(t.Kept, func(kept string) bool { return kept == id })
		t.Unplaced = slices.DeleteFunc(t.Unplaced, func(u Queued) bool { return u.Message.ID == id })
	}
	for i := range t.Unplaced {
		if u := &t.Unplaced[i]; u.Message.ID == id {
			u.Message = q.Message
		}
	}
	for i := range t.Owed {
		if r := &t.Owed[i]; r.ID == id && r.Digest != digestOf(q.Message.Text) {
			r.wrote(q.Message.Text)
			r.Did = did
		}
	}
	if a := t.answer(id); a != nil {
		a.wrote(q.Message.Text)
		if a.Did = did; did == deleted {
			a.Words = ""
		}
	}
	return "taken"
}
