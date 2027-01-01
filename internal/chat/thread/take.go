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

// urgent says that q needs nothing of what came before it. A status, a stop or an interrupt has to work also behind a
// message that is stuck and in a thread that can't be read (TestStatusAndStopDoNotWait,
// TestAnInterruptDoesNotWait).
func (t *thread) urgent(q Queued) bool {
	if q.Kind == chat.Closed {
		return true
	}
	if q.Kind == chat.Clicked {
		return q.Click.Action == chat.Answer || q.Click.Action == chat.Stop || q.Click.Action == chat.Interrupt
	}
	return t.Run != "" && q.Kind == chat.Written && command(q.Message.Text) != ""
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
		held := len(t.Queue) > 0 && t.holds(t.Queue[0])
		return !t.full() && (len(t.Queue) > 0 && !t.urgent(t.Queue[0]) && !held || (len(t.Queue) == 0 || held) && (t.Behind != nil || t.readThread))
	}) {
		if t.readThread || !t.canGoOn() {
			t.catchUp(ctx)
			if t.Behind != nil && !t.UnreadSince.IsZero() && !t.canGoOn() {
				t.busy--
				if t.pauseFor(ctx, t.waitsLongest()) != nil {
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

// canGoOn says that the thread can act on the first in its queue.
func (t *thread) canGoOn() bool {
	return len(t.Queue) > 0 && t.ready(t.Queue[0]) && !t.holds(t.Queue[0])
}

// waitsLongest is the first in the queue whose writer has to hear that it waits, or none. Nobody knows yet whom the
// others are for.
func (t *thread) waitsLongest() Queued {
	i := slices.IndexFunc(t.Queue, func(q Queued) bool {
		return q.Click != nil || q.Kind == chat.Written && q.Message.Person != nil && q.Message.Person.User != "" && (t.Run != "" && !q.aside() || q.Direct || q.Message.Mention)
	})
	if i < 0 {
		return Queued{}
	}
	return t.Queue[i]
}

// pauseFor waits until it is time to try q again. The first time, the writer then hears that q waits
// (TestAMessageWhoseHandlingFailed, TestABacklogComesBeforeWhatIsNew).
func (t *thread) pauseFor(ctx workflow.Context, q Queued) error {
	if q.Message.ID == "" || t.Told[lateKey+q.Message.ID] {
		return workflow.Sleep(ctx, tryEvery)
	}
	if err := workflow.Sleep(ctx, q.Came.Add(lateAfter).Sub(workflow.Now(ctx))); err != nil {
		return err
	}
	asked, _ := t.asks(q.Click)
	if slices.ContainsFunc(t.Queue, func(w Queued) bool { return w.Message.ID == q.Message.ID && w.Kind == q.Kind }) && !t.began(cmp.Or(asked, q.Message.ID)) {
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
	if q.First = true; !gone {
		t.Queue = slices.Insert(t.Queue, 0, q)
	}
}

// catchUp reads the thread, because a message from before the first in the queue may come later or
// never (TestAReplyThatNobodyDelivered). When the thread can't be read, unreadable says what waits for how long.
func (t *thread) catchUp(ctx workflow.Context) {
	var a *Activities
	began := workflow.Now(ctx)
	t.readThread = false
	first, came := Queued{Came: began}, began
	if t.Behind != nil {
		first, came = *t.Behind, t.Behind.Came
	}
	if len(t.Queue) > 0 {
		first = t.Queue[0]
	}
	if first.Kind == chat.Written && first.Message.ID == t.in.Place.Thread {
		t.Rooted = true
		m, came := first.Message, workflow.GetInfo(ctx).WorkflowStartTime
		if len(t.Queue) > 0 && (came.Sub(m.At) < lateRoot || came.Sub(m.Edited) < lateRoot) {
			t.Queue[0].First = true
			return
		}
	}
	call := ThreadCall{Cut: t.Cut, Asked: began}
	if t.Rooted && !t.Read.IsZero() {
		call.Since = t.Read.Add(-lagFor)
	}
	if t.Direct || t.First == t.in.Place.Thread {
		call.Asked = time.Time{}
	}
	for _, q := range t.Queue {
		if q.Message.Mention && q.Message.At.Before(call.Asked) {
			call.Asked = q.Message.At
		}
		// A click starts what a message says now.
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
	options := retried
	if t.Behind != nil && t.waitsLongest().Message.ID != "" {
		options = t.patience(t.waitsLongest().Message.ID)
	} else if t.Behind == nil && (len(t.Queue) == 0 || t.canGoOn()) {
		options.ScheduleToCloseTimeout = lateAfter // Nothing waits for this read, but for what comes meanwhile.
	}
	root := false
	for {
		var seen ThreadSeen
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), a.ReadThread, Call[ThreadCall]{Place: t.in.Place, Call: call, Cause: first.Cause}).Get(ctx, &seen)
		if err != nil || seen.Outcome != chat.Done && seen.Reason != chat.Gone {
			reason := seen.Reason
			if err != nil {
				reason = chat.Unreadable
			}
			t.unreadable(ctx, first, began, reason)
			return
		}
		for _, h := range seen.Refused {
			t.refuse(h, false)
		}
		for _, m := range seen.New {
			kind := chat.Written
			if t.heard(m.ID) != nil {
				kind = chat.Edited
			}
			t.hear(Queued{Kind: kind, Place: t.in.Place, Direct: t.Direct, Message: m, Came: came})
		}
		for _, id := range seen.Gone {
			t.changed(ctx, Queued{Kind: chat.Deleted, Message: chat.Message{ID: id}})
		}
		if seen.Root {
			if root = true; (!t.Rooted || t.Blind) && !t.RootRefused {
				t.Called = seen.Called
			}
		} else if seen.Rootless {
			root, t.Rootless = true, true
		}
		for _, key := range seen.Keys {
			t.Told[key] = true
			t.showed(key)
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
		if last := len(seen.New) - 1; last >= 0 && !call.Since.IsZero() {
			// The rest comes with a later read when there is no room for it or this one fails.
			t.Behind = &Queued{Kind: chat.Written, Place: t.in.Place, Message: chat.Message{ID: seen.New[last].ID, At: seen.New[last].At}, Came: came, Cause: first.Cause}
			if t.Ordered = began; !t.room() {
				break
			}
		}
	}
	if !t.Missed.After(began) {
		t.Missed = time.Time{}
	}
	if t.Read, t.UnreadSince = began, (time.Time{}); t.Behind != nil {
		t.Read = t.Behind.Message.At
	}
	if root {
		t.place()
	}
	switch {
	case t.Run != "" || t.Rooted || root || t.in.Place.Whole():
		t.Rooted, t.Ordered = true, began
	case began.After(first.Came.Add(holdFor)):
		t.Rooted, t.Blind, t.Ordered = true, true, began
	default:
		// A thread that doesn't know its first message can't say what a reply is about
		// (TestAReplyComesBeforeTheOpener).
		_, _ = workflow.AwaitWithTimeout(ctx, rootEvery, func() bool { return t.Run != "" })
	}
}

// unreadable notes that a read which began at began failed for why. While the thread knows of messages that it lacks,
// what is newer waits for up to keepFor (TestABacklogComesBeforeWhatIsNew, TestABacklogInAThreadThatNobodyCanRead).
// Without any, the read has gone on for holdFor or was refused, and what the queue has goes in the order of the chat
// (TestAThreadThatNobodyCanRead).
func (t *thread) unreadable(ctx workflow.Context, first Queued, began time.Time, why chat.Reason) {
	if t.UnreadSince.IsZero() {
		t.UnreadSince = began
	}
	if expired := !workflow.Now(ctx).Before(t.Missed.Add(keepFor)); expired || why != chat.Unreadable {
		if expired && !t.Missed.IsZero() {
			giveUp(ctx, t.in.Place, lostEvents, why, "", "")
		}
		t.Missed = time.Time{}
	}
	if t.Behind != nil {
		if workflow.Now(ctx).Before(t.UnreadSince.Add(keepFor)) {
			return
		}
		giveUp(ctx, t.in.Place, lostEvents, why, "", t.Behind.Cause)
		t.queue(ctx, linePost(behindKey+t.Behind.Message.ID, words(lostTrack)), t.Behind.Cause)
		t.Behind = nil
	}
	if len(t.Queue) == 0 || t.canGoOn() {
		return
	}
	giveUp(ctx, t.in.Place, unordered, why, "", first.Cause)
	// It stays so until a read works, or the opener tells the run (TestAThreadThatStaysUnread).
	t.Blind = t.Blind || !t.Rooted
	t.Rooted, t.Ordered = true, workflow.Now(ctx)
}

// place has the thread act on the messages that it couldn't place before.
func (t *thread) place() {
	for _, q := range t.Unplaced {
		t.lineUp(q)
	}
	t.Blind, t.Unplaced = false, nil
}

// asks is the message that a click is for, and when it was written.
func (t *thread) asks(c *chat.Click) (id string, at time.Time) {
	if c != nil && c.Action == chat.Start {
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
	case q.Kind == chat.Closed:
		t.tellGone(ctx)
		return "closed"
	case t.began(m.ID):
		t.Starting = nil
		return "started"
	case t.Run == "" || t.Unsure == m.ID:
		return t.ask(ctx, q)
	case t.moved() && m.Person != nil:
		t.tellWriter(ctx, q, pointTo(t.At, t.Gone.Channel != ""))
		return "pointed"
	case m.At.Before(t.Since):
		return "before_the_run"
	}
	if m.Person == nil {
		return "no_person"
	}
	if m.At.After(t.Latest) {
		t.Latest = m.At
	}
	if m.At.After(t.Wrote) {
		t.Wrote = m.At
		t.Queued++
	}
	// The run can have one that the thread took before its writer changed it (TestAnEditAfterALostAnswer).
	if q.aside() && !q.First {
		return "mentions_others"
	}
	if m.Person.User == "" {
		t.tellWriter(ctx, q, line{raw(unmapped)})
		return "unmapped"
	}
	r := Reply{ID: m.ID, Person: m.Person.ID, At: m.At, Text: m.Text, Cause: q.Cause}
	switch word := command(m.Text); {
	case word == statusWord:
		where, _ := t.where(ctx)
		return t.answerAlone(ctx, r, where, words(noNote))
	case word == stopWord:
		// A run that can't be read may still be stoppable.
		if where, ends := t.where(ctx); ends {
			return t.answerAlone(ctx, r, where, words(noNote))
		}
		return t.answerAlone(ctx, r, words(askStop), line{raw(noAsk), code(stopWord), raw(noAskEnd)}, stopButton(t.Run))
	case m.Text == "":
		r.Refusal = words(noText)
		t.Owed = append(t.Owed, r)
		return "no_text"
	}
	return t.pass(ctx, r, q)
}

// answerAlone shows l to the writer of r alone, or posts refusal where they can't see that. A full thread takes no
// more to post (TestAStopInAFullThread).
func (t *thread) answerAlone(ctx workflow.Context, r Reply, l, refusal line, buttons ...chat.Button) string {
	switch {
	case t.tryToTell(ctx, r.Person, l, r.Cause, buttons...).Outcome == chat.Done:
	case t.full():
		giveUp(ctx, t.in.Place, lostPost, chat.Full, heardKey+r.ID, r.Cause)
		return "unanswered"
	default:
		r.Refusal = refusal
		t.Owed = append(t.Owed, r)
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

// tellWriter shows l to whoever did q. A stranger can't set off an alert with it (TestANoteThatNobodySees).
func (t *thread) tellWriter(ctx workflow.Context, q Queued, l line) {
	who := q.Message.Person
	if q.Click != nil {
		who = &q.Click.Person
	}
	if who.User == "" {
		t.tryToTell(ctx, who.ID, l, q.Cause)
		return
	}
	t.tellOne(ctx, who.ID, l, q.Cause)
}

// tellOne shows l to one person who has an account.
func (t *thread) tellOne(ctx workflow.Context, who string, l line, cause string) {
	if out := t.tryToTell(ctx, who, l, cause); out.Outcome != chat.Done {
		giveUp(ctx, t.in.Place, lostPrivate, out.Reason, "", cause)
	}
}

// tellLater has the writer of r see l, once for each thread unless the run took a message from them since, and without
// holding anyone up. After the thread said in public that the message waits, the note comes after that line
// (TestALateLineComesBeforeTheNote), and replaces one that is on its way. A thread that wants to continue as new cancels
// it after answerWait, so that a refusal just before still gets its note, and a message that the run takes cancels it
// too. A cancelled note counts as not told (TestANoteDoesNotKeepAThreadFromContinuingAsNew, TestAMessageTakenCancelsTheNote).
func (t *thread) tellLater(ctx workflow.Context, r Reply, text string) {
	late, old := t.Told[lateKey+r.ID], t.telling[r.Person]
	if !late && (old != nil || slices.Contains(t.Refused, r.Person)) {
		return
	}
	if old != nil {
		old()
		if workflow.Await(ctx, func() bool { return t.telling[r.Person] == nil }) != nil {
			return
		}
	}
	ctx, cancel := workflow.WithCancel(ctx)
	t.telling[r.Person] = cancel
	t.busy++
	workflow.Go(ctx, func(ctx workflow.Context) {
		defer func() { cancel(); delete(t.telling, r.Person); t.busy-- }()
		workflow.Go(ctx, func(ctx workflow.Context) {
			_ = workflow.Await(ctx, func() bool { return t.stopping })
			_ = workflow.Sleep(ctx, answerWait)
			cancel()
		})
		if workflow.Await(ctx, func() bool { return t.waiting(lateKey+r.ID) < 0 }) != nil {
			return
		}
		out := t.tryToTell(ctx, r.Person, words(text), r.Cause)
		if ctx.Err() != nil {
			return
		}
		if out.Outcome != chat.Done {
			giveUp(ctx, t.in.Place, lostPrivate, out.Reason, "", r.Cause)
		}
		if out.Outcome != chat.Later {
			t.noted(r.Person)
		}
	})
}

// noted notes that person heard that the run takes no message from them.
func (t *thread) noted(person string) {
	t.Refused = append(slices.DeleteFunc(t.Refused, func(p string) bool { return p == person }), person)
	t.Refused = t.Refused[max(0, len(t.Refused)-maxNotified):]
}

// tryToTell shows l to one person. It returns Done when they can have seen it, Refused when the chat service won't
// show it, and Later when an outage outlasts its tries. The chat keeps no trace of such a note. When its answer is
// lost it goes out once more, because to say it twice is better than to seem to ignore them
// (TestANoteWhoseAnswerIsLost).
func (t *thread) tryToTell(ctx workflow.Context, who string, l line, cause string, buttons ...chat.Button) chat.Result {
	var a *Activities
	place := t.in.Place
	if len(t.Told) == 0 && !slices.ContainsFunc(t.Heard, func(h Heard) bool { return h.ID != place.Thread }) {
		// A chat service can hide such a note in a thread without replies.
		place.Thread = ""
	}
	call := chat.TellCall{Place: place, Person: who, Post: chat.Post{Run: t.Run, Parts: []chat.Part{{Line: l}}, Buttons: buttons},
		Unmapped: slices.Equal(l, words(unmapped)) || slices.Equal(l, words(agentUnmapped))}
	var out chat.Result
	unsure := false
	for try := range 6 {
		out = chat.Result{}
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.TellPerson, Call[chat.TellCall]{Place: t.in.Place, Call: call, Cause: cause}).Get(ctx, &out); err != nil {
			out = lostAnswer
		}
		switch {
		case out.Outcome == chat.Uncertain && !unsure:
			unsure = true
			continue
		case out.Outcome == chat.Refused && !unsure:
			return out
		case out.Outcome != chat.Later:
			return chat.Result{Outcome: chat.Done}
		}
		if workflow.Sleep(ctx, min(max(out.Wait, time.Second<<try), time.Minute)) != nil {
			break
		}
	}
	if unsure {
		return chat.Result{Outcome: chat.Done}
	}
	return out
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
		t.Refused = slices.DeleteFunc(t.Refused, func(p string) bool { return p == r.Person })
		if cancel := t.telling[r.Person]; cancel != nil {
			cancel()
		}
		r.Number, r.Discussed, r.Turn, r.By = sent.Sent.Number, sent.Sent.Discussed, sent.Sent.Turn, workflow.Now(ctx).Add(engine.RunTurnTimeout)
		r.wrote(r.Text)
		t.Owed = append(t.Owed, r)
		t.Offers = append(t.Offers, Offer{Number: r.Number, Person: r.Person, Cause: r.Cause})
		t.Marks = append(t.Marks, Mark{ID: r.ID, Number: r.Number, Cause: r.Cause})
		t.expect(ctx, r)
		return "taken"
	case sent.Reason == chat.Unmapped:
		t.tellOne(ctx, r.Person, words(unmapped), r.Cause)
		return "unmapped"
	case sent.Reason == chat.PersonRefused:
		t.tellOne(ctx, r.Person, words(maybeKept), r.Cause)
		return "refused"
	case sent.Reason == chat.Forbidden:
		t.tellLater(ctx, r, mayNotWrite)
		return "refused"
	case sent.Reason == chat.Gone:
		t.tellLater(ctx, r, noAccess)
		return "refused"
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
	workflow.GetLogger(ctx).Warn("a message waits", "reason", r.Reason, traceKey, spanContext(q.Cause).TraceID())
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
		} else if t.Called.IsZero() && !t.RootRefused {
			t.Called = q.Message.Edited
		}
	}
	t.withdraw(ctx, id)
	if q.Kind == chat.Deleted {
		did = deleted
		t.Owed = slices.DeleteFunc(t.Owed, func(r Reply) bool { return r.ID == id && !r.Discussed })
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
	for i := range t.Answers {
		a := &t.Answers[i]
		if a.ID == id {
			a.wrote(q.Message.Text)
			a.Did = did
		}
		for j := range a.Also {
			if r := &a.Also[j]; r.ID == id {
				r.wrote(q.Message.Text)
				r.Did = did
			}
		}
		a.forget()
	}
	return "taken"
}
