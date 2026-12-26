package thread

import (
	"encoding/json"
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
	// rootEvery is how often the thread looks for its first message, for as long as holdFor.
	rootEvery = 10 * time.Second
	// tryEvery is how long a message waits after all the tries of an activity to give it to the run failed.
	tryEvery = time.Minute
	// notYet is the outcome of an event that the thread has to take again.
	notYet = "not_yet"
)

// takeAll acts on the events one at a time and in the order of the chat.
func (t *thread) takeAll(ctx workflow.Context) {
	for t.begin(ctx, func() bool { return len(t.Queue) > 0 }) {
		if !t.Queue[0].Read {
			t.catchUp(ctx)
		} else {
			q := t.Queue[0]
			t.Queue = slices.Delete(t.Queue, 0, 1)
			outcome := t.take(ctx, q)
			if outcome == notYet {
				t.takeBack(q)
				t.busy--
				if workflow.Sleep(ctx, tryEvery) != nil {
					return
				}
				continue
			}
			count(ctx, events, "kind", string(q.Kind), "outcome", outcome)
			t.decide = true
		}
		t.busy--
	}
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
	for i := range t.Queue {
		t.Queue[i].Read = true
	}
	first, began := t.Queue[0], workflow.Now(ctx)
	call := ThreadCall{Cut: t.Cut}
	if t.Rooted && !t.Read.IsZero() {
		call.Since = t.Read.Add(-lagFor)
	}
	for _, q := range t.Queue {
		if q.Kind != chat.Clicked || q.Click.Action != chat.PassOn {
			continue
		}
		// It passes the message on as it is now.
		if a := t.answer(q.Click.Value); a != nil {
			call.Watch = append(call.Watch, a.ID)
			if a.At.Before(call.Since) {
				call.Since = a.At
			}
		}
	}
	for _, h := range t.Heard {
		if !h.At.Before(call.Since) {
			call.Known = append(call.Known, h)
		}
	}
	left := max(first.Came.Add(holdFor).Sub(began), time.Second)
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
			giveUp(ctx, t.in.Place, unordered, reason, "", first.Cause)
			t.Rooted = true
			return
		}
		for _, m := range seen.New {
			kind := chat.Written
			if t.heard(m.ID) != nil {
				kind = chat.Edited
			}
			t.hear(Queued{Event: chat.Event{Kind: kind, Place: t.in.Place, Direct: first.Direct, Message: m}, Came: began, Read: true})
		}
		for _, id := range seen.Gone {
			t.changed(Queued{Event: chat.Event{Kind: chat.Deleted, Message: chat.Message{ID: id}}})
		}
		if seen.Root {
			root = true
			if t.Run == "" && seen.Run != "" {
				t.shows(ctx, Shows{Run: seen.Run})
			}
		}
		if call.Cursor = seen.Next; call.Cursor == "" {
			break
		}
	}
	t.Read = began
	slices.SortStableFunc(t.Queue, func(a, b Queued) int { return a.when().Compare(b.when()) })
	if t.Run != "" || t.Rooted || root {
		t.Rooted = true
		return
	}
	// A thread that doesn't know its first message can't say what a reply is about
	// (TestAReplyComesBeforeTheOpener).
	if began.After(first.Came.Add(holdFor)) {
		t.Rooted = true
		return
	}
	for i := range t.Queue {
		t.Queue[i].Read = false
	}
	_, _ = workflow.AwaitWithTimeout(ctx, rootEvery, func() bool { return t.Run != "" })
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
	if t.Run == "" {
		return "no_run"
	}
	switch q.Kind {
	case chat.Edited, chat.Deleted:
		return t.changed(q)
	case chat.Clicked:
		return t.clicked(ctx, q)
	}
	m := q.Message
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
		return t.pass(ctx, r, q.Came)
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
// note, so when its answer is lost it doesn't go out again (TestANoteWhoseAnswerIsLost).
func (t *thread) tellOne(ctx workflow.Context, who string, l line, cause string, buttons ...chat.Button) bool {
	var a *Activities
	call := chat.TellCall{Place: t.in.Place, Person: who, Post: chat.Post{Run: t.Run, Parts: []chat.Part{{Line: l}}, Buttons: buttons}}
	for range 3 {
		var out chat.Result
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.TellPerson, Call[chat.TellCall]{Place: t.in.Place, Call: call, Cause: cause}).Get(ctx, &out); err != nil {
			out = lostAnswer
		}
		if out.Outcome != chat.Later {
			return out.Outcome != chat.Refused
		}
		if workflow.Sleep(ctx, min(max(out.Wait, time.Second), time.Minute)) != nil {
			break
		}
	}
	return false
}

// pass gives r, which came at came, to the run and its agent.
func (t *thread) pass(ctx workflow.Context, r Reply, came time.Time) string {
	sent := t.message(ctx, r, chat.RunMessageCall{Answer: true, Context: true})
	t.readRun = true
	switch {
	case (sent.Outcome == chat.Later || sent.Outcome == chat.Uncertain) && sent.Reason != chat.Full && workflow.Now(ctx).Before(came.Add(keepFor)):
		// The run takes a message with one ID once, so trying on can't double it
		// (TestAMessageWhoseHandlingFailed).
		workflow.GetLogger(ctx).Warn("a run didn't get a message yet", "run", t.Run, "reason", sent.Reason, "trace_id", spanContext(r.Cause).TraceID())
		return notYet
	case sent.Outcome == chat.Done:
		r.Number, r.Held, r.Turn, r.By = sent.Sent.Number, sent.Sent.Held, sent.Sent.Turn, workflow.Now(ctx).Add(engine.RunTurnTimeout)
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
	t.Owed = append(t.Owed, r)
	return "refused"
}

func (t *thread) message(ctx workflow.Context, r Reply, call chat.RunMessageCall) chat.RunMessaged {
	var a *Activities
	call.Place, call.Person, call.Message, call.Text, call.Run = t.in.Place, r.Person, r.ID, r.Text, t.Run
	var out chat.RunMessaged
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.MessageRun, Call[chat.RunMessageCall]{Place: t.in.Place, Call: call, Cause: r.Cause}).Get(ctx, &out); err != nil {
		out.Result = lostAnswer
	}
	return out
}

// changed notes what a person did to their message since the thread took it.
func (t *thread) changed(q Queued) string {
	id, did := q.Message.ID, edited
	if q.Kind == chat.Deleted {
		did = deleted
		t.Owed = slices.DeleteFunc(t.Owed, func(r Reply) bool { return r.ID == id })
		t.Kept = slices.DeleteFunc(t.Kept, func(kept string) bool { return kept == id })
	}
	for i := range t.Owed {
		if r := &t.Owed[i]; r.ID == id && r.Text != q.Message.Text {
			r.Text, r.Did = q.Message.Text, did
		}
	}
	if a := t.answer(id); a != nil {
		a.Text, a.Did = q.Message.Text, did
		if did == deleted {
			a.Text, a.Words = "", ""
		}
	}
	return "taken"
}

func (t *thread) clicked(ctx workflow.Context, q Queued) string {
	who := q.Click.Person.ID
	switch q.Click.Action {
	case chat.Stop:
		if t.Stopper == "" && !t.over() {
			t.Stopper = who
			t.readRun = true
		}
	case chat.Answer:
		var a answer
		if json.Unmarshal([]byte(q.Click.Value), &a) != nil {
			return "invalid"
		}
		i := t.task(a.ID)
		if i < 0 || len(t.Tasks[i].Note) > 0 {
			t.tellOne(ctx, who, words(decided), q.Cause)
			return "decided"
		}
		task := &t.Tasks[i]
		task.Note, task.Cause = answered(who, a), q.Cause
		if !a.Approved {
			t.Rejecters[a.ID] = who
		}
		t.readRun = true
	case chat.PassOn:
		return t.passOn(ctx, q)
	default:
		return "ignored"
	}
	return "taken"
}

// passOn sends the run a message that an approval kept back, for its writer and as it reads now
// (TestAskingForChanges).
func (t *thread) passOn(ctx workflow.Context, q Queued) string {
	who, a := q.Click.Person.ID, t.answer(q.Click.Value)
	var why line
	switch {
	case a == nil || a.Did == deleted:
		why = words(messageGone)
	case a.Person != who:
		why = line{raw("Only "), person(a.Person), raw(" can pass that message on. Reply with your own.")}
	case a.Number > 0:
		return "ignored"
	case a.Final:
		why = words(decisionIsOver)
	default:
		r := a.Reply
		r.Cause = q.Cause
		sent := t.message(ctx, r, chat.RunMessageCall{Approval: a.Held})
		t.readRun = true
		// Others can have answered meanwhile, which moves the answers.
		a = t.answer(q.Click.Value)
		switch {
		case sent.Outcome == chat.Done:
			if a != nil {
				a.Number, a.Final = sent.Sent.Number, false
			}
			t.Kept = slices.DeleteFunc(t.Kept, func(id string) bool { return id == r.ID })
			return "taken"
		case sent.Reason == chat.Over:
			why = words(noMore)
		case sent.Reason == chat.ApprovalOver:
			why = words(decisionIsOver)
		default:
			why = words(messageRefusal(sent.Result))
		}
	}
	t.tellOne(ctx, who, why, q.Cause)
	return "refused"
}
