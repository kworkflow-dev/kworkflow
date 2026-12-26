package thread

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// Heard is a message as the thread last heard of it.
type Heard struct {
	ID      string
	At      time.Time `json:",omitzero"`
	Edited  time.Time `json:",omitzero"`
	Deleted bool      `json:",omitempty"`
}

// Queued is an event that waits for its turn. Read says that the thread was read after it came, so that
// those before it are in the queue.
type Queued struct {
	chat.Event
	Came  time.Time
	Read  bool   `json:",omitempty"`
	Cause string `json:",omitempty"`
}

// Delivered is an event and the trace that it came in.
type Delivered struct {
	Event chat.Event
	Cause string `json:",omitempty"`
}

func sizeOf(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}

// room says whether what waits is small enough to be carried to another run of the workflow.
func (t *thread) room() bool {
	size := 0
	for _, q := range t.Queue {
		size += sizeOf(q.Event)
	}
	return len(t.Queue) <= maxQueue && size <= maxQueued
}

// hearAll takes each event and each run to show from its signal. It doesn't wait in a Receive, because Workflow looks at
// the length of the channel before it ends, and a signal that a Receive just got no longer counts there.
func (t *thread) hearAll(ctx workflow.Context) {
	for workflow.Await(ctx, func() bool { return t.events.Len() > 0 || t.shown.Len() > 0 }) == nil {
		for t.events.Len() > 0 {
			var d Delivered
			if t.events.ReceiveAsync(&d) && t.hear(Queued{Event: d.Event, Came: workflow.Now(ctx), Cause: d.Cause}) {
				t.stirred = true
			}
		}
		for t.shown.Len() > 0 {
			var s Shows
			if t.shown.ReceiveAsync(&s) {
				t.shows(ctx, s)
			}
		}
	}
}

// clickID starts the ID of a click.
const clickID = "click/"

// idOf is what tells e from the other events of a thread, but for an edit's time.
func idOf(e chat.Event) string {
	if e.Click != nil {
		return clickID + strings.Join([]string{e.Message.ID, e.Click.Person.ID, e.Click.At.UTC().Format(time.RFC3339Nano)}, "/")
	}
	return e.Message.ID
}

func (t *thread) heard(id string) *Heard {
	if i := slices.IndexFunc(t.Heard, func(h Heard) bool { return h.ID == id }); i >= 0 {
		return &t.Heard[i]
	}
	return nil
}

// knows says whether the thread has e. A message is known by its place in the chat and not by a
// delivery, because a read of the thread finds messages that also came as events
// (TestAMessageComesTwice).
func (t *thread) knows(e chat.Event) bool {
	h := t.heard(idOf(e))
	switch {
	case h == nil:
		return e.Kind == chat.Written && e.Message.At.Before(t.Cut)
	case h.Deleted, e.Kind == chat.Written, e.Kind == chat.Clicked:
		return true
	}
	return e.Kind == chat.Edited && !e.Message.Edited.After(h.Edited)
}

// hear puts q in the queue, and returns false when the thread has it.
func (t *thread) hear(q Queued) bool {
	if t.knows(q.Event) {
		return false
	}
	id := idOf(q.Event)
	h := t.heard(id)
	if h == nil {
		t.Heard = append(t.Heard, Heard{ID: id, At: q.Message.At})
		h = &t.Heard[len(t.Heard)-1]
		if q.Kind == chat.Edited && !q.Message.At.Before(t.Cut) {
			// The edit came before the message, which nobody has acted on. One from before the cut
			// counts as taken (TestAnEditFromBeforeTheCut).
			q.Kind = chat.Written
		}
	}
	h.Edited, h.Deleted = q.Message.Edited, q.Kind == chat.Deleted
	i := slices.IndexFunc(t.Queue, func(w Queued) bool { return w.Click == nil && idOf(w.Event) == id })
	switch {
	case i >= 0 && q.Kind == chat.Edited:
		t.Queue[i].Message = q.Message
	case i >= 0 && q.Kind == chat.Deleted && t.Queue[i].Kind == chat.Written:
		t.Queue = slices.Delete(t.Queue, i, i+1)
	default:
		t.Queue = append(t.Queue, q)
	}
	return true
}

// trim forgets what a long thread can do without. The messages it forgets count as taken.
func (t *thread) trim() {
	if extra := len(t.Heard) - maxHeard; extra > 0 {
		for _, h := range t.Heard[:extra] {
			if !h.At.Before(t.Cut) {
				t.Cut = h.At.Add(1)
			}
			for _, about := range []string{replyKey, heardKey, lateKey, cardKey, overKey} {
				delete(t.Told, about+h.ID)
			}
		}
		t.Heard = slices.Clone(t.Heard[extra:])
	}
	t.Unplaced = t.Unplaced[max(0, len(t.Unplaced)-maxUnplaced):]
	for sizeOf(t.Unplaced) > maxQueued {
		t.Unplaced = t.Unplaced[1:]
	}
	t.Decided = t.Decided[max(0, len(t.Decided)-maxDecided):]
	t.Cards = t.Cards[max(0, len(t.Cards)-maxCards):]
	if t.Run == "" {
		clear(t.Rejecters)
		maps.DeleteFunc(t.Told, func(key string, _ bool) bool {
			return (strings.HasPrefix(key, taskKey) || strings.HasPrefix(key, answerKey)) && !slices.ContainsFunc(t.Asked, func(a Ask) bool { return a.asks(key) })
		})
	}
	// Nothing asks again what any other message shows.
	changes := map[string]bool{t.First: true}
	for _, c := range t.Changes {
		changes[c.Message] = true
	}
	for _, c := range t.Cards {
		changes[c.Message] = true
	}
	for _, task := range slices.Concat(t.Tasks, t.Decided) {
		changes[task.Message] = true
	}
	for _, a := range t.Answers {
		changes[a.Message] = true
	}
	maps.DeleteFunc(t.Shown, func(message, _ string) bool { return !changes[message] })
	size := 0
	for i := range slices.Backward(t.Answers) {
		a := &t.Answers[i]
		if size += len(a.Words) + len(a.Text); size > maxWords {
			a.Words, a.Text = "", ""
		}
	}
}
