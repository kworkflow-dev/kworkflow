package thread

import (
	"cmp"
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

// Queued is an event that waits for its turn. First says that it goes before all others, because the thread began to
// act on it or it is the thread's first message.
type Queued struct {
	chat.Event
	Came  time.Time
	First bool   `json:",omitempty"`
	Cause string `json:",omitempty"`
}

// compare is the order in which a thread acts on a and b: that of the chat, where the ID decides between two of one
// moment (TestMessagesOfOneMoment).
func (a Queued) compare(b Queued) int {
	switch {
	case a.First == b.First:
		return cmp.Or(a.when().Compare(b.when()), strings.Compare(a.Message.ID, b.Message.ID))
	case a.First:
		return -1
	}
	return 1
}

// lineUp puts q where it belongs in the queue.
func (t *thread) lineUp(q Queued) {
	i, _ := slices.BinarySearchFunc(t.Queue, q, func(w, q Queued) int { return cmp.Or(w.compare(q), -1) })
	t.Queue = slices.Insert(t.Queue, i, q)
}

// ready says that the thread can act on q, because it has all that people wrote before q
// (TestABacklogComesBeforeWhatIsNew).
func (t *thread) ready(q Queued) bool {
	return q.First || !q.Came.After(t.Ordered) && (t.Behind == nil || q.compare(*t.Behind) <= 0)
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

// room says whether another run of the workflow can take the whole queue. One that is over that, in a thread that
// can't be read, acts on some of it first (TestAQueueHasABound).
func (t *thread) room() bool {
	size := 0
	for _, q := range t.Queue {
		size += sizeOf(q.Event)
	}
	return len(t.Queue) <= maxQueue && size <= maxQueued
}

// forget leaves in the queue what fits in room bytes. It forgets the messages after that, so that a read of the chat
// finds them again, and has the thread read before it acts on anything later (TestALongBacklogIsReadAgain). No read
// finds a click or a deletion, so those stay, up to maxQueue of them.
func (t *thread) forget(room int) {
	var kept []Queued
	size, messages, others := 0, 0, 0
	for _, q := range t.Queue {
		if q.Click != nil && slices.ContainsFunc(kept, func(w Queued) bool { return q.repeats(w) }) {
			continue
		}
		n := sizeOf(q.Event)
		if q.Kind == chat.Clicked || q.Kind == chat.Deleted || t.urgent(q) && n < 1<<10 {
			if others++; others > maxQueue {
				t.dropped++
			} else {
				kept = append(kept, q)
			}
			continue
		}
		messages++
		if size += n; messages <= maxQueue && size <= room {
			kept = append(kept, q)
			continue
		}
		t.unhear(q)
		if t.Behind == nil {
			t.Behind = &Queued{Kind: chat.Written, Place: q.Place, Message: chat.Message{ID: q.Message.ID, At: q.Message.At}, Came: q.Came, Cause: q.Cause}
		} else if q.Message.At.Before(t.Behind.Message.At) {
			t.Behind.Message.ID, t.Behind.Message.At = q.Message.ID, q.Message.At
		}
	}
	t.Queue = kept
}

// repeats says that q is the same person's click on the same button as w.
func (q Queued) repeats(w Queued) bool {
	return w.Click != nil && w.Message.ID == q.Message.ID && w.Click.Person == q.Click.Person && w.Click.Action == q.Click.Action && w.Click.Value == q.Click.Value
}

// unhear has the next read of the thread find q again.
func (t *thread) unhear(q Queued) {
	if q.Message.At.Before(t.Read) {
		t.Read = q.Message.At
	}
	if q.Kind == chat.Edited {
		if h := t.heard(q.Message.ID); h != nil {
			h.Edited = time.Time{}
		}
		return
	}
	t.Heard = slices.DeleteFunc(t.Heard, func(h Heard) bool { return h.ID == q.Message.ID })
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
				if t.bounded && t.Run == "" && s.First != "" {
					// The server drops a reply to the opener's post that comes before this workflow begins. The chat service
					// can show it late, so this reads twice (TestAReplyBeforeTheThreadsWorkflow).
					t.readThread = true
					readSoon(ctx, &t.readThread)
				}
				t.shows(ctx, s)
			}
		}
	}
}

// clickID is what tells a click from the others in a thread.
func clickID(e chat.Event) string {
	return strings.Join([]string{e.Message.ID, e.Click.Person.ID, e.Click.At.UTC().Format(time.RFC3339Nano)}, "/")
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
	if e.Click != nil {
		return slices.Contains(t.Clicks, clickID(e))
	}
	h := t.heard(e.Message.ID)
	switch {
	case h == nil:
		return e.Kind == chat.Written && e.Message.At.Before(t.Cut)
	case h.Deleted, e.Kind == chat.Written:
		return true
	}
	return e.Kind == chat.Edited && !e.Message.Edited.After(h.Edited)
}

// hear puts q in the queue, and returns false when the thread has it.
func (t *thread) hear(q Queued) bool {
	if t.knows(q.Event) {
		return false
	}
	t.Direct = t.Direct || q.Direct
	id := q.Message.ID
	if q.Click != nil {
		t.Clicks = append(t.Clicks, clickID(q.Event))
		// The message is the bot's own.
		q.Message = chat.Message{ID: id, At: q.Message.At}
		t.lineUp(q)
		return true
	}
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
	i := slices.IndexFunc(t.Queue, func(w Queued) bool { return w.Click == nil && w.Message.ID == id })
	switch {
	case i >= 0 && q.Kind == chat.Edited:
		w := t.Queue[i]
		w.Message = q.Message
		t.Queue = slices.Delete(t.Queue, i, i+1)
		t.lineUp(w)
	case i >= 0 && q.Kind == chat.Deleted && t.Queue[i].Kind == chat.Written:
		t.Queue = slices.Delete(t.Queue, i, i+1)
	default:
		t.lineUp(q)
	}
	return true
}

// over is how many of list, from the first on, have to give way so that the others take at most room bytes.
func over[T any](list []T, room int) int {
	for i := range slices.Backward(list) {
		if room -= sizeOf(list[i]); room < 0 {
			return i + 1
		}
	}
	return 0
}

// trim forgets what a long thread can do without, and more of it when that is too much to carry. The messages that it
// forgets count as taken, but for those that it reads again.
func (t *thread) trim() {
	for i := range max(0, len(t.Unplaced)-maxUnplaced) {
		t.unhear(t.Unplaced[i])
	}
	t.Unplaced = t.Unplaced[max(0, len(t.Unplaced)-maxUnplaced):]
	t.Decided = t.Decided[max(0, len(t.Decided)-maxDecided):]
	t.Answers = t.Answers[max(0, len(t.Answers)-maxAnswers):]
	t.Cards = t.Cards[max(0, len(t.Cards)-maxCards):]
	t.Kept = t.Kept[max(0, len(t.Kept)-maxHeard):]
	if t.Run == "" {
		clear(t.Rejecters)
		maps.DeleteFunc(t.Told, func(key string, _ bool) bool {
			return (strings.HasPrefix(key, taskKey) || strings.HasPrefix(key, answerKey)) && !slices.ContainsFunc(t.Asked, func(a Ask) bool { return a.asks(key) })
		})
	}
	t.Clicks = slices.Clone(t.Clicks[max(0, len(t.Clicks)-maxHeard):])
	// These came while the thread was behind (TestAThreadThatIsBehindIsBounded).
	most := max(0, len(t.Heard)-2*maxHeard)
	old := t.Heard[:most]
	t.Heard = slices.Clone(t.Heard[most:])
	for room := maxTexts; ; room /= 2 {
		t.shorten(room)
		if room == 0 || sizeOf(t.State) <= maxCarried {
			break
		}
	}
	extra := max(0, len(t.Heard)-maxHeard)
	for i, h := range t.Heard[:extra] {
		if t.Behind != nil && !h.At.Before(t.Behind.Message.At) {
			extra = i
			break
		}
	}
	for _, h := range slices.Concat(old, t.Heard[:extra]) {
		// A message from before the cut counts as taken, so the cut stays before those that the thread reads again.
		if !h.At.Before(t.Cut) && (t.Behind == nil || h.At.Before(t.Behind.Message.At)) {
			t.Cut = h.At.Add(1)
		}
		for _, about := range []string{replyKey, heardKey, lateKey, cardKey, overKey} {
			delete(t.Told, about+h.ID)
		}
	}
	t.Heard = t.Heard[extra:]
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
}

// shorten leaves at most room bytes of texts in each list that has some.
func (t *thread) shorten(room int) {
	t.forget(room * maxQueued / maxTexts)
	cut := over(t.Unplaced, room)
	for _, q := range t.Unplaced[:cut] {
		t.unhear(q)
	}
	t.Unplaced = t.Unplaced[cut:]
	t.Cards = t.Cards[over(t.Cards, room):]
	for i := range over(t.Owed, room) {
		t.Owed[i].Text = ""
	}
	for i := range over(t.Answers, room) {
		t.Answers[i].Words, t.Answers[i].Text = "", ""
	}
	for i := range over(t.Asked, room) {
		// The writer doesn't hear that the agent got the text from before an edit.
		t.Asked[i].Text, t.Asked[i].Near = "", nil
	}
	for _, tasks := range [][]Task{t.Tasks, t.Decided} {
		for i := range over(tasks, room) {
			tasks[i].Body = []chat.Part{{Line: words(tasks[i].title())}}
		}
	}
	cut = over(t.Changes, room)
	t.Changes = slices.Concat(slices.DeleteFunc(slices.Clone(t.Changes[:cut]), func(s Sending) bool {
		// The post keeps the agent's whole answer, and what became of the message is missing under it.
		return slices.ContainsFunc(s.Post.Parts, func(p chat.Part) bool { return p.Markdown != "" })
	}), t.Changes[cut:])
	for i := range over(t.Changes, room) {
		if post := &t.Changes[i].Post; len(post.Parts) > 0 {
			post.Parts = []chat.Part{{Line: words(firstLine(typed(post.Parts[0].Line) + post.Parts[0].Typed))}}
		}
	}
}
