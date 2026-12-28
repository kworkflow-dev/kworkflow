package thread

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

const (
	// settleFor is how long after its deadline a try whose answer is lost may still show up, when no
	// bridge said how long.
	settleFor = time.Minute
	// refusedEvery is how often the thread tries what the chat service refused, because an operator can
	// change that.
	refusedEvery = 5 * time.Minute
	// maxRefused is how many times the chat service may refuse to change a task's message before the
	// thread says in a message of its own how the task ended.
	maxRefused = 3
)

// Sending is a post on its way, or with Message what a message of the bot has to show.
type Sending struct {
	Post    chat.Post
	Message string `json:",omitempty"`
	// Since is when the thread first wanted it, and Next when it may try again.
	Since time.Time
	Next  time.Time `json:",omitzero"`
	// Unsure is chat.Attempt.Unsure for the next try.
	Unsure  time.Time `json:",omitzero"`
	Tries   int       `json:",omitempty"`
	Refused int       `json:",omitempty"`
	Cause   string    `json:",omitempty"`
	// Writers are the people who hear it when the thread gives up on Post.
	Writers []string `json:",omitempty"`
	// Unmark is chat.PostCall.Unmark.
	Unmark []string `json:",omitempty"`
}

// Marked is a message that the bridge marked. Number is its number in the run, or 0 for the one that started the run.
type Marked struct {
	ID     string
	Number int `json:",omitempty"`
}

// unmark forgets and returns the marked messages that nothing more happens to once p is there. One that waits in the
// run stays marked, whatever the thread says of it meanwhile (TestAMarkStaysUntilTheRunReadsTheMessage).
func (t *thread) unmark(p chat.Post) []string {
	if strings.HasPrefix(p.Key, replyKey) {
		return p.Answers
	}
	if t.Run == "" {
		return nil
	}
	var out []string
	t.Marked = slices.DeleteFunc(t.Marked, func(m Marked) bool {
		read := m.Number == 0 || t.run != nil && (t.run.Close != nil || !t.run.Waits(m.Number))
		if !read && (p.Kind != engine.KindAgent || !slices.Contains(p.Answers, m.ID)) {
			return false
		}
		out = append(out, m.ID)
		return true
	})
	return out
}

// attempt begins a try of s.
func (s *Sending) attempt(ctx workflow.Context) chat.Attempt {
	s.Tries++
	return chat.Attempt{SendBy: workflow.Now(ctx).Add(sendFor), Unsure: s.Unsure}
}

// after notes what became of the try a, and says whether it is done. When it isn't, why is set if the
// thread has to give up. closed is when the run closed, or zero.
func (s *Sending) after(ctx workflow.Context, a chat.Attempt, r chat.Result, closed time.Time) (done bool, why chat.Reason) {
	now := workflow.Now(ctx)
	// When only a part of a long post is there, the outcome is Uncertain, and the rest stays refused
	// (TestAnAnswerThatNobodyCanPost).
	hopeless := r.Reason == chat.Content || r.Reason == chat.Invalid || r.Reason == chat.TooLarge
	switch r.Outcome {
	case chat.Done:
		return true, ""
	case chat.Uncertain:
		// Until then the first try can still show up, and a second one would double it
		// (TestALostAnswerToAPost).
		s.Unsure = a.SendBy
		if s.Next = now.Add(r.Wait); r.Wait == 0 {
			s.Next = a.SendBy.Add(settleFor)
		}
	case chat.Refused:
		s.Refused++
		s.Next = now.Add(refusedEvery)
		workflow.GetLogger(ctx).Warn("the chat service refused a post", "post", s.Post.Key, "reason", r.Reason, traceKey, spanContext(s.Cause).TraceID())
	default:
		s.Next = now.Add(cmp.Or(r.Wait, min(time.Duration(s.Tries)*5*time.Second, time.Minute)))
	}
	if hopeless || !closed.IsZero() && now.After(closed.Add(keepFor)) && now.After(s.Since.Add(keepFor)) {
		return false, r.Reason
	}
	return false, ""
}

// closedFor is when the run closed that s is for. Without a run, s waits no longer than one does after that.
func (t *thread) closedFor(s *Sending) time.Time {
	if t.Run == "" {
		return s.Since
	}
	return t.Closed
}

// lostAnswer is what a call came to whose activity failed. A worker that died may have made it.
var lostAnswer = chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}

// queue has p go out after the posts that wait, unless the thread told it.
func (t *thread) queue(ctx workflow.Context, p post, cause string) {
	if t.Told[p.Key] {
		return
	}
	t.Told[p.Key] = true
	for _, key := range p.says {
		t.Told[key] = true
	}
	p.Run = t.Run
	t.Posts = append(t.Posts, Sending{Post: p.Post, Since: workflow.Now(ctx), Cause: cause, Writers: p.writers})
}

func (t *thread) waiting(key string) int {
	return slices.IndexFunc(t.Posts, func(s Sending) bool { return s.Post.Key == key })
}

// unsent says that the chat service can't have the post at i.
func (t *thread) unsent(i int) bool {
	return t.Posts[i].Unsure.IsZero() && t.posting != t.Posts[i].Post.Key
}

// want has message show p. Only the newest p counts, also when an older one is on its way
// (TestTheNewestTextWins).
func (t *thread) want(ctx workflow.Context, message string, p chat.Post, cause string) {
	i := slices.IndexFunc(t.Changes, func(s Sending) bool { return s.Message == message })
	if t.Shown[message] == gone || i < 0 && t.Shown[message] == digestOf(p) {
		return
	}
	if i < 0 {
		t.Changes = append(t.Changes, Sending{Message: message, Since: workflow.Now(ctx)})
		i = len(t.Changes) - 1
	}
	t.Changes[i].Post, t.Changes[i].Cause = p, cause
}

// gone is in State.Shown for a message that somebody deleted.
const gone = "gone"

// post sends the posts one after the other, so that a thread reads in order. The next one waits for one
// that the chat service doesn't take yet.
func (t *thread) post(ctx workflow.Context) {
	for t.pause(ctx, func() []Sending { return t.Posts[:min(1, len(t.Posts))] }) {
		t.busy++
		t.postNext(ctx)
		t.busy--
	}
}

// pause waits until one of list is due. It returns false when the workflow is over.
func (t *thread) pause(ctx workflow.Context, list func() []Sending) bool {
	for {
		if workflow.Await(ctx, func() bool { return !t.stopping && len(list()) > 0 }) != nil {
			return false
		}
		next := soonest(list())
		wait := list()[next].Next.Sub(workflow.Now(ctx))
		if wait <= 0 {
			return true
		}
		size := len(list())
		if _, err := workflow.AwaitWithTimeout(ctx, wait, func() bool { return t.stopping || len(list()) != size }); err != nil {
			return false
		}
	}
}

func soonest(list []Sending) int {
	next := 0
	for i := range list {
		if list[i].Next.Before(list[next].Next) {
			next = i
		}
	}
	return next
}

func (t *thread) postNext(ctx workflow.Context) {
	var a *Activities
	s := &t.Posts[0]
	if s.Tries == 0 {
		s.Unmark = t.unmark(s.Post)
	}
	call := chat.PostCall{Attempt: s.attempt(ctx), Place: t.in.Place, Post: s.Post, Unmark: s.Unmark}
	t.posting = s.Post.Key
	var out chat.Posted
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.PostMessage, Call[chat.PostCall]{Place: t.in.Place, Call: call, Cause: s.Cause}).Get(ctx, &out); err != nil {
		out.Result = lostAnswer
	}
	t.posting = ""
	// Others can have grown the list meanwhile, but this one stays first.
	s = &t.Posts[0]
	done, why := s.after(ctx, call.Attempt, out.Result, t.closedFor(s))
	if !done && why == "" {
		return
	}
	sent := *s
	t.Posts = slices.Delete(t.Posts, 0, 1)
	t.decide = true
	if done {
		t.Latest = workflow.Now(ctx)
		t.sent++
		t.posted(ctx, sent.Post, out.Messages)
		return
	}
	giveUp(ctx, t.in.Place, lostPost, why, sent.Post.Key, sent.Cause)
	t.posted(ctx, sent.Post, nil)
	said := unshown
	if strings.HasPrefix(sent.Post.Key, taskKey) {
		said = unasked
	}
	for _, who := range sent.Writers {
		t.tellOne(ctx, who, words(said), sent.Cause)
	}
}

// posted notes the message that shows p, when there is one. Only a post of one message can change.
func (t *thread) posted(ctx workflow.Context, p chat.Post, messages []string) {
	id, isCard := strings.CutPrefix(p.Key, cardKey)
	if isCard && len(messages) == 0 {
		t.noCard(ctx, id)
	}
	if len(messages) != 1 {
		return
	}
	t.Shown[messages[0]] = digestOf(p)
	if p.Key == firstKey {
		t.First = messages[0]
	}
	if c := t.card(id); isCard && c != nil {
		if c.Message = messages[0]; c.Gone {
			t.withdraw(ctx, id)
		}
	}
	if id, ok := strings.CutPrefix(p.Key, taskKey); ok {
		if i := t.task(id); i >= 0 {
			t.Tasks[i].Message = messages[0]
		}
	}
	if n, ok := strings.CutPrefix(p.Key, eventKey); ok {
		number, _ := strconv.Atoi(n)
		t.EventPosts[number] = messages[0]
	}
	if id, ok := strings.CutPrefix(p.Key, heardKey); ok {
		if a := t.answer(id); a != nil {
			a.Message = messages[0]
		}
	}
}

// change makes the bot's messages show what they should.
func (t *thread) change(ctx workflow.Context) {
	for t.pause(ctx, func() []Sending { return t.Changes }) {
		t.busy++
		t.changeNext(ctx)
		t.busy--
	}
}

func (t *thread) changeNext(ctx workflow.Context) {
	var a *Activities
	s := &t.Changes[soonest(t.Changes)]
	call := chat.ChangeCall{Attempt: s.attempt(ctx), Place: t.in.Place, Message: s.Message, Post: s.Post}
	cause := s.Cause
	var out chat.Result
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.ChangeMessage, Call[chat.ChangeCall]{Place: t.in.Place, Call: call, Cause: cause}).Get(ctx, &out); err != nil {
		out = lostAnswer
	}
	i := slices.IndexFunc(t.Changes, func(s Sending) bool { return s.Message == call.Message })
	s = &t.Changes[i]
	done, why := s.after(ctx, call.Attempt, out, t.closedFor(s))
	id, isTask := strings.CutPrefix(s.Post.Key, taskKey)
	switch {
	case done:
		t.Shown[call.Message] = digestOf(call.Post)
		if digestOf(s.Post) != t.Shown[call.Message] {
			s.Next, s.Unsure, s.Tries, s.Refused = time.Time{}, time.Time{}, 0, 0
			return
		}
	case out.Outcome == chat.Refused && out.Reason == chat.Gone:
		t.Shown[call.Message] = gone
	case isTask && (why != "" || s.Refused >= maxRefused):
		if j := t.task(id); j >= 0 {
			t.queue(ctx, t.Tasks[j].apart(), cause)
		}
	case why != "":
		giveUp(ctx, t.in.Place, lostChange, why, s.Post.Key, cause)
		t.Shown[call.Message] = digestOf(s.Post)
	default:
		return
	}
	t.Changes = slices.Delete(t.Changes, i, i+1)
	if isTask {
		if j := t.task(id); j >= 0 && t.Tasks[j].By == "" {
			t.Decided = append(t.Decided, t.Tasks[j])
		}
		t.Tasks = slices.DeleteFunc(t.Tasks, func(task Task) bool { return task.ID == id })
	}
}
