// Package thread has the workflow of one chat thread. It takes what people do in the thread one at a
// time and in order, follows the run that the thread shows, and decides, remembers and retries what the
// thread says. A bridge does what the chat service needs, as package chat describes.
//
// Until runs signal their threads and a bridge delivers events, nothing starts these workflows.
package thread

import (
	"cmp"
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	// WorkflowName is the workflow type of a chat thread.
	WorkflowName = "ChatThread_v1"
	// eventUpdate gives a thread something that a person did, and showUpdate the run it shows.
	eventUpdate = "event"
	showUpdate  = "show"
	// RunChangedSignal says that the thread's run changed, and TurnEndedSignal that an agent ended a
	// turn. They carry nothing, because the thread reads what is new.
	RunChangedSignal = "run-changed"
	TurnEndedSignal  = "turn-ended"
)

const (
	// slowRead is how soon a thread reads its run without a signal, for one that got lost
	// (TestALostSignal). While nothing changes, each wait is twice the one before, up to slowestRead
	// (TestAnIdleThreadReadsLessOften). The bridge reads the threads again, for events that it didn't
	// deliver.
	slowRead    = 5 * time.Minute
	slowestRead = 30 * time.Minute
	// holdFor is how long a message waits for a thread that can't be read, to come after those before it.
	holdFor = 5 * time.Minute
	// clickWait is how long the thread waits to hear who answered a task or stopped its run in the chat,
	// when it reads that first.
	clickWait = 10 * time.Second
	// keepFor is how long after its run's end a thread tries to post what the chat service refuses.
	keepFor = 24 * time.Hour
	// loseAfter is how long a thread may be refused its run before it gives that up.
	loseAfter = 15 * time.Minute

	// updatesPerRun is how many updates one run of the workflow takes before it continues as new.
	// Temporal takes 2,000.
	updatesPerRun = 1000
	// maxQueue and maxQueued bound the events that wait, in number and in bytes, and maxEvent bounds one.
	maxQueue  = 500
	maxQueued = 512 << 10
	maxEvent  = 128 << 10
	// maxHeard is how many messages a thread remembers, and maxWords how many bytes of agents' answers.
	// maxCards is how many open cards it remembers, and maxUnplaced how many messages that it can't place.
	maxHeard    = 1000
	maxCards    = 50
	maxUnplaced = 50
	// maxDecided is for a click that comes much later than the decision.
	maxDecided = 10
	maxWords   = 512 << 10
)

// The types of the errors with which a thread refuses an update.
const (
	errKnown   = "Known"
	errInvalid = "Invalid"
	errFull    = "Full"
)

// ID is the workflow ID of the thread at p.
func ID(p chat.Place) string {
	parts := []string{"chat"}
	for _, s := range []string{p.Service, p.Workspace, p.Channel, p.Thread} {
		parts = append(parts, url.PathEscape(s))
	}
	return strings.Join(parts, "/")
}

// Input starts a thread's workflow.
type Input struct {
	Place chat.Place
	// Previous is the execution of the workflow before this one, or "". Its State is this one's, too.
	Previous string `json:",omitempty"`
	// UpdatesPerRun replaces updatesPerRun when it isn't 0. It is in the input, so that a new default
	// doesn't change how an open thread replays.
	UpdatesPerRun int `json:",omitempty"`
	// Carried is what the run before a continue-as-new knew.
	Carried *State `json:",omitempty"`
}

// State is what a thread knows. A thread that ends returns it, for the next execution with its ID.
type State struct {
	// Heard are the messages and clicks that the thread took, and those of before Cut count as taken.
	Heard []Heard   `json:",omitempty"`
	Cut   time.Time `json:",omitzero"`
	// Queue are the events that the thread hasn't acted on.
	Queue []Queued `json:",omitempty"`
	// Read is when the last read of the thread began that worked, and Rooted says that the thread knows
	// its first message, or gave up on it.
	Read   time.Time `json:",omitzero"`
	Rooted bool      `json:",omitempty"`
	// Blind says that it gave up, and Unplaced are the messages that came then. Nobody can say whom they
	// are for until the thread knows its run or its first message.
	Blind    bool     `json:",omitempty"`
	Unplaced []Queued `json:",omitempty"`

	// Began is when the thread began to show the run. The first message has what the run did before.
	Began time.Time `json:",omitzero"`
	// Run is the run that the thread shows, or "", First the message that shows what it does now, and
	// Closed when it closed.
	Run    string    `json:",omitempty"`
	First  string    `json:",omitempty"`
	Closed time.Time `json:",omitzero"`
	// About is the Work that somebody asked for in the thread, and Since when the run took the thread
	// over from what was there before. Shared says that others had written in it.
	About  string    `json:",omitempty"`
	Since  time.Time `json:",omitzero"`
	Shared bool      `json:",omitempty"`
	// Called says that the thread's first message mentions the bot, and Rootless that somebody deleted it.
	Called   bool `json:",omitempty"`
	Rootless bool `json:",omitempty"`
	// Cards are the questions whether to start a run.
	Cards []Card `json:",omitempty"`
	// Told has the keys of what the thread posted or is about to.
	Told map[string]bool `json:",omitempty"`
	// Tasks are those whose end the thread doesn't show yet.
	Tasks []Task `json:",omitempty"`
	// Decided are tasks whose posts show how they ended and not yet by whom.
	Decided []Task `json:",omitempty"`
	// Rejecters are who rejected a task in the chat, by task, and Stopper is who stopped the run there.
	Rejecters map[string]string `json:",omitempty"`
	Stopper   string            `json:",omitempty"`
	// Owed are the messages that no post answers yet, and Answers the posts that each answer one. Kept
	// are the messages that an approval kept from the run and that nobody passed on.
	Owed    []Reply  `json:",omitempty"`
	Answers []Answer `json:",omitempty"`
	Kept    []string `json:",omitempty"`
	// Latest is when somebody last wrote in the thread, the bot included.
	Latest time.Time `json:",omitzero"`

	// Posts wait to go out in this order, and Changes each until its message shows it. Shown has the
	// digest of what a message shows that can change.
	Posts   []Sending         `json:",omitempty"`
	Changes []Sending         `json:",omitempty"`
	Shown   map[string]string `json:",omitempty"`
}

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

// Shows tells a thread the run it shows. First is the message that shows what the run does now, or ""
// when the thread has none and posts it. Began is when First had the run as it was then. Digest is First's,
// or "" when nobody knows which text of it the chat service has.
type Shows struct {
	Run    string
	First  string    `json:",omitempty"`
	Began  time.Time `json:",omitzero"`
	Digest string    `json:",omitempty"`
}

type thread struct {
	State
	in Input

	run   *inbox.RunDetail
	turns map[int]engine.Turn
	// loaded says that the thread has what the execution before it knew.
	loaded bool
	// readRun and readTurns ask for a read, and decide for a look at what to say.
	readRun, readTurns, decide bool
	// runAt and turnsAt are when the last read began that worked, and refusedAt is when the first of
	// those in a row that were refused did.
	runAt, turnsAt, refusedAt time.Time
	digest                    string
	// stirred says that something happened since the last slow read.
	stirred bool
	// busy counts what is under way and can't be carried to another run. posting is the key of
	// the post that the chat service may be getting now.
	busy    int
	posting string
	// stopping says that the workflow is about to continue as new.
	stopping bool
	updates  int
	// clicks are the clicks that the thread waits to hear of, by what they are about, and until when.
	clicks map[string]time.Time
}

// Workflow is a chat thread. It ends when its run is over and it owes nothing.
func Workflow(ctx workflow.Context, in Input) (State, error) {
	t := &thread{in: in, readRun: true, readTurns: true, turns: map[int]engine.Turn{}, clicks: map[string]time.Time{}}
	if in.Carried != nil {
		t.State, t.loaded = *in.Carried, true
	}
	t.fill()
	if err := workflow.SetUpdateHandlerWithOptions(ctx, eventUpdate, t.accept, workflow.UpdateHandlerOptions{Validator: t.validate}); err != nil {
		return State{}, err
	}
	if err := workflow.SetUpdateHandler(ctx, showUpdate, t.show); err != nil {
		return State{}, err
	}
	workflow.Go(ctx, t.listen)
	if !t.loaded {
		if err := t.load(ctx); err != nil {
			return State{}, err
		}
	}
	for _, r := range t.Owed {
		t.expect(ctx, r)
	}
	for _, loop := range []func(workflow.Context){t.takeAll, t.takeUrgent, t.followRun, t.followTurns, t.say, t.post, t.change, t.tick} {
		workflow.Go(ctx, loop)
	}
	// Nothing may come between the look at the queue and the end, so finished is the last thing that
	// this waits for (TestAnEventWhileTheThreadEnds).
	err := workflow.Await(ctx, func() bool {
		info := workflow.GetInfo(ctx)
		t.stopping = t.stopping || info.GetContinueAsNewSuggested() || t.updates >= cmp.Or(in.UpdatesPerRun, updatesPerRun)
		return t.finished() || t.stopping && t.busy == 0
	})
	if err != nil {
		return State{}, err
	}
	t.trim()
	if t.finished() {
		return t.State, nil
	}
	return State{}, workflow.NewContinueAsNewError(ctx, WorkflowName, Input{Place: in.Place, UpdatesPerRun: in.UpdatesPerRun, Carried: &t.State})
}

func (t *thread) fill() {
	if t.Told == nil {
		t.Told = map[string]bool{}
	}
	if t.Shown == nil {
		t.Shown = map[string]string{}
	}
	if t.Rejecters == nil {
		t.Rejecters = map[string]string{}
	}
}

// finished says that the thread owes nothing and that nothing more can come of its run.
func (t *thread) finished() bool {
	return t.loaded && t.busy == 0 && len(t.Queue) == 0 && len(t.Posts) == 0 && len(t.Changes) == 0 && !t.decide &&
		(t.Run == "" || t.over() && len(t.Owed) == 0 && len(t.Tasks) == 0)
}

// over says that the thread told how its run ended, or gave up on that.
func (t *thread) over() bool { return t.Told[closedKey] }

// load takes what the last execution with the thread's ID knew. Without that, a message that came again
// would be new (TestAThreadThatEndedKnowsItsMessages).
func (t *thread) load(ctx workflow.Context) error {
	var a *Activities
	var before State
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, loadOptions), a.LoadThread, t.in.Previous, workflow.Now(ctx)).Get(ctx, &before); err != nil {
		return err
	}
	// What came while the activity ran is in t, and nothing has acted on it.
	// So all of it is judged by what the last execution knew (TestAnEditThatStartsTheThread).
	came, shown := t.Queue, Shows{Run: t.Run, First: t.First, Began: t.Began, Digest: t.Shown[t.First]}
	t.State, t.loaded = before, true
	t.fill()
	for _, q := range came {
		t.hear(q)
	}
	t.shows(ctx, shown)
	return nil
}

// listen notes each signal at once. A read forgets the signal before it begins, so one that comes
// meanwhile makes another read (TestASignalDuringARead).
func (t *thread) listen(ctx workflow.Context) {
	runs, turns := workflow.GetSignalChannel(ctx, RunChangedSignal), workflow.GetSignalChannel(ctx, TurnEndedSignal)
	s := workflow.NewSelector(ctx)
	s.AddReceive(runs, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil); t.readRun, t.stirred = true, true })
	s.AddReceive(turns, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil); t.readTurns, t.stirred = true, true })
	for ctx.Err() == nil {
		s.Select(ctx)
	}
}

// tick asks for the slow reads.
func (t *thread) tick(ctx workflow.Context) {
	for every := slowRead; ; {
		sooner, err := workflow.AwaitWithTimeout(ctx, every, func() bool { return t.stirred && every > slowRead })
		if err != nil {
			return
		}
		if every = min(2*every, slowestRead); t.stirred {
			every = slowRead
		}
		t.stirred = false
		if !sooner {
			t.readRun, t.readTurns = true, true
		}
	}
}

// begin waits until due says that there is work, and counts it as busy. It returns false when the
// workflow is over.
func (t *thread) begin(ctx workflow.Context, due func() bool) bool {
	if workflow.Await(ctx, func() bool { return !t.stopping && due() }) != nil {
		return false
	}
	t.busy++
	return true
}

func (t *thread) validate(_ workflow.Context, d Delivered) error {
	e := d.Event
	place := e.Place
	size := sizeOf(e)
	queued := 0
	for _, q := range t.Queue {
		queued += sizeOf(q.Event)
	}
	switch {
	case place != t.in.Place || e.Message.ID == "" || !slices.Contains([]chat.Kind{chat.Written, chat.Edited, chat.Deleted, chat.Clicked}, e.Kind) || (e.Kind == chat.Clicked) != (e.Click != nil):
		return refuse(errInvalid, "the event isn't one of this thread")
	case size > maxEvent:
		return refuse(errInvalid, "the event is too large")
	case t.knows(e):
		// A refused update costs no history, and a bridge that reads the thread again repeats them all.
		return refuse(errKnown, "the thread has the event")
	case len(t.Queue) >= maxQueue || queued+size > maxQueued:
		return refuse(errFull, "too many events wait")
	}
	return nil
}

func refuse(kind, why string) error { return temporal.NewApplicationError(why, kind) }

func sizeOf(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}

func (t *thread) accept(ctx workflow.Context, d Delivered) error {
	t.updates++
	t.stirred = true
	t.hear(Queued{Event: d.Event, Came: workflow.Now(ctx), Cause: d.Cause})
	return nil
}

// show tells the thread its run. Someone's message can have started the thread before the opener did
// (TestAReplyComesBeforeTheOpener).
func (t *thread) show(ctx workflow.Context, s Shows) error {
	t.updates++
	t.shows(ctx, s)
	return nil
}

func (t *thread) shows(ctx workflow.Context, s Shows) {
	switch {
	case s.Run == "":
	case t.Run == s.Run:
		// The opener says it again when it can have missed a signal.
		t.readRun, t.readTurns = true, true
	case t.Run != "":
		workflow.GetLogger(ctx).Error("a thread was told of a second run", "run", t.Run, "refused", s.Run)
	default:
		t.Run, t.readRun, t.stirred = s.Run, true, true
		t.Shared = s.First == "" && slices.ContainsFunc(t.Heard, func(h Heard) bool { return h.ID != t.in.Place.Thread && !strings.HasPrefix(h.ID, clickID) })
		t.place()
		if s.First != "" {
			t.First, t.Began, t.Rooted = s.First, s.Began, true
			t.Told[firstKey], t.Shown[s.First] = true, s.Digest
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
	case !t.loaded:
		return false
	case h == nil:
		return e.Kind == chat.Written && e.Message.At.Before(t.Cut)
	case h.Deleted, e.Kind == chat.Written, e.Kind == chat.Clicked:
		return true
	}
	return e.Kind == chat.Edited && !e.Message.Edited.After(h.Edited)
}

// hear puts q in the queue, unless the thread has it.
func (t *thread) hear(q Queued) {
	if !t.loaded {
		t.Queue = append(t.Queue, q)
		return
	}
	if t.knows(q.Event) {
		return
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
}

// trim forgets what a long thread can do without. The messages it forgets count as taken.
func (t *thread) trim() {
	if extra := len(t.Heard) - maxHeard; extra > 0 {
		for _, h := range t.Heard[:extra] {
			if h.At.After(t.Cut) {
				t.Cut = h.At
			}
		}
		t.Heard = slices.Clone(t.Heard[extra:])
	}
	t.Unplaced = t.Unplaced[max(0, len(t.Unplaced)-maxUnplaced):]
	t.Decided = t.Decided[max(0, len(t.Decided)-maxDecided):]
	t.Cards = t.Cards[max(0, len(t.Cards)-maxCards):]
	size := 0
	for i := range slices.Backward(t.Answers) {
		a := &t.Answers[i]
		if size += len(a.Words) + len(a.Text); size > maxWords {
			a.Words, a.Text = "", ""
		}
	}
}
