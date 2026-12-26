// Package thread has the workflow of one chat thread. It takes what people do in the thread one at a
// time and in order, follows the run that the thread shows, and decides, remembers and retries what the
// thread says. A bridge does what the chat service needs, as package chat describes.
//
// Until runs signal their threads and a bridge delivers events, nothing starts these workflows.
package thread

import (
	"cmp"
	"net/url"
	"slices"
	"strings"
	"time"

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
	// RunChangedSignal says that the thread's run changed. TurnChangedSignal says that an agent ended a
	// turn, or asked a person something in it, or got the answer. They carry nothing, because the thread
	// reads what is new.
	RunChangedSignal  = "run-changed"
	TurnChangedSignal = "turn-changed"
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
	maxDecided  = 10
	maxWords    = 512 << 10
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
	// Called is since when the thread's first message mentions the bot, or zero, and Rootless says that
	// somebody deleted that message.
	Called   time.Time `json:",omitzero"`
	Rootless bool      `json:",omitempty"`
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
	// Starting is the start that may have worked, until its answer says so.
	Starting *Starting `json:",omitempty"`
	// Asked are the messages that the channel's agent has, in the order of their turns, and Turn is the
	// last one's that the thread knows.
	Asked []Ask `json:",omitempty"`
	Turn  int   `json:",omitempty"`
	// Unsure is the ID of the message that the agent may have, until an answer says so.
	Unsure string `json:",omitempty"`
	// Latest is when somebody last wrote in the thread, the bot included.
	Latest time.Time `json:",omitzero"`

	// Posts wait to go out in this order, and Changes each until its message shows it. Shown has the
	// digest of what a message shows that can change.
	Posts   []Sending         `json:",omitempty"`
	Changes []Sending         `json:",omitempty"`
	Shown   map[string]string `json:",omitempty"`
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
	// talk is what the last read for the first of Asked found.
	talk TalkSeen
	// loaded says that the thread has what the execution before it knew.
	loaded bool
	// readRun, readTurns and readTalk ask for a read, and decide for a look at what to say. A read that a
	// signal asked for sets runSignaled or talkSignaled.
	readRun, readTurns, readTalk, decide, runSignaled, talkSignaled bool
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
	t := &thread{in: in, readRun: true, turns: map[int]engine.Turn{}, clicks: map[string]time.Time{}}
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
	t.readWhatIsOwed()
	for _, loop := range []func(workflow.Context){t.takeAll, t.takeUrgent, t.followRun, t.followTurns, t.followTalk, t.say, t.post, t.change, t.tick} {
		workflow.Go(ctx, loop)
	}
	// Nothing may come between the look at the queue and the end, so finished is the last thing that
	// this waits for (TestNothingIsLeftWhenAThreadEnds).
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
		len(t.Asked) == 0 && len(t.Tasks) == 0 && (t.Run == "" || t.over() && len(t.Owed) == 0)
}

// over says that the thread told how its run ended, or gave up on that.
func (t *thread) over() bool { return t.Told[closedKey] }

// load takes what the last execution with the thread's ID knew. Without that, a changed message
// would be a new one (TestAnEditThatStartsTheThread).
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
	runs, turns := workflow.GetSignalChannel(ctx, RunChangedSignal), workflow.GetSignalChannel(ctx, TurnChangedSignal)
	s := workflow.NewSelector(ctx)
	s.AddReceive(runs, func(c workflow.ReceiveChannel, _ bool) {
		c.Receive(ctx, nil)
		t.readRun, t.runSignaled, t.stirred = true, true, true
	})
	s.AddReceive(turns, func(c workflow.ReceiveChannel, _ bool) {
		c.Receive(ctx, nil)
		t.readTurns, t.readTalk, t.talkSignaled, t.stirred = true, true, true, true
	})
	for ctx.Err() == nil {
		s.Select(ctx)
	}
}

// readSoon sets read after clickWait. The inbox can show what a signal is about a moment after the signal.
func readSoon(ctx workflow.Context, read *bool) {
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Sleep(ctx, clickWait) == nil {
			*read = true
		}
	})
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
			t.readWhatIsOwed()
		}
	}
}

// readWhatIsOwed asks for each read that can bring something. An agent's turns are only read while a
// message waits for one.
func (t *thread) readWhatIsOwed() {
	t.readRun = true
	t.readTurns = t.readTurns || t.firstTurn() != nil
	t.readTalk = t.readTalk || len(t.Asked) > 0
}

// begin waits until due says that there is work, and counts it as busy. It returns false when the
// workflow is over.
func (t *thread) begin(ctx workflow.Context, due func() bool) bool {
	return t.beginWhen(ctx, func() bool { return !t.stopping && due() })
}

func (t *thread) beginWhen(ctx workflow.Context, due func() bool) bool {
	if workflow.Await(ctx, due) != nil {
		return false
	}
	t.busy++
	return true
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
		t.readRun, t.readTurns, t.stirred = true, true, true
	case t.Run != "":
		workflow.GetLogger(ctx).Error("a thread was told of a second run", "run", t.Run, "refused", s.Run)
	default:
		t.Run, t.readRun, t.stirred = s.Run, true, true
		t.Shared = s.First == "" && slices.ContainsFunc(t.Heard, func(h Heard) bool { return h.ID != t.in.Place.Thread && !strings.HasPrefix(h.ID, clickID) })
		t.place()
		if t.Starting != nil {
			t.About, t.Since = t.Starting.About, t.Starting.At
		}
		if s.First != "" {
			t.First, t.Began, t.Rooted = s.First, s.Began, true
			t.Told[firstKey], t.Shown[s.First] = true, s.Digest
		}
	}
}
