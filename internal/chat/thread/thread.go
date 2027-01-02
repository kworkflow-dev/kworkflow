// Package thread has the workflow of one chat thread. It takes what people do in the thread one at a
// time and in order, follows the run that the thread shows, and decides, remembers and retries what the
// thread says. A bridge does what the chat service needs, as package chat describes.
package thread

import (
	"cmp"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	// WorkflowName is the workflow type of a chat thread.
	WorkflowName = "ChatThread_v1"
	// eventSignal gives a thread something that a person did, and showSignal the run it shows.
	eventSignal = "event"
	showSignal  = "show"
	// missedSignal has a thread look for messages that nobody delivered.
	missedSignal = "missed"
	// latestMemo is the memo of a thread that ended, with its State.Latest.
	latestMemo = "latest"
	// directMemo is the memo of a thread in a person's direct messages with the bot.
	directMemo = "direct"
)

const (
	// slowRead is how soon a thread reads its run without a signal, for one that got lost
	// (TestALostSignal). While nothing changes, each wait is twice the one before, up to
	// slowestRead (TestAnIdleThreadReadsLessOften).
	slowRead    = 5 * time.Minute
	slowestRead = 30 * time.Minute
	// workRead is how soon a thread reads its run without a signal while an agent works, because nobody signals the
	// tool calls that the first message counts (TestToolCallsWithoutASignal).
	workRead = time.Minute
	// holdFor is how long a message waits for a thread that can't be read, to come after those before it.
	holdFor = 5 * time.Minute
	// clickWait is how long the thread waits to hear who answered a task or stopped its run in the chat,
	// when it reads that first.
	clickWait = 10 * time.Second
	// keepFor is how long a thread waits for the messages that it knows it lacks, and tries to give the run a message.
	// After the run's end it is how long the thread tries to post what the chat service refuses.
	keepFor = 24 * time.Hour
	// loseAfter is how long a thread may be refused its run before it gives that up.
	loseAfter = 15 * time.Minute

	// continueAfter is the length of the history after which the workflow continues as new. Temporal suggests it at
	// 4,096 events, but Deliver has to tell a thread that is behind by its history (maxHistory).
	continueAfter = 1000
	// maxCarried is how many bytes of State the workflow continues with, because Temporal takes 2 MiB of input.
	// maxTexts is how many of them each list with texts gets at most (TestWhatAThreadCarriesIsBounded).
	maxCarried = 1536 << 10
	maxTexts   = 256 << 10
	// maxQueue and maxQueued bound the events that wait when the workflow continues as new, in number and in
	// bytes. MaxEvent bounds one as JSON. A text of 40,000 characters fits, whatever they are
	// (TestEachLongTextFits).
	maxQueue  = 500
	maxQueued = 2 * maxTexts
	MaxEvent  = 256 << 10
	// maxOwed and maxPosts are how many messages without an answer and how many posts a thread has when it takes no
	// more messages. Those wait in its queue.
	maxOwed  = 200
	maxPosts = 50
	// maxHeard is how many messages a thread remembers, and how many clicks, and maxAnswers how many posts that each
	// answer one. maxCards is how many open cards it remembers, and maxUnplaced how many messages that it can't place.
	maxHeard    = 1000
	maxAnswers  = 300
	maxCards    = 50
	maxUnplaced = 50
	maxDecided  = 10
	maxNotified = 100
)

// Input starts a thread's workflow.
type Input struct {
	Place chat.Place
	// Previous is the execution of the workflow before this one, or "". Its State is this one's, too.
	Previous string `json:",omitempty"`
	// Ended is when Previous ended, or zero when it still ran just before this execution began.
	Ended time.Time `json:",omitzero"`
	// ContinueAfter replaces continueAfter when it isn't 0. It is in the input, so that a new default
	// doesn't change how an open thread replays.
	ContinueAfter int `json:",omitempty"`
	// Carried is what the run before a continue-as-new knew.
	Carried *State `json:",omitempty"`
}

// State is what a thread knows. A thread that ends returns it, for the next execution with its ID.
type State struct {
	// Heard are the messages that the thread took, and those of before Cut count as taken. Clicks has the clickID
	// of each click that it took.
	Heard  []Heard   `json:",omitempty"`
	Cut    time.Time `json:",omitzero"`
	Clicks []string  `json:",omitempty"`
	// Queue are the events that the thread hasn't acted on, in the order of Queued.compare. The thread has all that
	// belongs before those that came by Ordered, or went on without it.
	Queue   []Queued  `json:",omitempty"`
	Ordered time.Time `json:",omitzero"`
	// Behind is set while the thread lacks messages that it knows of, because it had no room for them or a read of the
	// thread stopped halfway. It has when the first of them was written and when it came, and no text.
	Behind *Queued `json:",omitempty"`
	// The thread has what was written before Read. UnreadSince is when the reads of the thread began to fail, or zero
	// when the last one worked. Rooted says that the thread knows its first message, or gave up on it.
	Read        time.Time `json:",omitzero"`
	UnreadSince time.Time `json:",omitzero"`
	// Missed is since when the chat may have messages that nobody delivered, or zero. The thread doesn't end before it
	// has looked for them (TestWhatNobodyDelivered).
	Missed time.Time `json:",omitzero"`
	Rooted bool      `json:",omitempty"`
	// Direct is chat.Event.Direct.
	Direct bool `json:",omitempty"`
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
	// RootRefused says that the server refused the writer of the thread's first message before the thread took
	// it. Called then stays zero, whatever becomes of that message (TestNothingComesOfARefusedMessage).
	RootRefused bool `json:",omitempty"`
	// Cards are the questions whether to start a run.
	Cards []Card `json:",omitempty"`
	// Queued counts the posts that the thread queued and the messages that people wrote.
	Queued int `json:",omitempty"`
	// Refused are the people whom the thread told, newest last, that it takes no message from them. A message that the run
	// takes from one removes them.
	Refused []string `json:",omitempty"`
	// Told has the keys of what the thread posted or is about to.
	Told map[string]bool `json:",omitempty"`
	// Showed is the number of the last post about events that the thread took from the run. Messages has, for each post,
	// where its messages begin. EventPosts has the messages that can still change, by slot (see slotOf).
	Showed     int               `json:",omitempty"`
	Messages   map[int]Messages  `json:",omitempty"`
	EventPosts map[string]string `json:",omitempty"`
	// Promised has the messages, by slot, that say that the run will read their events. One that leaves the run's list
	// loses that line (TestAPostThatLeavesTheListPromisesNothing).
	Promised map[string]chat.Post `json:",omitempty"`
	// Tasks are those whose end the thread doesn't show yet.
	Tasks []Task `json:",omitempty"`
	// Decided are tasks whose posts show how they ended and not yet by whom.
	Decided []Task `json:",omitempty"`
	// Rejecters are who rejected a task in the chat, by task, and Stopper is who stopped the run there.
	Rejecters map[string]string `json:",omitempty"`
	Stopper   string            `json:",omitempty"`
	// Owed are the messages that no post answers yet, and Answers the posts that each answer one.
	Owed    []Reply  `json:",omitempty"`
	Answers []Answer `json:",omitempty"`
	// Offers are the messages whose writers may still get the button that interrupts the agent.
	Offers []Offer `json:",omitempty"`
	// Marks are on the messages that the bot has and hasn't answered.
	Marks []Mark `json:",omitempty"`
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
	// Wrote is when a person last did.
	Wrote time.Time `json:",omitzero"`

	// Worked is how much of each agent task's work the thread has shown, by the task's namespace, agent and ID (WorkCall.Shown).
	Worked map[string]int `json:",omitempty"`

	// Posts wait to go out in this order, and Changes each until its message shows it. Shown has the
	// digest of what a message shows that can change.
	Posts   []Sending         `json:",omitempty"`
	Changes []Sending         `json:",omitempty"`
	Shown   map[string]string `json:",omitempty"`

	// Going is the message that says that I'm at work on a step, and how that goes.
	Going *Going `json:",omitempty"`

	// At is where the run shows, once the thread knows, and Gone the channel in which the bot can't write any more.
	// Asker is who asked for the run, whom a channel's questions mention.
	At    chat.Place `json:",omitzero"`
	Gone  chat.Place `json:",omitzero"`
	Asker string     `json:",omitempty"`
}

// Shows tells a thread the run it shows. First is the message that shows what the run does now, or ""
// when the thread has none and posts it. Began is when First had the run as it was then. Digest is First's,
// or "" when nobody knows which text of it the chat service has.
type Shows struct {
	Run    string
	First  string    `json:",omitempty"`
	Began  time.Time `json:",omitzero"`
	Digest string    `json:",omitempty"`
	// At, Gone and Asker are as in State.
	At    chat.Place `json:",omitzero"`
	Gone  chat.Place `json:",omitzero"`
	Asker string     `json:",omitempty"`
}

type thread struct {
	State
	in Input
	// events, shown and missed have the signals that the thread hasn't taken.
	events, shown, missed workflow.ReceiveChannel

	run   *inbox.RunDetail
	turns map[int]engine.Turn
	// pressing are the messages for which pressed waits.
	pressing map[int]bool
	// talk is what the last read for the first of Asked found.
	talk TalkSeen
	// readRun, readTurns, readTalk and readThread ask for a read, and decide for a look at what to say. A read that a
	// signal asked for sets runSignaled or talkSignaled.
	readRun, readTurns, readTalk, readThread, decide, runSignaled, talkSignaled bool
	// runAt and turnsAt are when the last read began that worked, and refusedAt is when the first of
	// those in a row that were refused did.
	runAt, turnsAt, refusedAt time.Time
	digest                    string
	// cause is the trace of what the last signal of the run was about.
	cause string
	// runUnread and talkUnread say that the last read of the run, or of the conversation with the agent, failed or takes
	// long. Only the run's says what the line of the work may claim (TestTheLineOfTheWorkIgnoresAFailedReadOfTheConversation).
	runUnread, talkUnread bool
	// denied says that the last read was refused for good, and failedAt is when the reads that fail began.
	denied   bool
	failedAt time.Time
	// stirred says that something happened since the last slow read.
	stirred bool
	// busy counts what is under way and can't be carried to another run. posting is the key of
	// the post that the chat service may be getting now.
	busy    int
	posting string
	// telling cancels the private note that is on its way to a person.
	telling map[string]workflow.CancelFunc
	// status says that the chat may show what an agent does, and sent counts the posts, each of which takes that away.
	status, stale bool
	sent          int
	// holding says that the posts wait for the last look at an agent's work, and settled is the runAt at which a ShowWork
	// found nothing more to show.
	holding bool
	settled time.Time
	// stopping says that the workflow is about to continue as new.
	stopping bool
	// dropped counts the clicks and deletions that the queue had no room for.
	dropped int
	// clicks are the clicks that the thread waits to hear of, by what they are about, and until when.
	clicks map[string]time.Time
	// asker is who asked for the run, as the last read of it says. slow says that the next read of the run is a
	// slow one.
	asker string
	slow  bool
}

// Workflow is a chat thread. It ends when its run is over and it owes nothing.
func Workflow(ctx workflow.Context, in Input) (State, error) {
	t := &thread{in: in, pressing: map[int]bool{}, events: workflow.GetSignalChannel(ctx, eventSignal), shown: workflow.GetSignalChannel(ctx, showSignal), missed: workflow.GetSignalChannel(ctx, missedSignal),
		readRun: true, turns: map[int]engine.Turn{}, clicks: map[string]time.Time{}}
	if in.Carried != nil {
		t.State = *in.Carried
	} else {
		// The thread takes no event before this, because an edit would then be a new message
		// (TestAnEditThatStartsTheThread).
		var a *Activities
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, loadOptions), a.LoadThread, in, workflow.GetInfo(ctx).WorkflowStartTime).Get(ctx, &t.State); err != nil {
			return State{}, err
		}
	}
	t.fill()
	if in.Carried == nil && t.Run == "" && in.Place.Whole() && in.Place.Home.Channel != "" {
		// A message in a new channel can come before its thread, and the bridge can drop it (TestAChannelsFirstMessage).
		t.Missed = workflow.Now(ctx).Add(rereadAfter)
	}
	for _, r := range t.Owed {
		t.expect(ctx, r)
	}
	t.readWhatIsOwed()
	for _, loop := range []func(workflow.Context){t.hearAll, t.listen, t.takeAll, t.takeUrgent, t.followRun, t.followTurns, t.followTalk, t.say, t.post, t.change, t.keepStatus, t.keepGoing, t.keepHeld, t.followWork, t.keepMarks, t.tick, t.noteDirect, t.reread} {
		workflow.Go(ctx, loop)
	}
	// Nothing may come between the look at the queue and the end, so finished is the last thing that
	// this waits for (TestNothingIsLeftWhenAThreadEnds). When a signal comes after the look, Temporal
	// refuses the end, and the thread looks again (TestAnEventAfterTheLastLook).
	err := workflow.Await(ctx, func() bool {
		info := workflow.GetInfo(ctx)
		t.stopping = (t.stopping || info.GetContinueAsNewSuggested() || info.GetCurrentHistoryLength() >= cmp.Or(in.ContinueAfter, continueAfter)) &&
			(t.room() || t.UnreadSince.IsZero() || t.Behind != nil || info.GetCurrentHistorySize() >= maxHistoryBytes)
		return t.events.Len() == 0 && t.shown.Len() == 0 && t.missed.Len() == 0 && (t.finished() || t.stopping && t.busy == 0)
	})
	if err != nil {
		return State{}, err
	}
	if t.trim(); t.dropped > 0 {
		giveUp(ctx, in.Place, lostEvents, chat.Full, "", "")
	}
	if t.finished() {
		return t.State, workflow.UpsertMemo(ctx, map[string]any{latestMemo: t.Latest})
	}
	return State{}, workflow.NewContinueAsNewError(ctx, WorkflowName, Input{Place: in.Place, ContinueAfter: in.ContinueAfter, Carried: &t.State})
}

func (t *thread) fill() {
	if t.telling == nil {
		t.telling = map[string]workflow.CancelFunc{}
	}
	if t.Told == nil {
		t.Told = map[string]bool{}
	}
	if t.Shown == nil {
		t.Shown = map[string]string{}
	}
	if t.Messages == nil {
		t.Messages = map[int]Messages{}
	}
	if t.EventPosts == nil {
		t.EventPosts = map[string]string{}
	}
	if t.Promised == nil {
		t.Promised = map[string]chat.Post{}
	}
	if t.Rejecters == nil {
		t.Rejecters = map[string]string{}
	}
}

// full says that the thread owes so much that it takes no more messages for now.
func (t *thread) full() bool {
	return len(t.Owed) >= maxOwed || len(t.Posts) >= maxPosts
}

// finished says that the thread owes nothing and that nothing more can come of its run.
func (t *thread) finished() bool {
	return t.busy == 0 && !t.status && len(t.Queue) == 0 && t.Behind == nil && t.Missed.IsZero() && len(t.Posts) == 0 && len(t.Changes) == 0 && t.nextMark() < 0 && !t.decide &&
		len(t.Asked) == 0 && len(t.Tasks) == 0 && (t.Run == "" || t.over() && len(t.Owed) == 0)
}

// over says that the thread told how its run ended, or gave up on that.
func (t *thread) over() bool { return t.Told[closedKey] }

// listen notes each signal at once. A read forgets the signal before it begins, so one that comes
// meanwhile makes another read (TestASignalDuringARead).
func (t *thread) listen(ctx workflow.Context) {
	runs, turns := workflow.GetSignalChannel(ctx, engine.RunChangedSignal), workflow.GetSignalChannel(ctx, engine.TurnChangedSignal)
	s := workflow.NewSelector(ctx)
	s.AddReceive(runs, func(c workflow.ReceiveChannel, _ bool) {
		c.Receive(ctx, &t.cause)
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

// noteDirect lets the server see that the thread is in direct messages, which only some bridges may hear of.
func (t *thread) noteDirect(ctx workflow.Context) {
	if workflow.Await(ctx, func() bool { return t.Direct }) == nil {
		_ = workflow.UpsertMemo(ctx, map[string]any{directMemo: true})
	}
}

// runWorks says that the run is at work, as far as the thread can read.
func (t *thread) runWorks() bool {
	working, _ := t.atWork()
	return t.Run != "" && working != ""
}

// tick asks for the slow reads.
func (t *thread) tick(ctx workflow.Context) {
	for every := slowRead; ; {
		sooner, err := workflow.AwaitWithTimeout(ctx, every, func() bool {
			return t.stirred && every > slowRead || every > workRead && t.runWorks()
		})
		if err != nil {
			return
		}
		// A read that is refused stays so for long, and a failed one doesn't (TestARefusedRead).
		failing := t.unread() && t.refusedAt.IsZero()
		switch {
		case t.runWorks():
			every = workRead
		case t.stirred || failing || every < slowRead:
			every = slowRead
		default:
			every = min(2*every, slowestRead)
		}
		t.stirred = false
		if !sooner {
			t.slow = true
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
	t.readThread = t.readThread || !t.UnreadSince.IsZero() || !t.Missed.IsZero()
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

// shows tells the thread its run. Someone's message can have started the thread before the opener did
// (TestAReplyComesBeforeTheOpener).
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
		t.Shared = s.First == "" && (t.talked() || slices.ContainsFunc(t.Heard, func(h Heard) bool { return h.ID != t.in.Place.Thread }))
		t.place()
		if t.Starting != nil {
			t.About, t.Since = t.Starting.About, t.Starting.At
		}
		if s.First != "" {
			t.First, t.Began, t.Rooted = s.First, s.Began, true
			t.Told[firstKey], t.Shown[s.First] = true, s.Digest
			// The server drops a reply to the opener's post that comes before this workflow begins. The chat service
			// can show it late, so this reads twice (TestAReplyBeforeTheThreadsWorkflow).
			t.readThread = true
			readSoon(ctx, &t.readThread)
		}
	}
	t.placed(s)
}

// unread says that the read which the thread depends on failed, or takes long: the run's with a run, and otherwise the
// conversation's while a message waits for an answer (TestWhichReadTheThreadDependsOn).
func (t *thread) unread() bool {
	if t.Run != "" {
		return t.runUnread
	}
	return t.talkUnread && len(t.Asked) > 0 && !t.Asked[0].Lost
}
