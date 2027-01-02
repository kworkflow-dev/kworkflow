package thread

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

const (
	// cardKey starts the key of an open card, and overKey that of one that is over.
	cardKey = "ask/"
	overKey = "asked/"
	// joinedKey is the key of the post that says that a run took the thread over.
	joinedKey = "joined"

	// maxCard is how many characters of a run a card shows, and maxLeft how many of what it leaves out.
	maxCard = 3000
	maxLeft = 200

	askUnread  = "I couldn't look up what I can start, so I did nothing with your message. Send it again in a minute."
	askTooLong = "That's too long for me to show you before I start it, so I started nothing. Ask with less in it."
	// askNoCard goes before the command that starts what the card would have.
	askNoCard   = "I can't show my question here, so I started nothing. To start this, write "
	askWrite    = "I can't show my question here, so I started nothing. To start this, write just the phrase in this thread, so that the run can read it."
	askUnsure   = "I don't know yet whether that started. If it did, its checklist shows up soon, here or in a channel of its own. Give it a few minutes before you ask again."
	pressGone   = "You can't start this, or it's no longer offered."
	askOver     = "This is already settled. To start something, ask again."
	askTaken    = "A run works here already, so I started nothing. To start another, ask in another thread or channel."
	cardOver    = "This can't be started any more."
	cardGone    = "The message that asked for this was changed or deleted, so I took my question back. To start something, ask again."
	notHere     = "This channel no longer shows this workflow's runs, so I started nothing."
	askNoThread = "I couldn't read the messages here, so I did nothing. Try again in a minute."
	threadGone  = "This thread's first message is gone, so I can't tell what the thread is about, and your message went nowhere. Start a new thread to talk to me."
	// askOther answers a request in a run's thread.
	askOther = "I started nothing for that, because a run works here already. To start something new, ask in another thread or channel. I didn't take your message for the work here either. If you meant it for that, say it in other words."
	joined   = "From now on, replies here are about this run."
)

// Card is a question whether to start Work, which the message ID asked for.
type Card struct {
	Work
	ID     string
	Person string
	At     time.Time
	// Left says what of the message the card leaves out.
	Left string `json:",omitempty"`
	// Message is the ID of the message that shows the card, once it is there. Gone says that the message
	// that asked was changed or deleted.
	Message string `json:",omitempty"`
	Gone    bool   `json:",omitempty"`
}

// body is what the card asks, with exactly what a click on Start starts.
func (c Card) body() []chat.Part {
	return []chat.Part{{Line: line{person(c.Person), raw(", shall I start this?")}}, {Typed: c.text()}}
}

func (w Work) text() string {
	lines := []string{w.Namespace + "/" + w.Workflow}
	for _, name := range slices.Sorted(maps.Keys(w.Input)) {
		v, ok := w.Input[name].(string)
		if !ok {
			b, _ := json.Marshal(w.Input[name])
			v = string(b)
		}
		lines = append(lines, name+": "+v)
	}
	if w.ThreadInput != "" {
		lines = append(lines, w.ThreadInput+": what this thread says")
	}
	return strings.Join(lines, "\n")
}

func (c Card) post() chat.Post {
	p := chat.Post{Key: cardKey + c.ID, Parts: c.body(), Buttons: []chat.Button{
		{Action: chat.Start, Label: "Start", Value: c.ID, Primary: true}, {Action: chat.Cancel, Label: "Cancel", Value: c.ID}}}
	if c.Left != "" {
		p.Parts = append(p.Parts, chat.Part{Line: words("Left out: " + c.Left + ". Once it has started, reply here with anything it should know."), Small: true})
	}
	return p
}

// ask does what a message says in a thread that has no run.
func (t *thread) ask(ctx workflow.Context, q Queued) string {
	m := q.Message
	if m.ID == t.in.Place.Thread && m.Mention {
		t.Called = m.At
	}
	// An edit doesn't take back what the agent may have (TestAnEditWhileNobodyKnows).
	sent := t.Unsure == m.ID
	forBot := q.Direct || m.Mention || sent
	switch {
	case m.Person == nil:
		return "no_person"
	case forBot:
	case t.Blind:
		t.Unplaced = append(t.Unplaced, q)
		return "unplaced"
	case q.aside():
		return "mentions_others"
	case !t.in.Place.Whole() && (t.Called.IsZero() || m.At.Before(t.Called)) || m.Person.User == "":
		// Only a thread that began with a mention of the bot, or a whole channel, is a conversation with it.
		return "not_mentioned"
	}
	asked := t.request(ctx, m, q)
	noAccount, noThread := unmapped, askNoThread
	if asked.Agent {
		noAccount, noThread = agentUnmapped, agentUnread
	}
	switch {
	case waits(ctx, asked.Result, q):
		return notYet
	case asked.Reason == chat.NotShown || !forBot && !asked.Agent:
		return "ignored"
	case asked.Reason == chat.Unmapped || m.Person.User == "":
		t.tellWriter(ctx, q, words(noAccount))
		return "unmapped"
	case asked.Reason == chat.PersonRefused:
		t.tellOne(ctx, m.Person.ID, words(maybeKept), q.Cause)
		return "refused"
	case asked.Outcome != chat.Done:
		t.tellOne(ctx, m.Person.ID, words(askUnread), q.Cause)
		return "refused"
	case sent:
		return t.converse(ctx, q, asked)
	case t.Blind:
		// It can be a run's.
		t.tellOne(ctx, m.Person.ID, words(noThread), q.Cause)
		return "unreadable"
	case t.Rootless && !t.talked():
		// It can have been a run's.
		t.tellOne(ctx, m.Person.ID, words(threadGone), q.Cause)
		return "no_first_message"
	}
	refuse := func(l line, outcome string) string {
		t.tellOne(ctx, m.Person.ID, l, q.Cause)
		return outcome
	}
	attached := len(m.Files) > 0 || m.Forwarded
	switch {
	case q.Pressed && len(asked.Fits) == 0:
		// A press is never talk (TestAPressThatIsNoLongerOfferedIsNotTalk).
		return refuse(words(pressGone), "press_gone")
	case len(asked.Fits) > 1:
		return refuse(several(asked.Fits), "several_workflows")
	case len(asked.Fits) == 1:
		f := asked.Fits[0]
		switch {
		case f.Elsewhere != "":
			return refuse(line{raw("I started nothing, because I can't tell that " + f.Elsewhere + " belongs to what I'd work on (" + f.uses() + "). If it does, write the number instead of the link.")}, "link_elsewhere")
		case f.Whole && !attached:
			_, outcome := t.start(ctx, q, f.Work, m.ID, m.At)
			return outcome
		}
		return t.propose(ctx, q, f, attached)
	case asked.Need != "":
		return refuse(line{raw("I need " + asked.Need + ", so I started nothing. Write it like this: "), code(asked.Phrase)}, "lacks_a_value")
	case asked.Agent:
		return t.converse(ctx, q, asked)
	case len(asked.Phrases) == 0:
		return "no_agent"
	}
	said := words("I don't know what to start for that. You can ask me one of these:")
	for _, p := range asked.Phrases {
		said = append(said, raw("\n"), code(p))
	}
	return refuse(said, "no_request")
}

// uses are the texts of f's input, for its writer to compare with their link.
func (f Fit) uses() string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(f.Input)) {
		if v, ok := f.Input[name].(string); ok {
			out = append(out, name+": "+v)
		}
	}
	if len(out) == 0 {
		return f.Namespace + "/" + f.Workflow
	}
	return strings.Join(out, ", ")
}

func (t *thread) request(ctx workflow.Context, m chat.Message, q Queued) (out Asked) {
	var a *Activities
	call := Call[AskCall]{Place: t.in.Place, Call: AskCall{Person: m.Person.ID, Text: m.Text}, Cause: q.Cause}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, t.patience(m.ID)), a.ReadRequest, call).Get(ctx, &out); err != nil {
		out.Result = lostAnswer
	}
	return out
}

// Starting is a start that Message asked for, of a run about About. The thread belongs to that run from At on.
type Starting struct {
	Message string
	About   string
	At      time.Time
}

// began says whether the thread's run is the one that message asked for, though the answer to its start got
// lost. The thread starts nothing else while it tries that start again, so the run that the opener told of
// must be that one (TestARunThatShowsWhileItsStartWaits).
func (t *thread) began(message string) bool {
	return t.Run != "" && t.Starting != nil && t.Starting.Message == message
}

// start starts w for whoever did q, and says what they have to know. The message that asked for the run
// names it, so another try or another click gets the same run (TestAStartWhoseAnswerIsLost). While nobody knows
// whether it started, the tries go on, and what others ask in the thread waits. From at on, the thread is
// the run's.
func (t *thread) start(ctx workflow.Context, q Queued, w Work, message string, at time.Time) (r chat.Started, outcome string) {
	var a *Activities
	who := q.person()
	call := chat.StartCall{Place: t.in.Place, Person: who, Message: message, Namespace: w.Namespace, Workflow: w.Workflow, Version: w.Version, Input: w.Input, ThreadInput: w.ThreadInput, Until: at, Again: t.Starting != nil && t.Starting.Message == message}
	t.Starting = &Starting{Message: message, About: w.about(), At: at}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, t.patience(q.Message.ID)), a.StartRun, Call[chat.StartCall]{Place: t.in.Place, Call: call, Cause: q.Cause}).Get(ctx, &r); err != nil {
		r.Result = lostAnswer
	}
	switch {
	case t.began(message) && r.Outcome != chat.Done:
		t.Starting = nil
		return chat.Started{Outcome: chat.Done}, "started"
	case waits(ctx, r.Result, q):
		return r, notYet
	case r.Outcome == chat.Uncertain:
		t.tellOne(ctx, who, words(askUnsure), q.Cause)
		return r, "unconfirmed"
	}
	defer func() { t.Starting = nil }()
	switch {
	case r.Outcome != chat.Done && r.Reason == chat.NotShown:
		t.tellOne(ctx, who, words(notHere), q.Cause)
		return r, "refused"
	case r.Reason == chat.PersonRefused:
		t.tellOne(ctx, who, words(maybeKept), q.Cause)
		return r, "refused"
	case r.Outcome != chat.Done:
		why := "I can't start that. Try again later."
		if r.Why != "" {
			why = "I can't start that: " + r.Why + "."
		}
		t.tellOne(ctx, who, words(why), q.Cause)
		return r, "refused"
	case r.Run.AlreadyOpen:
		t.tellOne(ctx, who, t.alreadyOpen(ctx, r.Run.ID), q.Cause)
		return r, "already_open"
	}
	t.shows(ctx, Shows{Run: r.Run.ID})
	t.Marks = append(t.Marks, Mark{ID: message, Cause: q.Cause})
	// When this fails, a bridge that lists the run opens it (TestAnAskedRunHasOneThread).
	_ = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: sendFor}), a.OpenRun, Call[string]{Place: t.in.Place, Call: r.Run.ID}).Get(ctx, nil)
	return r, "started"
}

// alreadyOpen says that run was there first, with a link to its thread when it has one.
func (t *thread) alreadyOpen(ctx workflow.Context, run string) line {
	var a *Activities
	var at chat.Place
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.ThreadOf, run).Get(ctx, &at); err == nil && at.Thread != "" {
		return line{raw("This is "), chat.Piece{Text: "already under way", Link: &chat.Link{Place: at}}, raw(", so I started nothing new.")}
	}
	return line{raw("This is already under way in the run "), code(run), raw(", so I started nothing new.")}
}

// propose posts a card with exactly what f would start, for a message that says more than that or leaves a
// doubt whether its writer means it (TestWhatAnAskGets).
func (t *thread) propose(ctx workflow.Context, q Queued, f Fit, attached bool) string {
	m := q.Message
	c := Card{Work: f.Work, ID: m.ID, Person: m.Person.ID, At: m.At}
	if utf8.RuneCountInString(c.text()) > maxCard {
		t.tellOne(ctx, c.Person, words(askTooLong), q.Cause)
		return "too_long"
	}
	var left []string
	if f.Rest != "" && f.ThreadInput == "" {
		left = append(left, strconv.Quote(truncate(f.Rest, maxLeft)))
	}
	if attached {
		left = append(left, "what you attached")
	}
	c.Left = strings.Join(left, ", and ")
	t.Cards = append(t.Cards, c)
	t.queue(ctx, post{Post: c.post()}, q.Cause)
	return "asked_to_confirm"
}

func (t *thread) card(id string) *Card {
	if i := slices.IndexFunc(t.Cards, func(c Card) bool { return c.ID == id }); i >= 0 {
		return &t.Cards[i]
	}
	return nil
}

// withdraw takes back the open card for the message id, which its writer changed or deleted, because the
// card quotes it (TestACardGoesWithItsMessage).
func (t *thread) withdraw(ctx workflow.Context, id string) {
	c := t.card(id)
	if c == nil {
		return
	}
	c.Gone, c.Work, c.Left = true, Work{}, ""
	if at := t.waiting(cardKey + id); at >= 0 && t.unsent(at) {
		t.Posts = slices.Delete(t.Posts, at, at+1)
	} else if c.Message != "" {
		t.want(ctx, c.Message, chat.Post{Key: overKey + id, Parts: []chat.Part{{Line: words(cardGone)}}}, "")
	}
}

// noCard has a person start what a card would have, when the chat service doesn't take the card.
func (t *thread) noCard(ctx workflow.Context, id string) {
	c := t.card(id)
	if c == nil || c.Gone {
		return
	}
	card := *c
	t.Cards = slices.DeleteFunc(t.Cards, func(c Card) bool { return c.ID == id })
	if card.ThreadInput != "" {
		t.tellOne(ctx, card.Person, words(askWrite), "")
		return
	}
	t.tellOne(ctx, card.Person, line{raw(askNoCard), card.command()}, "")
}

// several is the note for phrases of several Workflows. A command reads no thread, so for a Workflow that
// reads it the note names the phrase to write, or says that an operator has to tell the phrases apart.
func several(fits []Fit) line {
	said := words("More than one workflow takes that, so I started nothing. Start the one you mean:")
	var phrases []string
	for _, f := range fits {
		if !slices.Contains(phrases, f.Phrase) {
			phrases = append(phrases, f.Phrase)
		}
	}
	for _, f := range fits {
		switch {
		case f.ThreadInput == "":
			said = append(said, raw("\n"), f.command())
		case len(phrases) == len(fits):
			said = append(said, raw("\nWrite "), code(f.Phrase), raw(" here for "+f.Namespace+"/"+f.Workflow+", which reads this thread."))
		default:
			return words("More than one workflow takes that, and one of them reads this thread, so I started nothing. An operator has to change one of their phrases.")
		}
	}
	return said
}
