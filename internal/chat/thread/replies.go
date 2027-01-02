package thread

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// stopKey is the key of the post that says who stopped the run, and heardKey starts the key of one
	// that answers a message.
	stopKey  = "stop"
	heardKey = "heard/"

	noText        = "I can only read text, so I didn't get your file."
	noMore        = "I've stopped taking messages."
	noReader      = "I'm not reading here any more. Mention me in another thread or channel if you need something new."
	noStatus      = "I can't see where this run is right now. Try again in a minute."
	noNote        = "I couldn't answer you in private."
	noAsk         = "I couldn't ask you in private whether to stop, so I'm going on. Write "
	noAskEnd      = " again, or press Stop on the first message here if it has the button."
	unmapped      = "I can't match your account here to a kworkflow user, so I can't act for you. Ask an operator for a Person record with your account here."
	personRefused = "I can't act for you right now. Ask an operator to check your kworkflow account."
	// maybeKept is for a call that can follow one whose answer was lost (TestARefusalAfterALostAnswer).
	maybeKept = "I can't act for you right now. Ask an operator to check your kworkflow account. I may not have kept what you sent. If nothing comes of it here, try again once your account works."
	// late follows the name of somebody whose message waits.
	late      = ", I can't take your message right now. I'll keep trying, so you don't need to send it again."
	lateClick = ", I can't do that right now. I'll keep trying, so you don't need to press it again."
	onIt      = " I'm on it."
	// editedAfter and editedBefore follow a person's name.
	editedAfter  = ", this is about your message from before you changed it."
	editedBefore = ", you changed your message before I answered, and I got only the old text. Send the new text as a new message."
	// editedLate and deletedLate follow the name of somebody whose message closes an approval.
	editedLate   = ", you changed your message after I took it, so the change doesn't count. Send the new text as a new message."
	deletedLate  = ", you deleted your message after I took it, so it still counts."
	replyRemoved = "The message I replied to was deleted, so I removed my reply."
	lostTrack    = "So many messages waited here that I lost track of some, and I can't read the messages here to find them. Send again what I haven't answered."
	answerCut    = "The rest of my answer is too long to show here."

	// What becomes of an approval's post that a message ended. changedPlan starts the post of a new version.
	readingFirst = "I'm reading a message about this first."
	askingAgain  = "A message came first, so I'm asking again."
	cameFirst    = "This is over, because a message came first."
	wasVersion   = "This was version %d."
	changedPlan  = "I changed the %s. This is version %d."

	// maxAnswered bounds the messages that one post answers.
	maxAnswered = 100
	// maxAnswer bounds an agent's answer in a run's thread, so that it is one message. A post of several
	// can't change, and an answer has to go when its question does (TestWhatAPersonDeletesGoes).
	maxAnswer = 3000
)

// The replies that are for the thread and not for the run, when they have no other word.
const (
	statusWord = "status"
	stopWord   = "stop"
)

// command is the word that text stands for, or "" when text is for the run.
func command(text string) string {
	switch strings.ToLower(strings.Trim(text, " \t\r\n.!?")) {
	case statusWord:
		return statusWord
	case stopWord, "stop it", "please stop", "stop please", "cancel":
		return stopWord
	}
	return ""
}

// change is what a person did to their message since the thread took it.
type change string

const (
	edited  change = "edited"
	deleted change = "deleted"
)

// Reply is a person's message to the run and what became of it.
type Reply struct {
	ID     string
	Person string
	At     time.Time
	// Digest is that of what the person wrote, as it reads now, and Lead its first line. Text is all of it, until
	// the run has it.
	Digest string `json:",omitempty"`
	Lead   string `json:",omitempty"`
	Text   string `json:"-"`
	// Number is the message's in the run, when the run took it. Late says that the run was over, or
	// took nothing more.
	Number int  `json:",omitempty"`
	Late   bool `json:",omitempty"`
	// Refusal says to Person why the run didn't get the message, or why they got no private note.
	Refusal []chat.Piece `json:",omitempty"`
	// Discussed is engine.MessageReceipt.Discussed.
	Discussed bool `json:",omitempty"`
	// Turn is the agent's turn that answers the message, or 0 when no agent does, and By when the thread
	// says where the run is instead.
	Turn int       `json:",omitempty"`
	By   time.Time `json:",omitzero"`
	Did  change    `json:",omitempty"`
	// Cause is the trace of the message.
	Cause string `json:",omitempty"`

	// Pressed is when the run took the writer's press on Interrupt now.
	Pressed time.Time `json:",omitzero"`

	// words are the agent's answer, once there is one. quiet says that none is missing: the agent had
	// nothing to say, or the agent that the writer interrupted has the message.
	words string
	quiet bool
}

// wrote notes what the person's message says now.
func (r *Reply) wrote(text string) {
	r.Digest, r.Lead, r.Text = digestOf(text), firstLine(strings.TrimSpace(text)), ""
}

// Answer is a post that answers one Reply, with all that it takes to change it.
type Answer struct {
	Reply
	// Also are the later messages that the same answer is for.
	Also []Reply `json:",omitempty"`
	// Message is the post's, once it is there.
	Message string `json:",omitempty"`
	// Words are the agent's, or "" for a post in which Said follows Fate. Agent says that they were an
	// agent's also when a thread that grew too large forgot them.
	Words string       `json:",omitempty"`
	Agent bool         `json:",omitempty"`
	Said  []chat.Piece `json:",omitempty"`
	// Quote says whose message the post is for, or is "".
	Quote string `json:",omitempty"`
	// Fate says what became of the message. Final says that it won't change any more.
	Fate  []chat.Piece
	Final bool `json:",omitempty"`
}

const (
	mayNotWrite = "I can't take messages from you here. Ask an operator if you need to write to me."
	noAccess    = "I couldn't take your message: this is long over, or you don't have access to it."
)

// messageRefusal says why a run didn't get a message. Everyone in the thread reads it, so it names no
// account.
func messageRefusal(r chat.Result) string {
	if r.Outcome != chat.Refused && r.Reason != chat.Full {
		return "I don't know whether I got your message. If nothing comes of it, send it again."
	}
	switch r.Reason {
	case chat.Full:
		return "too many messages are waiting, so I didn't take yours. Send it again later."
	case chat.TooLarge:
		return "your message is over 4 KiB, so I didn't take it. Send it as shorter messages."
	}
	return "I couldn't take your message."
}

// standing is a sentence or two on where a run is.
func standing(run inbox.RunDetail, stopper string) line {
	step := run.Current()
	switch {
	case run.Close != nil:
		return words("This is over.")
	case stopper != "":
		return line{person(stopper), raw(" asked me to stop, so I'm stopping. " + keepsOn)}
	case run.Stopping:
		return words("I'm stopping. " + keepsOn)
	case step == nil:
		return words("I'm between two steps.")
	}
	on := line{strong(named(run.Descriptions, step.Name))}
	about := func(before, after string) line { return append(append(words(before), on...), raw(after)) }
	switch {
	case step.Kind == ir.KindApproval && step.MessagesTo != "":
		return about("I'm waiting for a decision: ", ".")
	case step.Kind == ir.KindApproval:
		return about("I'm waiting for a decision: ", ". A reply here doesn't decide it.")
	case step.Asks != "":
		return dotted(line{raw("It's your turn: "), strong(step.Asks)})
	case step.Now != "":
		return dotted(line{raw("Now: "), strong(step.Now)})
	case step.Kind == ir.KindWaitEvent:
		return about("I'm waiting for an event: ", ".")
	case step.EndsLast():
		return about("I'm on ", chat.EndsLastNow)
	case step.TriesAgain():
		return about("I'm on ", chat.TriesSoon)
	case step.AsksSomeone() || len(run.Tasks) > 0:
		return about("I'm on ", ", and I'm waiting for an answer. A reply here doesn't give it.")
	}
	return about("I'm on ", ".")
}

// became says what became of replies.
func became(run inbox.RunDetail, replies []Reply) line {
	var refusals []line
	var read, waiting int
	var late bool
	var waits engine.Fate
	for _, r := range replies {
		switch {
		case len(r.Refusal) > 0:
			said := append(line{person(r.Person), raw(", ")}, r.Refusal...)
			if !slices.ContainsFunc(refusals, func(l line) bool { return slices.Equal(l, said) }) {
				refusals = append(refusals, said)
			}
		case r.Late:
			late = true
		default:
			if fate := run.Fate(r.Number); fate == engine.FateTaken {
				read++
			} else {
				waiting, waits = waiting+1, fate
			}
		}
	}
	yours := func(n int) string {
		switch {
		case n < read+waiting:
			return fmt.Sprintf("%d of your messages", n)
		case n == 1:
			return "your message"
		}
		return fmt.Sprintf("your %d messages", n)
	}
	step, it := cmp.Or(run.Current(), &engine.StepState{}), "it"
	if waiting > 1 {
		it = "them"
	}
	later := "I'll read " + yours(waiting) + " later, if I get to " + it + "."
	var had, next, over line
	if read > 0 {
		had = words("Got " + yours(read) + ".")
	}
	switch {
	case waits == engine.FateNoAgent && run.Close != nil:
		next = words("I may have finished before I read " + yours(waiting) + ".")
	case waits == engine.FateNoAgent:
		next = words("I'm stopping, so I won't read " + yours(waiting) + ".")
	case waits == engine.FateDiscussed:
		next = line{raw("Got " + yours(waiting) + ". I'll go back to "), strong(named(run.Descriptions, step.MessagesTo)), raw(" with " + it + ".")}
	case waits == engine.FateStepEnd:
		next = line{raw("I'll read " + yours(waiting) + " when "), strong(named(run.Descriptions, step.Name)), raw(" is done.")}
	case waits == engine.FateUsedUp:
		next = words("I can't go back to an earlier step for messages any more, so " + later)
	case waits == engine.FateTurnEnd:
		next = words("I'll read " + yours(waiting) + " when I finish what I'm doing, if there's time.")
	case waits == engine.FateNextAgent:
		next = words(later)
	case waits == engine.FateUnanswered:
		next = words("I couldn't answer " + yours(waiting) + ". I'll try again later, if I get to " + it + ".")
	}
	switch {
	case late && run.Close != nil:
		over = words(noReader)
	case late:
		over = words(noMore)
	}
	return sentences(append([]line{had, next, over}, refusals...)...)
}

// forAgent says whether run got r and its agent has to answer it.
func (r Reply) forAgent(run inbox.RunDetail) bool {
	return run.Agent != "" && r.Number > 0 && !r.Discussed
}

// unanswered says that an agent should have answered r and didn't. For a message that ended an approval or a wait, that
// is so while it waits again, or when the run ended the agent's visit (TestAQuestionThatNobodyAnswers).
func (r Reply) unanswered(run inbox.RunDetail) bool {
	if r.Discussed {
		return run.Waits(r.Number) || !slices.ContainsFunc(run.MessageReports, func(m engine.MessageReport) bool { return m.Number >= r.Number }) &&
			stepOf(run.Steps, func(s engine.StepState) bool {
				return s.Back != nil && s.Back.Status == engine.StatusReplied && s.Status != engine.StatusSucceeded
			}) != nil
	}
	return r.forAgent(run) && r.words == "" && !r.quiet
}

// missed says how many of replies the agent of a run that stops didn't answer.
func missed(run inbox.RunDetail, replies []Reply) line {
	n := 0
	for _, r := range replies {
		// Of one that ended an approval and waits again, the thread says that nobody will read it.
		if r.unanswered(run) && (!r.Discussed || !run.Waits(r.Number)) {
			n++
		}
	}
	if n == 0 {
		return nil
	}
	return words("I didn't get to answer " + countOf(n, "message") + ".")
}

// lost says how many messages to a run that ended reached no agent of a step, and how many got no
// answer, which can be the same ones (TestTheLastLineCountsAMessageOnce).
func lost(run inbox.RunDetail, replies []Reply) line {
	unread, unanswered, both := len(run.Waiting), 0, 0
	for _, r := range replies {
		if r.unanswered(run) {
			unanswered++
			if run.Waits(r.Number) {
				both++
			}
		}
	}
	var out []line
	what := "message"
	if unread > 0 {
		said := countOf(unread, what) + " still waited for me"
		switch {
		case both == 0:
		case unread == 1:
			said += ", and I didn't get to answer it"
		case both == unread:
			said += ", and I didn't get to answer them"
		default:
			said += fmt.Sprintf(", and I didn't get to answer %d of them", both)
		}
		out, what = append(out, words(said+".")), "other message"
	}
	if n := unanswered - both; n > 0 {
		out = append(out, words("I didn't get to answer "+countOf(n, what)+"."))
	}
	return sentences(out...)
}

// answerFor is the post that answers r alone. When it won't be right under r, it says whose message it
// answers (TestWhichReplyAnAnswerIsFor).
func answerFor(run inbox.RunDetail, r Reply, under bool) Answer {
	a := Answer{Reply: r, Fate: became(run, []Reply{r}), Said: standing(run, "")}
	switch {
	case r.Did == edited:
		a.Said = line{person(r.Person), raw(editedBefore)}
	case r.words != "":
		a.Words, a.Agent, a.Said = r.words, true, nil
	case r.quiet:
		a.Said = nil
	case r.unanswered(run):
		a.Said = sentences(words("I couldn't answer that."), a.Said)
	}
	if r.Did == "" && !under && r.Lead != "" {
		a.Quote = `"` + r.Lead + `"`
	}
	return a
}

func (r Reply) quoted() chat.Part {
	return chat.Part{Line: line{person(r.Person), raw(`: "` + r.Lead + `"`)}, Small: true}
}

func (a Answer) all() []Reply { return slices.Concat([]Reply{a.Reply}, a.Also) }

func (a Answer) changed() bool {
	return slices.ContainsFunc(a.all(), func(r Reply) bool { return r.Did != "" })
}

// forget takes the words out of an answer whose messages are all deleted, because they can repeat those.
func (a *Answer) forget() {
	if !slices.ContainsFunc(a.all(), func(r Reply) bool { return r.Did != deleted }) {
		a.Words = ""
	}
}

// post is a as it reads after what its writer did to the message. It says what became of the message before the
// agent's words, which can say otherwise (TestWhatBecomesOfAMessageComesFirst). A quote bar marks those, so that
// they don't pass for kworkflow's. It quotes no words that a person changed or deleted. The agent's answer to a
// deleted message can repeat it, so that goes too.
func (a Answer) post(run string) chat.Post {
	p := chat.Post{Key: heardKey + a.ID, Run: run, Answers: []string{a.ID}}
	if a.Discussed {
		p.Answers = nil
		var late []chat.Part
		for _, r := range a.all() {
			p.Answers = append(p.Answers, r.ID)
			switch {
			case r.Did == edited:
				late = append(late, chat.Part{Line: line{person(r.Person), raw(editedLate)}})
			case r.Did == deleted:
				late = append(late, chat.Part{Line: line{person(r.Person), raw(deletedLate)}})
			case a.Quote != "":
				p.Parts = append(p.Parts, r.quoted())
			}
		}
		switch {
		case a.Words != "":
			p.Kind = engine.KindAgent
			p.Parts = append(p.Parts, chat.Part{Markdown: a.Words, Quote: true})
		case len(a.Said) == 0:
			p.Parts = append(p.Parts, chat.Part{Line: a.Fate})
		}
		if len(a.Said) > 0 {
			p.Parts = append(p.Parts, chat.Part{Line: a.Said})
		}
		p.Parts = append(p.Parts, late...)
		return p
	}
	gone := a.Did == deleted && (a.Agent || a.Quote != "")
	switch {
	case gone:
		p.Parts = append(p.Parts, chat.Part{Line: words(replyRemoved)})
	case a.Quote != "" && a.Did == edited:
		p.Parts = append(p.Parts, chat.Part{Line: line{person(a.Person), raw(editedAfter)}, Small: true})
	case a.Quote != "":
		p.Parts = append(p.Parts, a.quoted())
	}
	p.Parts = append(p.Parts, chat.Part{Line: a.Fate})
	switch {
	case gone:
	case a.Agent:
		p.Kind = engine.KindAgent
		p.Parts = append(p.Parts, chat.Part{Markdown: truncate(a.Words, maxAnswer), Quote: true})
		if len([]rune(a.Words)) > maxAnswer {
			p.Parts = append(p.Parts, chat.Part{Line: words(answerCut), Small: true})
		}
	case len(a.Said) > 0:
		p.Parts = append(p.Parts, chat.Part{Line: a.Said})
	}
	return p
}

// reads is the approval whose message an agent answers now, or "". The run says it only for one with a document.
func reads(run inbox.RunDetail) string {
	switch {
	case run.Close != nil || run.Stopping:
	case run.Reading != "":
		return run.Reading
	case run.AsksAgain():
		return run.Current().Back.From
	}
	return ""
}

// asked is the open task of the approval that run is at, and at says whether it is at one that the thread can show.
func asked(run inbox.RunDetail) (item *inbox.TaskItem, at bool) {
	now := run.Current()
	if now == nil || now.Kind != ir.KindApproval || run.Elsewhere {
		return nil, false
	}
	if i := slices.IndexFunc(run.Tasks, func(item inbox.TaskItem) bool { return item.Step == now.Name }); i >= 0 {
		return &run.Tasks[i], true
	}
	return nil, true
}

// answerRead tells what became of replies, which ended an approval or came while I read one. changed says that the
// approval's post tells of a new version. A message that needs no post gets an Answer too, so that its writer hears
// when a change to it comes too late (TestAChangeAfterTheAgentGotTheReply).
func (t *thread) answerRead(ctx workflow.Context, run inbox.RunDetail, replies []Reply, changed bool) {
	var posts, silent []Answer
	several := slices.ContainsFunc(replies, func(r Reply) bool { return r.Person != replies[0].Person })
	answer := func(some []Reply, words string, said line) Answer {
		a := Answer{Reply: some[0], Also: slices.Clone(some[1:]), Words: words, Agent: words != "", Said: said, Fate: became(run, some)}
		if several || t.Wrote.After(some[len(some)-1].At) {
			a.Quote = `"` + a.Lead + `"`
		}
		a.forget()
		return a
	}
	waits := func(r Reply) bool { return run.Waits(r.Number) }
	read := slices.DeleteFunc(slices.Clone(replies), waits)
	waiting := slices.DeleteFunc(slices.Clone(replies), func(r Reply) bool { return !waits(r) })
	for _, m := range run.MessageReports {
		n := 0
		for n < len(read) && read[n].Number <= m.Number {
			n++
		}
		switch {
		case n == 0:
			continue
		case saysAgain(run, m):
			t.Told[messageKey(m)] = true
			continue
		case t.Told[messageKey(m)]:
			silent = append(silent, answer(read[:n], "", nil))
		default:
			posts, t.Told[messageKey(m)] = append(posts, answer(read[:n], m.Report, nil)), true
		}
		read = read[n:]
	}
	item, _ := asked(run)
	same := item != nil && reopened(run, *item)
	name, here := "", raw("You can decide here.")
	if same {
		name = "The " + strings.ToLower(item.Document.Name)
		if i := t.task(item.ID); i >= 0 && t.Tasks[i].Message != "" {
			here.Link = &chat.Link{Place: t.in.Place, Message: t.Tasks[i].Message}
		}
	}
	if len(posts) > 0 && same {
		posts[len(posts)-1].Said = line{raw(name + " is the same. "), here}
	}
	switch {
	case len(read) == 0:
	case changed || len(posts)+len(silent) > 0:
		silent = append(silent, answer(read, "", nil))
	case same:
		posts = append(posts, answer(read, "", line{raw("I read your message. " + name + " stays as it is. "), here}))
	default:
		posts = append(posts, answer(read, "", nil))
	}
	if len(waiting) > 0 {
		a := answer(waiting, "", nil)
		if item != nil {
			a.Said = words("I couldn't answer your message yet. ")
			if same {
				a.Said = append(a.Said, raw(name+" stays as it is. "))
			}
			a.Said = append(a.Said, raw("Write to me and I'll try again."))
		}
		posts = append(posts, a)
	}
	t.Answers = slices.Concat(t.Answers, silent, posts)
	for _, a := range posts {
		t.queueAnswer(ctx, a)
	}
}

func (t *thread) queueAnswer(ctx workflow.Context, a Answer) {
	p := post{Post: a.post(t.Run)}
	for _, r := range a.all() {
		if !slices.Contains(p.writers, r.Person) {
			p.writers = append(p.writers, r.Person)
		}
	}
	t.queue(ctx, p, a.Cause)
}
