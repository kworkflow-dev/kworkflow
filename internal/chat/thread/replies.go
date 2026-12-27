package thread

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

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

	noText   = "I can only read text, so I didn't get your file."
	noMore   = "I can't pass on messages any more."
	noStatus = "I can't see where this run is right now. Try again in a minute."
	noNote   = "I couldn't answer you in private."
	noAsk    = "I couldn't ask you in private whether to stop, so I'm going on. Write "
	noAskEnd = " again, or press Stop on this thread's first message if it has the button."
	unmapped = "I can't match your account here to a kworkflow user, so I can't act for you. Ask an operator to add you to the bridge's people."
	// late follows the name of somebody whose message waits.
	late      = ", I can't pass your message on right now. I'll keep trying, so you don't need to send it again."
	lateClick = ", I can't do that right now. I'll keep trying, so you don't need to press it again."
	// askAgain follows what became of a reply that closed an approval.
	askAgain = " After that, I'll ask for the decision again."
	// editedAfter and editedBefore follow a person's name.
	editedAfter  = ", this is about your message from before you changed it."
	editedBefore = ", you changed your message before I answered, and I got only the old text. Send the new text as a new message."
	replyRemoved = "The message I replied to was deleted, so I removed my reply."
	lostTrack    = "So many messages waited here that I lost track of some, and I can't read this thread to find them. Send again what I haven't answered."
	notPassedOn  = "I didn't pass your message on."
	answerCut    = "The rest of my answer is too long to show here."

	messageGone   = "That message is gone, so I didn't pass it on."
	messageUnread = "I couldn't read your message. Try again in a minute."
	// messageForgotten is for a message whose text a thread that grew too large forgot.
	messageForgotten = "I no longer have that message. Reply here with it again."
	decisionIsOver   = "That decision is over, so I didn't pass your message on. Reply here if you still want to say it."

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
	// Digest is that of what the person wrote, as it reads now, and Lead its first line. Text is all of it, for a
	// message that an approval kept from the run. It is "" when a thread that grew too large forgot it.
	Digest string `json:",omitempty"`
	Lead   string `json:",omitempty"`
	Text   string `json:",omitempty"`
	// Number is the message's in the run, when the run took it. Late says that the run was over, or
	// took nothing more.
	Number int  `json:",omitempty"`
	Late   bool `json:",omitempty"`
	// Refusal says to Person why the run didn't get the message, or why they got no private note.
	Refusal []chat.Piece `json:",omitempty"`
	// Turn is the agent's turn that answers the message, or 0 when no agent does, and By when the thread
	// says where the run is instead. Held names the approval for which the run kept the message out.
	Turn int       `json:",omitempty"`
	By   time.Time `json:",omitzero"`
	Held string    `json:",omitempty"`
	Did  change    `json:",omitempty"`
	// Cause is the trace of the message.
	Cause string `json:",omitempty"`

	// Pressed is when the run took the writer's press on Interrupt now.
	Pressed time.Time `json:",omitzero"`

	// words are the agent's answer, once there is one. quiet says that the post goes out without one: the agent
	// had nothing to say, or the agent that the writer interrupted has the message.
	words string
	quiet bool
}

// wrote notes what the person's message says now.
func (r *Reply) wrote(text string) {
	r.Digest, r.Lead, r.Text = digestOf(text), firstLine(strings.TrimSpace(text)), ""
	if r.Held != "" {
		r.Text = text
	}
}

// Answer is a post that answers one Reply, with all that it takes to change it.
type Answer struct {
	Reply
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
	// PassOn is the name of the step whose agent gets the message by the post's button, or "".
	PassOn string `json:",omitempty"`
}

// messageRefusal says why a run didn't get a message. Everyone in the thread reads it, so it names no
// account.
func messageRefusal(r chat.Result) string {
	if r.Outcome != chat.Refused && r.Reason != chat.Full {
		return "I don't know whether I got your message. If nothing comes of it, send it again."
	}
	switch r.Reason {
	case chat.Forbidden:
		return "I can't take messages from you here."
	case chat.Gone:
		return "I couldn't take your message: this is long over, or you don't have access to it."
	case chat.Full:
		return "too many messages wait for an agent, so I didn't pass yours on. Send it again later."
	case chat.TooLarge:
		return "your message is over 4 KiB, so I didn't pass it on. Send it as shorter messages."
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
	on := line{strong(named(run.Descriptions, step.Name)), raw(again(*step))}
	about := func(before, after string) line { return append(append(words(before), on...), raw(after)) }
	switch {
	case step.Kind == ir.KindApproval && step.DiscussWith != "":
		return about("I'm waiting for a decision: ", ".")
	case step.Kind == ir.KindApproval:
		return about("I'm waiting for a decision: ", ". A reply here doesn't decide it.")
	case step.Kind == ir.KindWaitEvent:
		return about("I'm waiting for an event: ", ".")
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
	var held, waits engine.Fate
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
			switch fate := run.Fate(r.Number, r.Held); fate {
			case engine.FateHeld, engine.FateHeldPast:
				held = fate
			case engine.FateTaken:
				read++
			default:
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
	step := cmp.Or(run.Current(), &engine.StepState{})
	var had, next, kept, over line
	if read > 0 {
		said := "The agent has " + yours(read) + "."
		if step.Back != nil && step.Back.Status == engine.StatusReplied && !run.Stopping {
			said += askAgain
		}
		had = words(said)
	}
	switch {
	case waits == engine.FateNoAgent && run.Close != nil:
		next = words("I may have ended before an agent read " + yours(waiting) + ".")
	case waits == engine.FateNoAgent:
		next = words("I start no more agents, so none will read " + yours(waiting) + ".")
	case waits == engine.FateDiscussed:
		next = line{raw("The agent for "), strong(named(run.Descriptions, step.DiscussWith)), raw(" gets " + yours(waiting) + "." + askAgain)}
	case waits == engine.FateTurnEnd:
		next = words("The agent gets " + yours(waiting) + " when it finishes what it's doing, if there's time.")
	case waits == engine.FateNextAgent:
		next = words("I'll pass " + yours(waiting) + " to the next agent that starts.")
	}
	const leaveOpen = "I kept your message back, to leave the decision open."
	switch {
	case held == engine.FateHeld:
		kept = words(leaveOpen)
	case held == engine.FateHeldPast && run.Close != nil:
		kept = words("I kept your message back, and this is over now.")
	case held == engine.FateHeldPast && run.Stopping:
		kept = words(leaveOpen + " That decision is over now.")
	case held == engine.FateHeldPast:
		kept = words(leaveOpen + " That decision is over now. Reply again if you still want to say it.")
	}
	if late {
		over = words(noMore)
	}
	return sentences(append([]line{had, next, kept, over}, refusals...)...)
}

// forAgent says whether run got r and has an agent to answer it.
func (r Reply) forAgent(run inbox.RunDetail) bool {
	return run.Agent != "" && (r.Number > 0 || r.Held != "")
}

// unanswered says that run's agent should have answered r and didn't.
func (r Reply) unanswered(run inbox.RunDetail) bool {
	return r.forAgent(run) && r.words == ""
}

// missed says how many of replies the agent of a run that stops didn't answer.
func missed(run inbox.RunDetail, replies []Reply) line {
	n := 0
	for _, r := range replies {
		if r.unanswered(run) {
			n++
		}
	}
	if n == 0 {
		return nil
	}
	return words("I didn't get to answer " + countOf(n, "message") + ".")
}

// lost says how many messages to a run that ended reached no agent of a step, and how many got no
// answer, which can be the same ones (TestTheLastLineCountsAMessageOnce). kept is how many answered
// messages an approval kept from the run.
func lost(run inbox.RunDetail, kept int, replies []Reply) line {
	unread, unanswered, both := len(run.Waiting)+kept, 0, 0
	for _, r := range replies {
		if r.Held != "" {
			unread++
		}
		if r.unanswered(run) {
			unanswered++
			if r.Held != "" || run.Waits(r.Number) {
				both++
			}
		}
	}
	var out []line
	what := "message"
	if unread > 0 {
		said := countOf(unread, what) + " still waited for an agent"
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
	if now := run.Current(); r.Held != "" && r.Held == now.Discussed() {
		a.PassOn = named(run.Descriptions, now.DiscussWith)
	}
	if r.Did == "" && !under && r.Lead != "" {
		a.Quote = `"` + r.Lead + `"`
	}
	return a
}

// post says what became of the message before the agent's words, which can say otherwise
// (TestWhatBecomesOfAMessageComesFirst). A quote bar marks those, so that they don't pass for kworkflow's. It is a as it reads after what its writer did to the message. It
// quotes no words that a person changed or deleted. The agent's answer to a deleted message can repeat it, so
// that goes too.
func (a Answer) post(run string) chat.Post {
	p := chat.Post{Key: heardKey + a.ID, Run: run, Answers: []string{a.ID}}
	gone := a.Did == deleted && (a.Agent || a.Quote != "")
	switch {
	case gone:
		p.Parts = append(p.Parts, chat.Part{Line: words(replyRemoved)})
	case a.Quote != "" && a.Did == edited:
		p.Parts = append(p.Parts, chat.Part{Line: line{person(a.Person), raw(editedAfter)}, Small: true})
	case a.Quote != "":
		p.Parts = append(p.Parts, chat.Part{Line: line{person(a.Person), raw(": " + a.Quote)}, Small: true})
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
	if a.PassOn != "" && a.Number == 0 && !a.Final {
		p.Buttons = []chat.Button{{Action: chat.PassOn, Label: "Send my message to the agent", Value: a.ID, Confirm: &chat.Confirm{
			Title: "Ask for changes?",
			Text:  fmt.Sprintf("The agent for %s gets your message as it reads now. After that, I'll ask for the decision again. This doesn't approve anything.", a.PassOn),
			Yes:   "Send", No: "Don't send"}}}
	}
	return p
}
