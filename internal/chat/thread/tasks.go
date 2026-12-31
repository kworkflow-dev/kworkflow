package thread

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	taskKey = "task/"
	// answerKey is the key of a click that answered a task, and of a message that says how a task ended
	// when its own can't change.
	answerKey = "answer/"

	// A body of over maxBody characters shows at most maxStart of them, about a phone's screen, so that people
	// don't scroll to the buttons. Once the task is over, at most maxKept stay, or keptStart of a longer one.
	maxBody, maxStart  = 1000, 700
	maxKept, keptStart = 500, 350
)

// Task is a decision or a question as the thread shows it.
type Task struct {
	ID    string
	Title string
	// Body is what stays of the post when the task ends.
	Body []chat.Part
	// Message is the post's, once it is there.
	Message string `json:",omitempty"`
	// Turn is the turn of the channel's agent that opened the task, or 0 for a task of the run.
	Turn int `json:",omitempty"`
	// Note says how the task ended, By whose click ended it, and Cause is the trace of that.
	Note  []chat.Piece `json:",omitempty"`
	By    string       `json:",omitempty"`
	Cause string       `json:",omitempty"`
	// Missed is when a read of the run first left the task out without saying how it ended.
	Missed time.Time `json:",omitzero"`
	// Document is the version that the task shows.
	Document *engine.TaskDocument `json:",omitempty"`
	// Open is the post as it asks. Paused says that it has no buttons while I read a message about it.
	Open   chat.Post
	Paused bool `json:",omitempty"`
}

// taskPost shows a task with a button for each answer it takes from one click: Approve and Reject, or
// one question's choices. Any other task says to answer in the inbox. body is the part that says what
// the task asks. Both start with lead.
func taskPost(run inbox.RunDetail, task inbox.TaskItem, lead []chat.Part) (p post, body []chat.Part) {
	p = post{Key: taskKey + task.ID, Kind: engine.KindDecision, says: titleSays(run, task)}
	body = append(slices.Clone(lead), chat.Part{Line: line{strong(cmp.Or(task.Title, task.Step))}})
	for _, q := range task.Questions {
		body = append(body, chat.Part{Line: words(q.Question)})
	}
	for _, tool := range task.Tools {
		args, _ := json.Marshal(tool.Args)
		body = append(body, chat.Part{Line: line{raw("Tool "), code(tool.Name), raw(" with "), code(string(args))}})
	}
	add := func(label string, a chat.TaskAnswer) {
		a.Task = task.ID
		p.Buttons = append(p.Buttons, chat.Button{Action: chat.Answer, Label: label, Answer: &a})
	}
	p.Parts = slices.Clone(body)
	cut := false
	if task.Body != "" {
		start := engine.Excerpt(task.Body, maxBody, maxStart)
		p.Parts = append(p.Parts, chat.Part{Markdown: start, Quote: true})
		body = append(body, chat.Part{Markdown: engine.Excerpt(task.Body, maxKept, keptStart), Quote: true})
		if cut = start != task.Body; cut {
			body = append(body, chat.Part{Line: words("That was only the start. The inbox had the rest."), Small: true})
		}
	}
	switch {
	case task.Kind == engine.KindApproval || task.Kind == engine.KindToolApproval:
		add("Approve", chat.TaskAnswer{Approved: true})
		add("Reject", chat.TaskAnswer{})
		p.Buttons[0].Primary = true
	case len(task.Questions) == 1 && !task.Questions[0].Multiple && len(task.Questions[0].Choices) > 0 && !slices.Contains(task.Questions[0].Choices, ""):
		for _, choice := range task.Questions[0].Choices {
			add(choice, chat.TaskAnswer{Approved: true, Choice: choice})
		}
	default:
		p.Parts = append(p.Parts, chat.Part{Line: words("Answer this in the inbox."), Small: true})
	}
	if task.DiscussWith != "" {
		p.Parts = append(p.Parts, chat.Part{Line: words(discussHint), Small: true})
	}
	if cut {
		p.Parts = append(p.Parts, chat.Part{Line: words("This is only the start. Read the rest in the inbox before you decide.")})
	}
	return p, body
}

// The notes on a task that ended in a way the thread can't tell.
const (
	noLongerOpen = "This can't be answered here any more. It may have been answered in the inbox."
	endedWithRun = "This is over, so it can't be answered any more."
)

func decisionOn(run inbox.RunDetail, task string) *engine.TaskDecision {
	// A task that opened again for the same text has had more than one.
	for i := len(run.Decisions) - 1; i >= 0; i-- {
		if run.Decisions[i].Task == task {
			return &run.Decisions[i]
		}
	}
	return nil
}

// newVersion is what starts the post of item when it shows a later version of a document than told has, and the keys
// that the post then has: that version, and the last answer to a message, which says what changed. An answer that is
// too long for that gets a post of its own.
func (t *thread) newVersion(run inbox.RunDetail, item inbox.TaskItem) (lead []chat.Part, says []string) {
	d := item.Document
	if d == nil {
		return nil, nil
	}
	says = []string{fmt.Sprintf("version/%s/%d", d.Step, d.Version)}
	if d.Version < 2 || t.Told[says[0]] {
		return nil, says
	}
	lead = []chat.Part{{Line: words(fmt.Sprintf(changedPlan, strings.ToLower(d.Name), d.Version))}}
	if last := len(run.MessageReports) - 1; last >= 0 {
		m := run.MessageReports[last]
		if !t.Told[messageKey(m)] && !m.At.Before(t.Began) && !saysAgain(run, m) && utf8.RuneCountInString(m.Report) <= maxKept {
			lead, says = append(lead, chat.Part{Markdown: m.Report, Quote: true}), append(says, messageKey(m))
		}
	}
	return lead, says
}

// howItEnded is the note on t, which run says is over.
func (t Task) howItEnded(run inbox.RunDetail) string {
	d := decisionOn(run, t.ID)
	switch {
	case d != nil && d.Outcome == engine.OutcomeReplied && run.Close != nil && !t.Paused:
		// It opened again since.
		return endedWithRun
	case d == nil && run.Close != nil:
		return endedWithRun
	case d == nil:
		return noLongerOpen
	case d.Outcome == engine.OutcomeTimedOut:
		return "Nobody answered in time."
	case d.Outcome == engine.OutcomeReplied:
		if doc := t.Document; doc != nil && slices.ContainsFunc(run.Documents, func(now engine.RunDocument) bool { return now.Step == doc.Step && now.Version > doc.Version }) {
			return fmt.Sprintf(wasVersion, doc.Version)
		}
		if item, _ := asked(run); item != nil && item.Step == d.Step {
			return askingAgain
		}
		return cameFirst
	}
	verb := "Rejected"
	if d.Outcome == engine.OutcomeApproved {
		verb = "Approved"
	}
	if !d.Bridged {
		verb += " in the inbox"
	}
	return verb + "."
}

// answered is the note on a task that who answered with a.
func answered(who string, a chat.TaskAnswer) line {
	verb := " rejected."
	switch {
	case a.Choice != "":
		verb = " answered " + a.Choice + "."
	case a.Approved:
		verb = " approved."
	}
	return line{person(who), raw(verb)}
}

// ended is the post of t once it has a Note.
func (t Task) ended() chat.Post {
	return chat.Post{Key: taskKey + t.ID, Kind: engine.KindDecision, Parts: t.Body, Note: t.Note}
}

// title is the first line of what t asks.
func (t Task) title() string { return firstLine(strings.TrimLeft(t.Title, "# \n")) }

// apart says how t ended in a message of its own.
func (t Task) apart() post {
	return post{Key: answerKey + t.ID, Kind: engine.KindDecision, Parts: []chat.Part{{Line: words(t.title())}, {Line: t.Note}}}
}

// reopened says that item, the open task of an approval, is one that a message ended. It asks for the same text.
func reopened(run inbox.RunDetail, item inbox.TaskItem) bool {
	d := decisionOn(run, item.ID)
	return item.Document != nil && d != nil && d.Outcome == engine.OutcomeReplied
}

// held is the post of t while I read a message about it, with the note in place of its buttons.
func (t Task) held() chat.Post {
	p := t.Open
	p.Parts = slices.DeleteFunc(slices.Clone(p.Parts), func(part chat.Part) bool { return typed(part.Line) == discussHint })
	p.Buttons, p.Note = nil, words(readingFirst)
	return p
}
