package thread

import (
	"cmp"
	"encoding/json"
	"slices"
	"strings"
	"time"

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
}

// taskPost shows a task with a button for each answer it takes from one click: Approve and Reject, or
// one question's choices. Any other task says to answer in the inbox. body is the part that says what
// the task asks.
func taskPost(run inbox.RunDetail, task inbox.TaskItem) (p post, body []chat.Part) {
	p = post{Key: taskKey + task.ID, Kind: engine.KindDecision, says: titleSays(run, task)}
	body = append(body, chat.Part{Line: line{strong(cmp.Or(task.Title, task.Step))}})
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

// howItEnded is the note on a task that run says is over.
func howItEnded(task string, run inbox.RunDetail) string {
	d := decisionOn(run, task)
	switch {
	case d == nil && run.Close != nil:
		return endedWithRun
	case d == nil:
		return noLongerOpen
	case d.Outcome == engine.OutcomeTimedOut:
		return "Nobody answered in time."
	case d.Outcome == engine.OutcomeReplied:
		return "A message sent me back to work on this."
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
