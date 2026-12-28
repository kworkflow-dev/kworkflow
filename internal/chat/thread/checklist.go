package thread

import (
	"cmp"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// maxSteps is how many steps the checklist of a long run shows around the one it is on, and
// maxFailures how many failed ones it shows besides.
const (
	maxSteps    = 20
	maxFailures = 5
)

// firstKey is the key of a thread's first message, and maxFirst how many characters it has when it
// quotes what the run is about or some step reported something. A chat service can refuse to change a longer message.
const (
	firstKey = "open"
	maxFirst = 4000
)

const (
	keepsOn = "What I've already started can go on for a while."
	askStop = "Stop this run? It can't be resumed. " + keepsOn
)

// firstMessage is the first message of a run's thread: what the run is about, what it does now, its
// checklist and its ID, with a button that stops it while it is open. asked leads to the post where a
// person can answer what run waits for, or is nil.
func firstMessage(run inbox.RunDetail, asked *chat.Link) chat.Post {
	// A run whose Workflow isn't loaded yet has only its ID, which has the name of its trigger
	// or its Workflow.
	about := cmp.Or(run.Title, run.Workflow, path.Base(path.Dir(run.ID)))
	does := append(now(run), raw("."))
	if asked != nil {
		does = append(does, raw(" "), chat.Piece{Text: "Answer here", Link: asked})
	}
	lines := []line{{strong(about)}, does}
	if calls := toolCalls(run); calls != nil {
		lines = append(lines, calls)
	}
	if rows := checklist(run); len(rows) > 0 {
		lines = append(append(lines, words("")), rows...)
	}
	lines = append(lines, words(""), line{raw("Run ID: "), code(run.ID)})
	p := chat.Post{Key: firstKey, Run: run.ID}
	for i, l := range lines {
		p.Parts = append(p.Parts, chat.Part{Line: l})
		if i == 0 && run.About != "" {
			p.Parts = append(p.Parts, chat.Part{Markdown: run.About, Quote: true})
		}
	}
	if length(p.Parts) > maxFirst && run.About != "" {
		run.About = ""
		return firstMessage(run, asked)
	}
	if length(p.Parts) > maxFirst && slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Report != "" }) {
		run.Steps = slices.Clone(run.Steps)
		for i := range run.Steps {
			run.Steps[i].Report = ""
		}
		return firstMessage(run, asked)
	}
	if run.Close == nil {
		stop := stopButton(run.ID)
		stop.Confirm = &chat.Confirm{Title: "Stop this run?", Text: "It can't be resumed. " + keepsOn, Yes: "Stop", No: "Keep running"}
		p.Buttons = []chat.Button{stop}
	}
	return p
}

func stopButton(run string) chat.Button {
	return chat.Button{Action: chat.Stop, Label: "Stop", Value: run}
}

// now is what run does, or how it ended.
func now(run inbox.RunDetail) line {
	if run.Close != nil {
		return howClosed(run)
	}
	step := run.Current()
	switch {
	case run.Stopping:
		return line{raw("Stopping")}
	case step == nil && slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Status != engine.StatusPending }):
		return line{raw("Now: "), raw("choosing what to do next")}
	case step == nil:
		return line{raw("Starting")}
	}
	out := line{raw(doing(run, *step)), strong(named(run.Descriptions, step.Name)), raw(again(*step))}
	switch {
	case step.TriesAgain():
		out = append(out, raw(", "), when(step.Retries.Next))
	case step.Since != nil:
		out = append(out, raw(", since "), when(*step.Since))
	}
	if step.Kind != ir.KindAgent && step.Ending > 0 {
		out = append(out, raw(", making sure "+countOf(step.Ending, "earlier attempt")+" stopped"))
	}
	if step.Kind != ir.KindAgent && step.Retries != nil {
		out = append(out, chat.PartsTryAgain(*step.Retries)...)
	}
	return out
}

// toolCalls says how much the agents at work have done, or nil. It gives the time of the latest tool
// call, because "a minute ago" would be wrong a minute later.
func toolCalls(run inbox.RunDetail) line {
	step := run.Current()
	if run.Stopping || step == nil || step.Agents == 0 || step.ToolCalls == nil || step.ToolCalls.Count == 0 {
		return nil
	}
	count := countOf(step.ToolCalls.Count, "tool call")
	if step.Kind != ir.KindAgent {
		count = countOf(step.Agents, "part") + " in progress, with " + count
	}
	return line{raw(count + ", the latest "), when(step.ToolCalls.Latest), raw(".")}
}

// doing says before a running step's name what the run does with it.
func doing(run inbox.RunDetail, step engine.StepState) string {
	switch {
	case step.Kind == ir.KindApproval:
		return "Waiting for a decision: "
	case step.AsksSomeone():
		return "Waiting for an answer: "
	case step.EndsLast():
		return chat.EndsLast
	case step.TriesAgain():
		return chat.TriesAgain
	case step.Kind == ir.KindWaitEvent && run.Descriptions[step.Name] == "":
		return "Waiting for "
	}
	return "Now: "
}

// finished says whether run reached its end, which a run that a no ended didn't.
func finished(run inbox.RunDetail) bool { return run.Status == statusCompleted && !run.Declined }

func howClosed(run inbox.RunDetail) line {
	out := line{raw("Stopped")}
	switch {
	case run.Status == statusFailed && run.FailedStep != "":
		out = line{raw("Stopped at "), strong(named(run.Descriptions, run.FailedStep))}
	case finished(run):
		out = line{raw("Done")}
	}
	return append(out, raw(", "), when(*run.Close))
}

// checklist is a line for each listed step. A long run shows the steps around the one it is on,
// and the latest that failed before them, and counts the others.
func checklist(run inbox.RunDetail) []line {
	steps := slices.DeleteFunc(slices.Clone(run.Steps), func(s engine.StepState) bool { return s.Unlisted })
	show := make([]bool, len(steps))
	at := 0
	for i, s := range steps {
		if s.Status != engine.StatusPending {
			at = i
		}
	}
	if i := slices.IndexFunc(steps, func(s engine.StepState) bool { return s.Status == engine.StatusRunning }); i >= 0 {
		at = i
	}
	from := max(0, min(at-maxSteps/2, len(steps)-maxSteps))
	for i := range min(maxSteps, len(steps)) {
		show[from+i] = true
	}
	failures := 0
	for i := from - 1; i >= 0 && failures < maxFailures; i-- {
		if mark, _ := state(run, steps[i]); mark == chat.Failed {
			show[i] = true
			failures++
		}
	}
	var out []line
	for i := 0; i < len(steps); i++ {
		if show[i] {
			mark, note := state(run, steps[i])
			row := line{{Mark: mark, Text: named(run.Descriptions, steps[i].Name)}}
			if note != "" {
				row = append(row, raw(" · "+note))
			}
			out = append(out, row)
			continue
		}
		counts := map[chat.Mark]int{}
		for ; i < len(steps) && !show[i]; i++ {
			mark, _ := state(run, steps[i])
			counts[mark]++
		}
		i--
		_, unreached := left(run)
		var row line
		for _, m := range []struct {
			mark chat.Mark
			what string
		}{{chat.Did, "done"}, {chat.Passed, "passed by"}, {chat.Failed, "went wrong"}, {chat.ToDo, unreached}} {
			if n := counts[m.mark]; n > 0 {
				if len(row) > 0 {
					row = append(row, raw(", "))
				}
				row = append(row, chat.Piece{Mark: m.mark, Text: fmt.Sprintf("%d more %s", n, m.what)})
			}
		}
		out = append(out, row)
	}
	return out
}

// left is the mark of the steps that run hasn't reached in this round, and what they are.
func left(run inbox.RunDetail) (mark chat.Mark, what string) {
	switch {
	case finished(run):
		return chat.Passed, "not needed"
	case run.Close != nil:
		return chat.ToDo, "not reached"
	}
	return chat.ToDo, "to do"
}

// state is the mark of a step's row, and what the row says after the name.
func state(run inbox.RunDetail, step engine.StepState) (mark chat.Mark, note string) {
	counts := ""
	if step.Of > 0 {
		counts = fmt.Sprintf("%d of %d done", step.Done, step.Of)
		if step.Failed > 0 {
			counts += fmt.Sprintf(", %d failed", step.Failed)
		}
	}
	switch step.Status {
	case engine.StatusRunning:
		if step.Times > 1 {
			note = engine.Ordinal(step.Times) + " time"
		}
		if counts != "" {
			note = strings.TrimPrefix(note+", "+counts, ", ")
		}
		if step.EndsLast() {
			note = strings.TrimPrefix(note+", "+chat.EndingLast, ", ")
		}
		if step.TriesAgain() {
			note = strings.TrimPrefix(note+", "+chat.TryingAgain, ", ")
		}
		if step.AsksSomeone() {
			return chat.Asks, note
		}
		return chat.Working, note
	case engine.StatusSucceeded:
		if step.Failed > 0 {
			return chat.Failed, counts
		}
		if step.Times > 1 && step.Kind != ir.KindApproval && step.Kind != ir.KindWaitEvent {
			note = fmt.Sprintf("ran %d times", step.Times)
		}
		if step.Report != "" {
			note = strings.TrimPrefix(note+" · "+gist(step.Report), " · ")
		}
		return chat.Did, note
	case engine.StatusSkipped:
		return chat.Passed, "skipped"
	case engine.StatusCanceled:
		return chat.Passed, "stopped"
	case engine.StatusTimedOut:
		switch {
		case step.Kind != ir.KindWaitEvent:
			return chat.Failed, "ran out of time"
		case run.FailedStep == step.Name:
			return chat.Failed, "nothing came"
		case step.Report != "":
			return chat.Passed, gist(step.Report)
		}
		return chat.Passed, "nothing came"
	case engine.StatusRejected:
		if unanswered(run, step.Name) {
			return chat.Failed, "nobody answered"
		}
		return chat.Passed, "the answer was no"
	case engine.StatusFailed:
		return chat.Failed, "failed"
	}
	mark, note = left(run)
	switch {
	case step.Times > 0:
		note += " again"
	case mark == chat.ToDo:
		note = ""
	}
	return mark, note
}

// unanswered says whether the last approval of step ended with its deadline.
func unanswered(run inbox.RunDetail, step string) bool {
	for _, d := range slices.Backward(run.Decisions) {
		if d.Step == step {
			return d.Outcome == engine.OutcomeTimedOut
		}
	}
	return false
}

// askedElsewhere is the post about a decision or an answer that run waits for and the thread
// can't show.
func askedElsewhere(run inbox.RunDetail) []post {
	step := run.Current()
	if step == nil || !run.Elsewhere {
		return nil
	}
	what := "an answer"
	if step.Kind == ir.KindApproval {
		what = "a decision"
	}
	p := linePost("elsewhere/"+step.Visit(), line{raw("I'm waiting for " + what + ": "), strong(named(run.Descriptions, step.Name)), raw(again(*step) + ". Nobody can give it in this channel, so give it in the inbox.")})
	if step.Kind == ir.KindApproval && step.MessagesTo != "" {
		p.Parts = append(p.Parts, chat.Part{Line: words(discussHint)})
	}
	return []post{p}
}

const discussHint = "Or reply here with a question or a change."

// maxGist is how much of a report a row of the checklist shows. With a short description, the row
// takes two lines on a phone.
const maxGist = 60

// gist is the start of a report in quotation marks, cut between two words where it can be. The
// report's own quotation marks become ', so it can't end the quote (TestAReportInTheChecklist). A row
// shows its text as typed, so the usual marks of Markdown go.
func gist(report string) string {
	out := strings.NewReplacer("“", "'", "”", "'", `"`, "'", "**", "", "`", "").Replace(strings.TrimLeft(report, "# "))
	out = strings.Join(strings.Fields(out), " ")
	if r := []rune(out); len(r) > maxGist {
		out = string(r[:maxGist-1])
		if i := strings.LastIndexByte(out, ' '); i > maxGist/2 {
			out = out[:i]
		}
		out = strings.TrimRight(out, " .,;:") + "…"
	}
	return "“" + out + "”"
}
