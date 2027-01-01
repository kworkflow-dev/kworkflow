package thread

import (
	"cmp"
	"fmt"
	"path"
	"slices"
	"time"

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
// quotes what the run is about. A chat service can refuse to change a longer message.
const (
	firstKey = "open"
	maxFirst = 4000
)

const (
	keepsOn = "What I've already started can go on for a while."
	askStop = "Stop this run? It can't be resumed. " + keepsOn
)

// longWait is how long a run waits for a person or an event before its row says since when.
const longWait = 24 * time.Hour

// titleOf names run, as the headline of its first message and the name of its channel do.
func titleOf(run inbox.RunDetail) string {
	return cmp.Or(run.Title, run.Workflow, path.Base(path.Dir(run.ID)))
}

// firstMessage is the first message of a run's thread at the time at: what the run is about, its checklist and its
// ID, with a button that stops it while it is open. A line above the checklist says what the run does when no row
// does. asked leads to the post where a person can answer what run waits for, or is nil.
func firstMessage(run inbox.RunDetail, asked *chat.Link, at time.Time) chat.Post {
	// A run whose Workflow isn't loaded yet has only its ID, which has the name of its trigger
	// or its Workflow.
	about := titleOf(run)
	rows, active := checklist(run, at)
	answer := line{raw(" "), {Text: "Answer here", Link: asked}}
	lines := []line{{strong(about)}}
	switch {
	case active < 0 || run.Stopping || run.Close != nil:
		does := dotted(now(run, at))
		if asked != nil {
			does = append(does, answer...)
		}
		lines = append(lines, does)
	case asked != nil:
		rows[active] = append(rows[active], answer...)
	}
	if len(rows) > 0 {
		lines = append(append(lines, words("")), rows...)
	}
	p := chat.Post{Key: firstKey, Run: run.ID}
	for i, l := range lines {
		p.Parts = append(p.Parts, chat.Part{Line: l})
		if i == 0 && run.About != "" {
			p.Parts = append(p.Parts, chat.Part{Markdown: run.About, Quote: true})
		}
	}
	p.Parts = append(p.Parts, chat.Part{Line: line{raw("Run ID: "), code(run.ID)}, Small: true})
	if length(p.Parts) > maxFirst && run.About != "" {
		run.About = ""
		return firstMessage(run, asked, at)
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
func now(run inbox.RunDetail, at time.Time) line {
	if run.Close != nil {
		return howClosed(run)
	}
	step := run.Current()
	switch {
	case run.Stopping:
		return words("Stopping")
	case step == nil && slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Status != engine.StatusPending }):
		return marked(chat.Working, words("Choosing what to do next"))
	case step == nil:
		return marked(chat.Working, words("Starting"))
	}
	what := append(line{strong(does(run, *step))}, progress(*step, at)...)
	if step.Asks == "" {
		what = append(words("Now: "), what...)
	}
	mark, _ := state(run, *step)
	if step.Kind == ir.KindWaitEvent && mark == chat.Working {
		// Alone above the list, it would read as work.
		return what
	}
	return marked(mark, what)
}

// does is what people read for a running step: what they can do, or its name. A run that stops asks for nothing.
func does(run inbox.RunDetail, step engine.StepState) string {
	if step.Asks != "" && !run.Stopping {
		return yourTurn + step.Asks
	}
	if step.Now != "" && !run.Stopping {
		return step.Now
	}
	return named(run.Descriptions, step.Name)
}

const yourTurn = "Your turn: "

// progress says after a running step's name what a person can't tell from the name and the mark. It gives
// times, because "a minute ago" would be wrong a minute later.
func progress(step engine.StepState, at time.Time) line {
	var all []line
	if step.Of > 0 {
		all = append(all, words(counts(step)))
	}
	switch {
	case step.EndsLast():
		all = append(all, words(chat.EndingLast))
	case step.Ending == 1:
		all = append(all, words("waiting for my last try to stop"))
	case step.Ending > 1:
		all = append(all, words(fmt.Sprintf("waiting for %d earlier tries to stop", step.Ending)))
	}
	switch {
	case step.TriesAgain():
		all = append(all, line{raw("I'll try again on "), when(step.Retries.Next)})
	case step.Retries != nil:
		all = append(all, line{raw("I'll try " + countOf(step.Retries.Count, "part") + " again from "), when(step.Retries.Next)})
	}
	waits := step.Kind == ir.KindWaitEvent || step.AsksSomeone()
	if step.Since != nil && !waits && !step.EndsLast() && !step.TriesAgain() {
		all = append(all, timed("started", *step.Since, at))
	}
	if calls := step.ToolCalls; step.Agents > 0 && calls != nil && calls.Count > 0 {
		parts := ""
		if step.Kind != ir.KindAgent {
			parts = countOf(step.Agents, "part") + " in progress, "
		}
		all = append(all, timed(parts+countOf(calls.Count, "tool call")+", the latest", calls.Latest, at))
	}
	if waits && step.Since != nil && at.Sub(*step.Since) >= longWait {
		all = append(all, line{raw("since "), when(*step.Since)})
	}
	var out line
	for _, l := range all {
		out = append(append(out, raw(" · ")), l...)
	}
	return out
}

func counts(step engine.StepState) string {
	out := fmt.Sprintf("%d of %d done", step.Done, step.Of)
	if step.Failed > 0 {
		out += fmt.Sprintf(", %d failed", step.Failed)
	}
	return out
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
// and the latest that failed before them, and counts the others. active is the row of that step, or -1.
func checklist(run inbox.RunDetail, now time.Time) (out []line, active int) {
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
	active = -1
	for i := 0; i < len(steps); i++ {
		if show[i] {
			mark, note := state(run, steps[i])
			row := line{{Mark: mark, Text: named(run.Descriptions, steps[i].Name)}}
			switch {
			case steps[i].Status == engine.StatusRunning:
				row[0].Text, active = does(run, steps[i]), len(out)
				row = append(row, progress(steps[i], now)...)
			case note != "":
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
	return out, active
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

// state is the mark of a step's row, and a word on it when that helps a person. progress has those of a running step.
func state(run inbox.RunDetail, step engine.StepState) (mark chat.Mark, note string) {
	switch step.Status {
	case engine.StatusRunning:
		if step.AsksSomeone() && !run.Stopping {
			return chat.Asks, ""
		}
		return chat.Working, ""
	case engine.StatusSucceeded:
		if step.Failed > 0 {
			return chat.Failed, counts(step)
		}
		return chat.Did, ""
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
	if mark, note = left(run); mark == chat.ToDo {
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
	p := linePost("elsewhere/"+step.Visit(), line{raw("I'm waiting for " + what + ": "), strong(named(run.Descriptions, step.Name)), raw(". Nobody can give it in this channel, so give it in the inbox.")})
	if step.Kind == ir.KindApproval && step.MessagesTo != "" {
		p.Parts = append(p.Parts, chat.Part{Line: words(discussHint)})
	}
	return []post{p}
}

const discussHint = "Or reply here with a question or a change."
