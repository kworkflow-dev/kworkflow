package slackbridge

import (
	"cmp"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// maxSteps is how many steps the checklist of a long run shows around the one it is on, and
// maxFailures how many failed ones it shows besides. Slack takes 50 blocks and has no
// documented limit on a list's lines.
const (
	maxSteps    = 20
	maxFailures = 5
)

// The marks of a step in the checklist.
const (
	toDo      = "○"
	underWay  = "▸"
	waiting   = "◷"
	done      = "✓"
	passedBy  = "–"
	wentWrong = "✗"
)

// bit is a piece of a line of the first message: a text, which links to url if it has one, or a
// time, which Slack shows in the reader's time zone.
type bit struct {
	text, url  string
	bold, code bool
	at         time.Time
}

type bits []bit

func raw(text string) bit    { return bit{text: text} }
func strong(text string) bit { return bit{text: text, bold: true} }

const dateFormat = "{date_short_pretty} at {time}"

func (s bit) fallback() string { return s.at.UTC().Format("Jan 2 15:04 UTC") }

// mrkdwn is the line as a post's text.
func (l bits) mrkdwn() string {
	var out strings.Builder
	for _, s := range l {
		switch {
		case !s.at.IsZero():
			fmt.Fprintf(&out, "<!date^%d^%s|%s>", s.at.Unix(), dateFormat, s.fallback())
		case s.url != "":
			fmt.Fprintf(&out, "<%s|%s>", escape(s.url), escape(s.text))
		case s.bold:
			out.WriteString(bold(s.text))
		default:
			out.WriteString(escape(s.text))
		}
	}
	return out.String()
}

// typed is the line where Slack formats nothing.
func (l bits) typed() string {
	var out strings.Builder
	for _, s := range l {
		switch {
		case !s.at.IsZero():
			out.WriteString(s.fallback())
		case s.url != "":
			out.WriteString(escape(s.text + ": " + s.url))
		default:
			out.WriteString(escape(s.text))
		}
	}
	return out.String()
}

func (l bits) elements() []slack.RichTextSectionElement {
	var out []slack.RichTextSectionElement
	for _, s := range l {
		switch {
		case !s.at.IsZero():
			out = append(out, slack.NewRichTextSectionDateElement(s.at.Unix(), dateFormat, nil, new(s.fallback())))
		case s.url != "":
			out = append(out, slack.NewRichTextSectionLinkElement(s.url, s.text, nil))
		case s.bold || s.code:
			out = append(out, slack.NewRichTextSectionTextElement(s.text, &slack.RichTextSectionTextStyle{Bold: s.bold, Code: s.code}))
		case s.text != "":
			out = append(out, slack.NewRichTextSectionTextElement(s.text, nil))
		}
	}
	return out
}

// firstMessage is the first message of a run's thread: what the run is about, what it does now,
// its checklist and its ID, with a button that stops it while it is open. Rich text shows a name
// as typed. Notifications and screen readers get the text instead. asked is the link to the post
// where a person can answer what run waits for, or "".
func firstMessage(run inbox.RunDetail, since time.Time, asked string) threadPost {
	// A run whose Workflow isn't loaded yet has only its ID, which has the name of its trigger
	// or its Workflow.
	about := cmp.Or(run.Title, run.Workflow, path.Base(path.Dir(run.ID)))
	lines := []bits{{strong(about)}, append(now(run), raw("."))}
	if asked != "" {
		lines[1] = append(lines[1], raw(" "), bit{text: "Answer here", url: asked})
	}
	if rows := checklist(run); len(rows) > 0 {
		lines = append(append(lines, bits{}), rows...)
	}
	lines = append(lines, bits{}, bits{raw("Run ID: "), {text: run.ID, code: true}})
	var text, typed []string
	var elements []slack.RichTextSectionElement
	for i, l := range lines {
		if i > 0 {
			elements = append(elements, slack.NewRichTextSectionTextElement("\n", nil))
		}
		text, typed, elements = append(text, l.mrkdwn()), append(typed, l.typed()), append(elements, l.elements()...)
	}
	blocks := []slack.Block{slack.NewRichTextBlock("", slack.NewRichTextSection(elements...))}
	if run.Close == nil {
		blocks = append(blocks, slack.NewActionBlock(stopKey, stopButton(run.ID).
			WithConfirm(slack.NewConfirmationBlockObject(plainText("Stop this run?"), plainText("It can't be resumed. "+keepsOn), plainText("Stop"), plainText("Keep running")))))
		typed = append(typed, "To stop this run, write "+stopWord+" in this thread.")
	}
	all := strings.Join(text, "\n")
	if short := withoutReports(run); len([]rune(all)) > maxUpdate && !slices.Equal(short.Steps, run.Steps) {
		return firstMessage(short, since, asked)
	}
	content, _ := json.Marshal([]any{text, blocks})
	return threadPost{key: openKey, shown: ids.Short(string(content)), since: since, text: all, alone: strings.Join(typed, "\n"), asTyped: true, blocks: blocks}
}

// named is what people read for a step: its description, or its name when it has none.
func named(descriptions map[string]string, step string) string {
	return cmp.Or(descriptions[step], step)
}

// again says which time a step runs, or "" the first time.
func again(step engine.StepState) string {
	if step.Times < 2 {
		return ""
	}
	return " (" + engine.Ordinal(step.Times) + " time)"
}

// asks says whether step waits for a person: an approval, or an agent whose question is open.
func asks(step engine.StepState) bool {
	return step.Kind == ir.KindApproval || step.Kind == ir.KindAgent && step.Agents == 0
}

// now is what run does, or how it ended.
func now(run inbox.RunDetail) bits {
	if run.Close != nil {
		return howClosed(run)
	}
	step := run.Current()
	switch {
	case run.Stopping:
		return bits{raw("Stopping")}
	case step == nil && slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Status != engine.StatusPending }):
		return bits{raw("Now: "), raw("choosing what to do next")}
	case step == nil:
		return bits{raw("Starting")}
	}
	out := bits{raw(doing(run, *step)), strong(named(run.Descriptions, step.Name)), raw(again(*step))}
	until := step.Until
	for _, task := range run.Tasks {
		if step.Kind == ir.KindAgent {
			until = task.DeadlineAt
		}
	}
	switch {
	case until != nil:
		out = append(out, raw(", until "), bit{at: *until})
	case step.Since != nil:
		out = append(out, raw(", since "), bit{at: *step.Since})
	}
	return out
}

// doing says before a running step's name what the run does with it.
func doing(run inbox.RunDetail, step engine.StepState) string {
	switch {
	case step.Kind == ir.KindApproval:
		return "Waiting for a decision: "
	case asks(step):
		return "Waiting for an answer: "
	case step.Kind == ir.KindWaitEvent && run.Descriptions[step.Name] == "":
		return "Waiting for "
	}
	return "Now: "
}

// finished says whether run reached its end, which a run that a no ended didn't.
func finished(run inbox.RunDetail) bool { return run.Status == statusCompleted && !run.Declined }

func howClosed(run inbox.RunDetail) bits {
	out := bits{raw("Stopped")}
	switch {
	case run.Status == statusFailed && run.FailedStep != "":
		out = bits{raw("Stopped at "), strong(named(run.Descriptions, run.FailedStep))}
	case finished(run):
		out = bits{raw("Done")}
	}
	return append(out, raw(", "), bit{at: *run.Close})
}

// checklist is a line for each listed step. A long run shows the steps around the one it is on,
// and the latest that failed before them, and counts the others.
func checklist(run inbox.RunDetail) []bits {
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
		if mark, _ := state(run, steps[i]); mark == wentWrong {
			show[i] = true
			failures++
		}
	}
	var out []bits
	for i := 0; i < len(steps); i++ {
		if show[i] {
			mark, note := state(run, steps[i])
			row := bits{raw(mark + " " + named(run.Descriptions, steps[i].Name))}
			if note != "" {
				row = append(row, raw(" · "+note))
			}
			out = append(out, row)
			continue
		}
		counts := map[string]int{}
		for ; i < len(steps) && !show[i]; i++ {
			mark, _ := state(run, steps[i])
			counts[mark]++
		}
		i--
		_, unreached := left(run)
		var parts []string
		for _, m := range []struct{ mark, what string }{{done, "done"}, {passedBy, "passed by"}, {wentWrong, "went wrong"}, {toDo, unreached}} {
			if n := counts[m.mark]; n > 0 {
				parts = append(parts, fmt.Sprintf("%s %d more %s", m.mark, n, m.what))
			}
		}
		out = append(out, bits{raw(strings.Join(parts, ", "))})
	}
	return out
}

// left is the mark of the steps that run hasn't reached in this round, and what they are.
func left(run inbox.RunDetail) (mark, what string) {
	switch {
	case finished(run):
		return passedBy, "not needed"
	case run.Close != nil:
		return toDo, "not reached"
	}
	return toDo, "to do"
}

// state is the mark of a step's row, and what the row says after the name.
func state(run inbox.RunDetail, step engine.StepState) (mark, note string) {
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
		if asks(step) || step.Kind == ir.KindWaitEvent {
			return waiting, note
		}
		return underWay, note
	case engine.StatusSucceeded:
		if step.Failed > 0 {
			return wentWrong, counts
		}
		if step.Times > 1 && step.Kind != ir.KindApproval && step.Kind != ir.KindWaitEvent {
			note = fmt.Sprintf("ran %d times", step.Times)
		}
		if step.Report != "" {
			note = strings.TrimPrefix(note+" · "+gist(step.Report), " · ")
		}
		return done, note
	case engine.StatusSkipped:
		return passedBy, "skipped"
	case engine.StatusCanceled:
		return passedBy, "stopped"
	case engine.StatusTimedOut:
		switch {
		case step.Kind != ir.KindWaitEvent:
			return wentWrong, "ran out of time"
		case run.FailedStep == step.Name:
			return wentWrong, "nothing came"
		case step.Report != "":
			return passedBy, gist(step.Report)
		}
		return passedBy, "nothing came"
	case engine.StatusRejected:
		if unanswered(run, step.Name) {
			return wentWrong, "nobody answered"
		}
		return wentWrong, "the answer was no"
	case engine.StatusFailed:
		return wentWrong, "failed"
	}
	mark, note = left(run)
	switch {
	case step.Times > 0:
		note += " again"
	case mark == toDo:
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

// setbacks are the posts about each time run went back to an earlier step, and each step that
// failed while the run went on, oldest first, that came after since. A changed message notifies
// nobody, so these are posts.
func setbacks(run inbox.RunDetail, since time.Time) []threadPost {
	type news struct {
		at   time.Time
		post threadPost
	}
	var all []news
	add := func(kind string, s engine.StepState, at *time.Time, line, from, report string) {
		if !at.Before(since) {
			all = append(all, news{*at, reportPost(fmt.Sprintf("%s/%s/%d", kind, s.Name, s.Times), line, run, from, report)})
		}
	}
	current := run.Current()
	for _, s := range run.Steps {
		name := bold(named(run.Descriptions, s.Name))
		// A message in the thread sent the run back, so its writer knows.
		if s.Back != nil && s.Back.Status != engine.StatusReplied {
			add("back", s, s.Since, fmt.Sprintf("%s I've gone back to %s%s.", because(run, *s.Back), name, again(s)), s.Back.From, s.Back.Report)
		}
		// The run went on when it is on another step, or ended well. Otherwise its end says why.
		if goesOn := current != nil && current.Name != s.Name || run.Close != nil && run.Status == statusCompleted; !goesOn {
			continue
		}
		mark, note := state(run, s)
		if mark == wentWrong && s.Status != engine.StatusRejected {
			line := name + " " + note
			if s.Failed > 0 {
				line = partly(s.Failed, s.Of, name)
			}
			add("failed", s, s.Ended, line+", and I went on.", s.Name, s.Report)
		}
	}
	slices.SortStableFunc(all, func(a, b news) int { return a.at.Compare(b.at) })
	var out []threadPost
	for _, n := range all {
		out = append(out, n.post)
	}
	return out
}

// messageReports are the posts about what agents replied to messages after since, oldest first.
func messageReports(run inbox.RunDetail, since time.Time) []threadPost {
	var out []threadPost
	for _, m := range run.MessageReports {
		if !m.At.Before(since) {
			text, elements := quoted(bits{strong(named(run.Descriptions, m.Step)), raw(" answered:")}, m.Report)
			out = append(out, styledPost(fmt.Sprintf("message/%d", m.Number), text, slack.NewRichTextBlock("", elements...)))
		}
	}
	return out
}

// partly says how many branches or items of the fan-out called name failed.
func partly(failed, of int, name string) string {
	return fmt.Sprintf("%d of %d failed in %s", failed, of, name)
}

// because says what happened in the step a run came back from. The run knows how that step
// ended, and not what its author made of the output.
func because(run inbox.RunDetail, back engine.Return) string {
	name := bold(named(run.Descriptions, back.From))
	switch {
	case back.Failed > 0:
		return partly(back.Failed, back.Of, name) + ", so"
	case back.Status == engine.StatusTimedOut:
		return name + " ran out of time, so"
	case back.Status == engine.StatusFailed:
		return name + " failed, so"
	case back.Status == engine.StatusRejected && unanswered(run, back.From):
		return "Nobody answered " + name + ", so"
	case back.Status == engine.StatusRejected:
		return "The answer to " + name + " was no, so"
	}
	return "After " + name + ","
}

// askedElsewhere is the post about a decision or an answer that run waits for and the thread
// can't show.
func askedElsewhere(run inbox.RunDetail) []threadPost {
	step := run.Current()
	if step == nil || !run.Elsewhere {
		return nil
	}
	what := "an answer"
	if step.Kind == ir.KindApproval {
		what = "a decision"
	}
	text := fmt.Sprintf("I'm waiting for %s: %s%s. Nobody can give it in this channel, so give it in the inbox.", what, bold(named(run.Descriptions, step.Name)), again(*step))
	if step.DiscussWith != "" {
		text += "\n\n" + discussHint(run, step.DiscussWith)
	}
	return []threadPost{linePost(fmt.Sprintf("elsewhere/%s/%d", step.Name, step.Times), text)}
}

func discussHint(run inbox.RunDetail, with string) string {
	if run.Agent != "" {
		return fmt.Sprintf("Not ready to decide? Ask me about it here. To change it, reply with what you want, and press the button under my answer. Then I'll go back to %s.", bold(named(run.Descriptions, with)))
	}
	return fmt.Sprintf("Not ready to decide? Reply here with a question or a change, and I'll go back to %s.", bold(named(run.Descriptions, with)))
}
