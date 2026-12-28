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

	"github.com/kworkflow-dev/kworkflow/internal/chat"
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

// bits is a line of the bridge.
type bits []chat.Piece

func raw(text string) chat.Piece    { return chat.Piece{Text: text} }
func strong(text string) chat.Piece { return chat.Piece{Text: text, Bold: true} }

// dateFormat has no "Today", because Slack writes it with a capital and a date can stand within a sentence.
const dateFormat = "{date_short} at {time}"

func fallback(at time.Time) string { return at.UTC().Format("Jan 2 15:04 UTC") }

// timeOf is Slack's format of p's time, and what a client shows that can't work it out.
func timeOf(p chat.Piece) (format, instead string) {
	if p.Clock {
		return "{time}", p.At.UTC().Format("15:04 UTC")
	}
	return dateFormat, fallback(p.At)
}

// slackUser is the Slack user ID in a chat.Person's ID.
func slackUser(id string) string { return id[strings.LastIndexByte(id, '/')+1:] }

func mentionOf(id string) string { return "<@" + slackUser(id) + ">" }

// emojis are Slack's names of the emojis that show how a step stands.
var emojis = map[chat.Mark]string{
	chat.ToDo:    "white_circle",
	chat.Working: "hourglass_flowing_sand",
	chat.Asks:    "raised_hand",
	chat.Did:     "white_check_mark",
	chat.Passed:  "heavy_minus_sign",
	chat.Failed:  "x",
}

// emojiCode is how Slack's text has the emoji of m, with a space after it, or "" without a mark.
func emojiCode(m chat.Mark) string {
	if name := emojis[m]; name != "" {
		return ":" + name + ": "
	}
	return ""
}

// mrkdwn is the line as a post's text.
func (l bits) mrkdwn() string {
	var out strings.Builder
	for _, s := range l {
		out.WriteString(emojiCode(s.Mark))
		switch {
		case !s.At.IsZero():
			format, instead := timeOf(s)
			fmt.Fprintf(&out, "<!date^%d^%s|%s>", s.At.Unix(), format, instead)
		case s.Person != "":
			out.WriteString(mentionOf(s.Person))
		case s.URL != "":
			fmt.Fprintf(&out, "<%s|%s>", escape(s.URL), escape(s.Text))
		case s.Bold:
			out.WriteString(bold(s.Text))
		default:
			out.WriteString(escape(s.Text))
		}
	}
	return out.String()
}

// typed is the line where Slack formats nothing.
func (l bits) typed() string {
	var out strings.Builder
	for _, s := range l {
		out.WriteString(emojiCode(s.Mark))
		switch {
		case !s.At.IsZero():
			_, instead := timeOf(s)
			out.WriteString(instead)
		case s.Person != "":
			out.WriteString(mentionOf(s.Person))
		case s.URL != "":
			out.WriteString(escape(s.Text + ": " + s.URL))
		default:
			out.WriteString(escape(s.Text))
		}
	}
	return out.String()
}

func (l bits) elements() []slack.RichTextSectionElement {
	var out []slack.RichTextSectionElement
	for _, s := range l {
		if name := emojis[s.Mark]; name != "" {
			out = append(out, slack.NewRichTextSectionEmojiElement(name, 0, nil), slack.NewRichTextSectionTextElement(" ", nil))
		}
		switch {
		case !s.At.IsZero():
			format, instead := timeOf(s)
			out = append(out, slack.NewRichTextSectionDateElement(s.At.Unix(), format, nil, new(instead)))
		case s.Person != "":
			out = append(out, slack.NewRichTextSectionUserElement(slackUser(s.Person), nil))
		case s.URL != "":
			out = append(out, slack.NewRichTextSectionLinkElement(s.URL, s.Text, nil))
		case s.Bold || s.Code:
			out = append(out, slack.NewRichTextSectionTextElement(s.Text, &slack.RichTextSectionTextStyle{Bold: s.Bold, Code: s.Code}))
		case s.Text != "":
			out = append(out, slack.NewRichTextSectionTextElement(s.Text, nil))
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
		lines[1] = append(lines[1], raw(" "), chat.Piece{Text: "Answer here", URL: asked})
	}
	calls := toolCalls(run)
	if calls != nil {
		lines = append(lines, calls)
	}
	if rows := checklist(run); len(rows) > 0 {
		lines = append(append(lines, bits{}), rows...)
	}
	lines = append(lines, bits{}, bits{raw("Run ID: "), {Text: run.ID, Code: true}})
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
	// The digest has since too, so that a thread of an older bridge gets one.
	content, _ := json.Marshal([]any{text, blocks, since.Unix()})
	shown := ids.Short(string(content))
	if calls != nil {
		run.Steps = slices.Clone(run.Steps)
		run.Current().ToolCalls = nil
		shown = firstMessage(run, since, asked).shown + callsMark + calls.mrkdwn()
	}
	return threadPost{key: openKey, shown: shown, since: since, text: all, alone: strings.Join(typed, "\n"), asTyped: true, blocks: blocks}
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
	case step.TriesAgain():
		out = append(out, raw(", "), chat.Piece{At: step.Retries.Next})
	case until != nil:
		out = append(out, raw(", until "), chat.Piece{At: *until})
	case step.Since != nil:
		out = append(out, raw(", since "), chat.Piece{At: *step.Since})
	}
	if step.Kind != ir.KindAgent && step.Ending > 0 {
		out = append(out, raw(", making sure "+countOf(step.Ending, "agent")+" stopped"))
	}
	if step.Kind != ir.KindAgent && step.Retries != nil {
		out = append(out, chat.PartsTryAgain(*step.Retries)...)
	}
	return out
}

// toolCalls says how much the agents at work have done, or nil. It gives the time of the latest tool
// call, because "a minute ago" would be wrong a minute later.
func toolCalls(run inbox.RunDetail) bits {
	step := run.Current()
	if run.Stopping || step == nil || step.Agents == 0 || step.ToolCalls == nil || step.ToolCalls.Count == 0 {
		return nil
	}
	count := countOf(step.ToolCalls.Count, "tool call")
	if step.Kind != ir.KindAgent {
		count = countOf(step.Agents, "agent") + " at work, with " + count
	}
	return bits{raw(count + ", the latest "), {At: step.ToolCalls.Latest}, raw(".")}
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

func howClosed(run inbox.RunDetail) bits {
	out := bits{raw("Stopped")}
	switch {
	case run.Status == statusFailed && run.FailedStep != "":
		out = bits{raw("Stopped at "), strong(named(run.Descriptions, run.FailedStep))}
	case finished(run):
		out = bits{raw("Done")}
	}
	return append(out, raw(", "), chat.Piece{At: *run.Close})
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
		if step.EndsLast() {
			note = strings.TrimPrefix(note+", "+chat.EndingLast, ", ")
		}
		if step.TriesAgain() {
			note = strings.TrimPrefix(note+", "+chat.TryingAgain, ", ")
		}
		if step.AsksSomeone() || step.EndsLast() || step.TriesAgain() || step.Kind == ir.KindWaitEvent {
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
	if step.Kind == ir.KindApproval && step.MessagesTo != "" {
		text += "\n\n" + discussHint(run, step.MessagesTo)
	}
	return []threadPost{linePost(fmt.Sprintf("elsewhere/%s/%d", step.Name, step.Times), text)}
}

func discussHint(run inbox.RunDetail, with string) string {
	return fmt.Sprintf("Not ready to decide? Reply here with a question or a change, and I'll go back to %s.", bold(named(run.Descriptions, with)))
}
