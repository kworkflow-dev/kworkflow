package slackbridge

import (
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// maxGist is how much of a report a row of the checklist shows. With a short description, the
	// row takes two lines on a phone.
	maxGist = 60
	// maxUpdate is the longest text chat.update takes.
	maxUpdate = 4000
	// maxButton is the longest text of a button.
	maxButton = 75
	// linkKey starts the action ID of a button that opens a page.
	linkKey = "link/"
)

// gist is the start of a report in quotation marks, cut between two words where it can be. The
// report's own quotation marks become ', so it can't end the quote (TestAReportInTheChecklist).
func gist(report string) string {
	out := strings.NewReplacer("“", "'", "”", "'", `"`, "'").Replace(report)
	if r := []rune(out); len(r) > maxGist {
		out = string(r[:maxGist-1])
		if i := strings.LastIndexByte(out, ' '); i > maxGist/2 {
			out = out[:i]
		}
		out = strings.TrimRight(out, " .,;:") + "…"
	}
	return "“" + out + "”"
}

// withoutReports is run with no report in its checklist.
func withoutReports(run inbox.RunDetail) inbox.RunDetail {
	run.Steps = slices.Clone(run.Steps)
	for i := range run.Steps {
		run.Steps[i].Report = ""
	}
	return run
}

// from is the line that names the step a quoted report is of.
func from(run inbox.RunDetail, step string) bits {
	return bits{raw("From "), strong(named(run.Descriptions, step)), raw(":")}
}

// quoted is a report as a quote under lead. The quote shows its text as typed, so nothing in it mentions anyone or passes for a line of the bridge
// (TestAReportCannotPassForTheBridge). text is the same for notifications and screen readers.
func quoted(lead bits, report string) (text string, elements []slack.RichTextElement) {
	return unbold(lead.mrkdwn()) + escape("\n> "+report), []slack.RichTextElement{
		slack.NewRichTextSection(lead.elements()...),
		&slack.RichTextQuote{Type: slack.RTEQuote, Elements: bits{raw(report)}.elements()},
	}
}

// reportPost is line, then the report of step when it has one.
func reportPost(key, line string, run inbox.RunDetail, step, report string) threadPost {
	if report == "" {
		return linePost(key, line)
	}
	text, elements := quoted(from(run, step), report)
	return styledPost(key, unbold(line)+"\n"+text, slack.NewSectionBlock(mrkdwn(line), nil, nil), slack.NewRichTextBlock("", elements...))
}

// unbold is a line of the bridge without the marks that bold makes.
func unbold(line string) string { return strings.ReplaceAll(line, "*", "") }

// styledPost is a post whose blocks say what text says. Slack shows text as typed where it shows
// it at all, which is in notifications and when it refuses the blocks (TestAResultSlackWontRender).
func styledPost(key, text string, blocks ...slack.Block) threadPost {
	p := linePost(key, text)
	p.opts = append(p.opts, slack.MsgOptionDisableMarkdown())
	p.styled = blocks
	return p
}

// resultPost is line, which says how run ended, then what the Workflow says the run leaves.
func resultPost(key, line string, run inbox.RunDetail) threadPost {
	if run.Result == nil {
		return linePost(key, line)
	}
	text := []string{unbold(line)}
	var elements []slack.RichTextElement
	if run.Result.Text != "" {
		text, elements = append(text, escape(run.Result.Text)), append(elements, slack.NewRichTextSection(bits{raw(run.Result.Text)}.elements()...))
	}
	if i := slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == run.Result.Quote && s.Report != "" }); i >= 0 {
		quote, more := quoted(from(run, run.Result.Quote), run.Steps[i].Report)
		text, elements = append(text, quote), append(elements, more...)
	}
	blocks := []slack.Block{slack.NewSectionBlock(mrkdwn(line), nil, nil)}
	if len(elements) > 0 {
		blocks = append(blocks, slack.NewRichTextBlock("", elements...))
	}
	var buttons []slack.BlockElement
	for i, l := range run.Result.Links {
		buttons = append(buttons, slack.NewButtonBlockElement(fmt.Sprint(linkKey, i), "", plainText(opens(l))).WithURL(l.URL))
		text = append(text, escape(l.Text+": "+l.URL))
	}
	if len(buttons) > 0 {
		blocks = append(blocks, slack.NewActionBlock("", buttons...))
	}
	return styledPost(key, strings.Join(text, "\n"), blocks...)
}

// opens is what the button of l says: the author's words and the host that l goes to. A host too
// long for the button loses its start, because its end says whose it is.
func opens(l ir.Link) string {
	u, err := url.Parse(l.URL)
	if err != nil {
		return l.Text
	}
	label, host := l.Text+" · ", []rune(u.Host)
	if room := maxButton - len([]rune(label)); len(host) > room {
		host = append([]rune("…"), host[len(host)-room+1:]...)
	}
	return label + string(host)
}
