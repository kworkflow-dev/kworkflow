package slackbridge

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// bits is a line of the bridge.
type bits []chat.Piece

func raw(text string) chat.Piece { return chat.Piece{Text: text} }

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
