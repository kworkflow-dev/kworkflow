package thread

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// line is one line of a post, in kworkflow's words.
type line = []chat.Piece

func raw(text string) chat.Piece    { return chat.Piece{Text: text} }
func strong(text string) chat.Piece { return chat.Piece{Text: text, Bold: true} }
func code(text string) chat.Piece   { return chat.Piece{Text: text, Code: true} }
func person(id string) chat.Piece   { return chat.Piece{Person: id} }
func when(at time.Time) chat.Piece  { return chat.Piece{At: at} }
func words(text string) line        { return line{raw(text)} }

// clockFor is for how long a time needs no date.
const clockFor = 12 * time.Hour

// timed is text and then when, as a message shows it at the time at.
func timed(text string, when, at time.Time) line {
	if at.Sub(when) < clockFor {
		return line{raw(text + " at "), {At: when, Clock: true}}
	}
	return line{raw(text + " "), {At: when}}
}

// marked is l with mark before it.
func marked(mark chat.Mark, l line) line {
	out := slices.Clone(l)
	out[0].Mark = mark
	return out
}

// sentences joins those of lines that say something, with a space between two.
func sentences(lines ...line) line {
	var out line
	for _, l := range lines {
		if len(l) == 0 {
			continue
		}
		if len(out) > 0 {
			out = append(out, raw(" "))
		}
		out = append(out, l...)
	}
	return out
}

// typed is l without its formats and marks.
func typed(l line) string {
	var out strings.Builder
	for _, p := range l {
		switch {
		case !p.At.IsZero():
			if !p.Clock {
				out.WriteString(p.At.UTC().Format("Jan 2 "))
			}
			out.WriteString(p.At.UTC().Format("15:04 UTC"))
		case p.Person != "":
			out.WriteString("<@" + p.Person + ">")
		default:
			out.WriteString(p.Text)
		}
	}
	return out.String()
}

// markSize is how many characters a chat service can store for a mark, such as :hourglass_flowing_sand: and a space.
const markSize = 26

// escaped is as long as text can be in a chat service, where a : can get a character that keeps it from
// starting an emoji's code.
var escaped = strings.NewReplacer(":", "::", "&", "&amp;", "<", "&lt;", ">", "&gt;")

// length is how many characters a chat service can store for parts.
func length(parts []chat.Part) int {
	n := 0
	for _, p := range parts {
		for _, piece := range p.Line {
			if piece.Mark != "" {
				n += markSize
			}
		}
		text := p.Markdown
		if p.Quote {
			text = "> " + strings.ReplaceAll(text, "\n", "\n> ")
		}
		n += utf8.RuneCountInString(escaped.Replace(typed(p.Line)+text+p.Typed)) + 1
	}
	return n
}

// post is a post with the keys of State.Told for what it tells of the run.
type post struct {
	chat.Post
	says []string
	// writers are the people who hear it when the chat service can't have the post.
	writers []string
}

const (
	unshown = "I couldn't post the whole answer to your message here. Ask again, perhaps for a shorter one, or tell an operator if it keeps failing."
	unasked = "I have a question for you that I can't show here. Answer it in the inbox."
)

func linePost(key string, l line) post {
	return post{Key: key, Kind: engine.KindNotice, Parts: []chat.Part{{Line: l}}}
}

// quoted is a report as a quote under lead. An agent or an event wrote it, so the quote bar marks all of it.
func quoted(lead line, report string) []chat.Part {
	return []chat.Part{{Line: lead}, {Markdown: report, Quote: true}}
}

// named is what people read for a step: its description, or its name when it has none.
func named(descriptions map[string]string, step string) string {
	return cmp.Or(descriptions[step], step)
}

func countOf(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

// howLong is d as a person says it, rounded up: in minutes, from an hour on in half hours, and from two days on in
// days.
func howLong(d time.Duration) string {
	up := func(unit time.Duration) int { return max(int((d+unit-1)/unit), 1) }
	halves := up(30 * time.Minute)
	switch {
	case d <= 59*time.Minute:
		return countOf(up(time.Minute), "minute")
	case halves >= 2*48:
		return countOf(up(24*time.Hour), "day")
	case halves%2 == 1:
		return fmt.Sprintf("%d½ hours", halves/2)
	}
	return countOf(halves/2, "hour")
}

func truncate(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

// firstLine is text's first line, cut to 80 characters.
func firstLine(text string) string {
	out, _, more := strings.Cut(text, "\n")
	if r := []rune(out); len(r) > 80 {
		out, more = string(r[:80]), true
	}
	if more {
		out = strings.TrimSpace(out) + "…"
	}
	return out
}

func stepOf(steps []engine.StepState, is func(engine.StepState) bool) *engine.StepState {
	if i := slices.IndexFunc(steps, is); i >= 0 {
		return &steps[i]
	}
	return nil
}
