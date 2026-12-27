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

// typed is l without its formats.
func typed(l line) string {
	var out strings.Builder
	for _, p := range l {
		switch {
		case !p.At.IsZero():
			out.WriteString(p.At.UTC().Format("Jan 2 15:04 UTC"))
		case p.Person != "":
			out.WriteString("<@" + p.Person + ">")
		default:
			out.WriteString(p.Text)
		}
	}
	return out.String()
}

func length(parts []chat.Part) int {
	n := 0
	for _, p := range parts {
		n += utf8.RuneCountInString(typed(p.Line)+p.Markdown+p.Typed) + 1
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
	unasked = "The agent asks you something that I can't show here. Answer it in the inbox."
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

// again says which time a step runs, or "" the first time.
func again(step engine.StepState) string {
	if step.Times < 2 {
		return ""
	}
	return " (" + engine.Ordinal(step.Times) + " time)"
}

func countOf(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

// howLong is d to the minute, in days, hours and minutes.
func howLong(d time.Duration) string {
	left := max(int(d.Round(time.Minute)/time.Minute), 1)
	var out []string
	for _, unit := range []struct {
		minutes int
		name    string
	}{{24 * 60, "day"}, {60, "hour"}, {1, "minute"}} {
		if n := left / unit.minutes; n > 0 {
			out = append(out, countOf(n, unit.name))
		}
		left %= unit.minutes
	}
	if last := len(out) - 1; last > 0 {
		return strings.Join(out[:last], ", ") + " and " + out[last]
	}
	return out[0]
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
