package slackbridge

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// newsKey starts the key of a post about what a run did.
const newsKey = "news/"

// maxNews bounds a post about what a run did. Slack splits a text of more than 4,000 characters.
const maxNews = 3000

// minRepeat is the shortest report that counts as said when a title has it. A count or a "yes" can be
// there by chance.
const minRepeat = 12

// happening is one thing that a run did, for people to read. says is its key in thread.posted, or ""
// when it goes only with another. quote is a report under line.
type happening struct {
	at    time.Time
	says  string
	line  bits
	quote string
}

// cameOut is the key of how a visit of a step ended, and isOn of the run getting to it. Whichever
// post says one of them has it in threadPost.says.
func cameOut(visit string) string        { return "out/" + visit }
func isOn(step *engine.StepState) string { return "on/" + step.Visit() }

// news are posts with all that run did after since and the thread hasn't told, oldest first. They are
// one post up to maxNews characters (TestTheNewsOfALongRun).
func news(run inbox.RunDetail, since time.Time, told map[string]bool) []threadPost {
	now := run.Current()
	// Between two steps, the next poll knows what comes next. An open decision's own post can say what
	// came out of the step before it, so the news waits for that post.
	if run.Close == nil && (now == nil || now.Kind == ir.KindApproval && len(run.Tasks) == 0 && !run.Elsewhere) {
		return nil
	}
	var all []happening
	add := func(at *time.Time, says string, line bits, quote string) {
		if at != nil && !at.Before(since) && !told[says] {
			all = append(all, happening{*at, says, line, quote})
		}
	}
	moved, went := movedOn(run, since, told), ", and I went on."
	if len(moved) > 0 {
		went = "."
	}
	for _, m := range run.MessageReports {
		add(&m.At, fmt.Sprintf("message/%d", m.Number), bits{strong(named(run.Descriptions, m.Step)), raw(" answered:")}, m.Report)
	}
	for _, a := range run.AgentAnswers {
		// The count can still grow while the step runs.
		if now == nil || now.Visit() != a.Visit {
			questions := " answered a question from "
			if a.Count > 1 {
				questions = fmt.Sprintf(" answered %d questions from ", a.Count)
			}
			add(&a.At, "asked/"+a.Visit+"/"+a.Step, bits{strong(named(run.Descriptions, a.By)), raw(questions), strong(named(run.Descriptions, a.Step)), raw(".")}, "")
		}
	}
	for _, s := range run.Steps {
		name := strong(named(run.Descriptions, s.Name))
		// A message in the thread sent the run back, so its writer knows.
		if s.Back != nil && s.Back.Status != engine.StatusReplied {
			if s.Back.Report != "" {
				add(s.Since, cameOut(s.Back.Visit), reported(run, s.Back.From, s.Back.Status == engine.StatusSucceeded && s.Back.Failed == 0), s.Back.Report)
			}
			add(s.Since, isOn(&s), append(because(run, *s.Back), raw(" I've gone back to "), name, raw(again(s)+".")), "")
		}
		out := cameOut(s.Visit())
		mark, note := state(run, s)
		switch {
		case mark == wentWrong && s.Status != engine.StatusRejected:
			// The run went on when it is on another step, or ended well. Otherwise its end says why.
			if now != nil && now.Name != s.Name || run.Close != nil && run.Status == statusCompleted {
				line := bits{name, raw(" " + note)}
				if s.Failed > 0 {
					line = partly(s.Failed, s.Of, name)
				}
				add(s.Ended, "failed/"+s.Visit(), append(line, raw(went)), "")
				if s.Report != "" {
					add(s.Ended, out, reported(run, s.Name, false), s.Report)
				}
			}
		case s.Report != "" && !s.Unlisted && !repeats(run, s):
			add(s.Ended, out, reported(run, s.Name, s.Status == engine.StatusSucceeded), s.Report)
		}
	}
	all = append(all, moved...)
	slices.SortStableFunc(all, func(a, b happening) int { return a.at.Compare(b.at) })
	var posts []threadPost
	from, size := 0, 0
	for i, h := range all {
		long := utf8.RuneCountInString(h.line.typed() + escape(h.quote))
		if size += long; size > maxNews && h.says != "" && i > from {
			posts, from, size = append(posts, newsPost(all[from:i])), i, long
		}
	}
	return slices.DeleteFunc(append(posts, newsPost(all[from:])), func(p threadPost) bool { return p.key == "" })
}

// movedOn says what run is on, after what brought it there that no report says. It is nothing for a
// step back or a decision, whose own posts say it, and for the first step, which the first message
// has. A step that the checklist leaves out counts only after one that people follow.
func movedOn(run inbox.RunDetail, since time.Time, told map[string]bool) []happening {
	now := run.Current()
	if now == nil || now.Since == nil || now.Since.Before(since) || now.Back != nil || now.Kind == ir.KindApproval || run.Stopping || told[isOn(now)] {
		return nil
	}
	// What ended before the last step that the thread said the run was on isn't news.
	for _, s := range run.Steps {
		if s.Since != nil && s.Name != now.Name && (s.Kind == ir.KindApproval || told[isOn(&s)]) && s.Since.After(since) {
			since = *s.Since
		}
	}
	var moved []happening
	first, follow := now.Times < 2, !now.Unlisted
	for _, s := range run.Steps {
		if s.Name == now.Name || s.Times == 0 {
			continue
		}
		first = false
		out := cameOut(s.Visit())
		if s.Ended == nil || s.Ended.Before(since) || told[out] || s.Unlisted && s.Kind != ir.KindApproval {
			continue
		}
		follow = true
		name := strong(named(run.Descriptions, s.Name))
		var line bits
		switch {
		case s.Status == engine.StatusRejected && unanswered(run, s.Name):
			line = bits{raw("Nobody answered "), name, raw(".")}
		case s.Status == engine.StatusRejected:
			line = bits{raw("The answer to "), name, raw(" was no.")}
		case s.Status != engine.StatusSucceeded || s.Failed > 0:
			continue
		case s.Kind == ir.KindApproval:
			line = bits{raw("Approved.")}
		case s.Report != "" && !repeats(run, s):
			continue
		default:
			line = bits{name, raw(" is done.")}
		}
		moved = append(moved, happening{at: *s.Ended, says: out, line: line})
	}
	if first || !follow {
		return nil
	}
	lead := "I'm on to the next step: "
	switch {
	case now.Kind == ir.KindWaitEvent && run.Descriptions[now.Name] == "":
		lead = "I'm waiting for "
	case now.Times > 1:
		lead = "I'm on to "
	}
	line := bits{raw(lead), strong(named(run.Descriptions, now.Name)), raw(again(*now) + ".")}
	if now.Kind == ir.KindWaitEvent && now.Until != nil {
		line = append(line, raw(" I'll wait until "), chat.Piece{At: *now.Until}, raw(" at the latest."))
	}
	return append(moved, happening{at: *now.Since, says: isOn(now), line: line})
}

// repeats says whether the report of s is what its agent answered to a message, which has a line of
// its own.
func repeats(run inbox.RunDetail, s engine.StepState) bool {
	return slices.ContainsFunc(run.MessageReports, func(m engine.MessageReport) bool {
		return m.Step == s.Name && m.Report == s.Report && s.Since != nil && !m.At.Before(*s.Since)
	})
}

// titleSays are the keys of the reports that the title of task has.
func titleSays(run inbox.RunDetail, task inbox.TaskItem) []string {
	title := strings.Join(strings.Fields(task.Title), " ")
	var out []string
	for _, s := range run.Steps {
		if len(s.Report) >= minRepeat && strings.Contains(title, strings.Join(strings.Fields(strings.TrimSuffix(s.Report, "…")), " ")) {
			out = append(out, cameOut(s.Visit()))
		}
	}
	return out
}

// newsPost is all in one post. It has no key when nothing in all goes without another.
func newsPost(all []happening) threadPost {
	var says, text []string
	var elements []slack.RichTextElement
	var section bits
	for _, h := range all {
		if h.says != "" && !slices.Contains(says, h.says) {
			says = append(says, h.says)
		}
		if len(section) > 0 {
			section = append(section, raw(" "))
		}
		if section = append(section, h.line...); h.quote != "" {
			line, quote := quoted(section, h.quote)
			text, elements, section = append(text, line), append(elements, quote...), nil
		}
	}
	if len(says) == 0 {
		return threadPost{}
	}
	if len(section) > 0 {
		text, elements = append(text, section.typed()), append(elements, slack.NewRichTextSection(section.elements()...))
	}
	p := styledPost(newsKey+says[0], strings.Join(text, "\n"), slack.NewRichTextBlock("", elements...))
	p.says = says
	return p
}

// reported is the line over the report of a step.
func reported(run inbox.RunDetail, step string, well bool) bits {
	if well {
		return bits{strong(named(run.Descriptions, step)), raw(" is done:")}
	}
	return from(run, step)
}

// partly says how many branches or items of the fan-out called name failed.
func partly(failed, of int, name chat.Piece) bits {
	return bits{raw(fmt.Sprintf("%d of %d failed in ", failed, of)), name}
}

// because says what happened in the step a run came back from. The run knows how that step
// ended, and not what its author made of the output.
func because(run inbox.RunDetail, back engine.Return) bits {
	name := strong(named(run.Descriptions, back.From))
	switch {
	case back.Failed > 0:
		return append(partly(back.Failed, back.Of, name), raw(", so"))
	case back.Status == engine.StatusTimedOut:
		return bits{name, raw(" ran out of time, so")}
	case back.Status == engine.StatusFailed:
		return bits{name, raw(" failed, so")}
	case back.Status == engine.StatusRejected && unanswered(run, back.From):
		return bits{raw("Nobody answered "), name, raw(", so")}
	case back.Status == engine.StatusRejected:
		return bits{raw("The answer to "), name, raw(" was no, so")}
	}
	return bits{raw("After "), name, raw(",")}
}
