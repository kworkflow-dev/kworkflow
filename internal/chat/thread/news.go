package thread

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// newsKey starts the key of a post about what a run did.
const newsKey = "news/"

// maxNews bounds a post about what a run did, so that one message of a chat shows it.
const maxNews = 3000

// minRepeat is the shortest report that counts as said when a title has it. A count or a "yes" can be
// there by chance.
const minRepeat = 12

// happening is one thing that a run did, for people to read. says is its key in State.Told, or ""
// when it goes only with another. quote is a report under line.
type happening struct {
	at    time.Time
	says  string
	line  line
	quote string
}

// cameOut is the key of how a visit of a step ended, and isOn of the run getting to it. Whichever
// post says one of them has it in post.says.
func cameOut(visit string) string        { return "out/" + visit }
func isOn(step *engine.StepState) string { return "on/" + step.Visit() }

// news are posts with all that run did from since to at and the thread hasn't told, oldest first. They are one
// post up to maxNews characters (TestTheNewsOfALongRun).
func news(run inbox.RunDetail, since, at time.Time, told map[string]bool) []post {
	now := run.Current()
	// Between two steps, the next read knows what comes next. An open decision's own post can say what
	// came out of the step before it, so the news waits for that post.
	if run.Close == nil && (now == nil || now.Kind == ir.KindApproval && len(run.Tasks) == 0 && !run.Elsewhere) {
		return nil
	}
	var all []happening
	add := func(at *time.Time, says string, l line, quote string) {
		if at != nil && !at.Before(since) && !told[says] {
			all = append(all, happening{*at, says, l, quote})
		}
	}
	moved, went := movedOn(run, since, at, told), ", and I went on."
	if len(moved) > 0 {
		went = "."
	}
	for _, m := range run.MessageReports {
		add(&m.At, fmt.Sprintf("message/%d", m.Number), line{raw("My answer from "), strong(named(run.Descriptions, m.Step)), raw(":")}, m.Report)
	}
	for _, a := range run.AgentAnswers {
		// The count can still grow while the step runs.
		if now == nil || now.Visit() != a.Visit {
			had, them := "I had a question in ", ", and answered it from "
			if a.Count > 1 {
				had, them = fmt.Sprintf("I had %d questions in ", a.Count), ", and answered them from "
			}
			add(&a.At, "asked/"+a.Visit+"/"+a.Step, line{raw(had), strong(named(run.Descriptions, a.Step)), raw(them), strong(named(run.Descriptions, a.By)), raw(".")}, "")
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
		case mark == chat.Failed && s.Status != engine.StatusRejected:
			// The run went on when it is on another step, or ended well. Otherwise its end says why.
			if now != nil && now.Name != s.Name || run.Close != nil && run.Status == statusCompleted {
				failed := line{name, raw(" " + note)}
				if s.Failed > 0 {
					failed = partly(s.Failed, s.Of, name)
				}
				add(s.Ended, "failed/"+s.Visit(), append(marked(chat.Failed, failed), raw(went)), "")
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
	var posts []post
	from, size := 0, 0
	for i, h := range all {
		long := utf8.RuneCountInString(typed(h.line) + h.quote)
		if size += long; size > maxNews && h.says != "" && i > from {
			posts, from, size = append(posts, newsPost(all[from:i])), i, long
		}
	}
	return slices.DeleteFunc(append(posts, newsPost(all[from:])), func(p post) bool { return p.Key == "" })
}

// movedOn says what run is on, after what brought it there that no report says. It is nothing for a
// step back or a decision, whose own posts say it, and for the first step, which the first message
// has. A step that the checklist leaves out counts only after one that people follow, or when it waits long.
func movedOn(run inbox.RunDetail, since, at time.Time, told map[string]bool) []happening {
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
	first, follow := now.Times < 2, !now.Unlisted || hiddenWait(run) && untilTold(*now, at) <= 0 && !toldEarlier(*now, told)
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
		var how line
		switch {
		case s.Status == engine.StatusRejected && unanswered(run, s.Name):
			how = marked(chat.Failed, line{raw("Nobody answered "), name, raw(".")})
		case s.Status == engine.StatusRejected:
			how = marked(chat.Failed, line{raw("The answer to "), name, raw(" was no.")})
		case s.Status != engine.StatusSucceeded || s.Failed > 0:
			continue
		case s.Kind == ir.KindApproval:
			how = marked(chat.Did, words("Approved."))
		case s.Report != "" && !repeats(run, s):
			continue
		default:
			how = marked(chat.Did, line{name, raw(" is done.")})
		}
		moved = append(moved, happening{at: *s.Ended, says: out, line: how})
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
	next := line{raw(lead), strong(named(run.Descriptions, now.Name)), raw(again(*now) + ".")}
	if now.Kind == ir.KindWaitEvent && now.Until != nil {
		next = append(next, raw(" I'll wait at most "+howLong(min(now.Until.Sub(at), now.Until.Sub(*now.Since)))+"."))
	}
	return append(moved, happening{at: *now.Since, says: isOn(now), line: next})
}

// hiddenWait says that run waits for an event in a step that its checklist leaves out.
func hiddenWait(run inbox.RunDetail) bool {
	now := run.Current()
	return now != nil && now.Unlisted && now.Kind == ir.KindWaitEvent
}

// untilTold is how long after at the thread says what a hiddenWait in step waits for. Most of them are over
// before that.
func untilTold(step engine.StepState, at time.Time) time.Duration {
	return step.Since.Add(time.Minute).Sub(at)
}

// toldEarlier says that the thread was on step in an earlier round.
func toldEarlier(step engine.StepState, told map[string]bool) bool {
	for step.Times--; step.Times > 0; step.Times-- {
		if told[isOn(&step)] {
			return true
		}
	}
	return false
}

// repeats says whether the report of s is what its agent answered to a message, which has a line of
// its own.
func repeats(run inbox.RunDetail, s engine.StepState) bool {
	return slices.ContainsFunc(run.MessageReports, func(m engine.MessageReport) bool {
		return m.Step == s.Name && m.Report == s.Report && s.Since != nil && !m.At.Before(*s.Since)
	})
}

// titleSays are the keys of the reports that the title or the body of task has.
func titleSays(run inbox.RunDetail, task inbox.TaskItem) []string {
	title := strings.Join(strings.Fields(task.Title+"\n"+engine.Excerpt(task.Body, maxBody, maxStart)), " ")
	var out []string
	for _, s := range run.Steps {
		if len(s.Report) >= minRepeat && strings.Contains(title, strings.Join(strings.Fields(strings.TrimSuffix(s.Report, "…")), " ")) {
			out = append(out, cameOut(s.Visit()))
		}
	}
	return out
}

// newsPost is all in one post, which has the mark of its first line unless a later one has another
// (TestTheMarkOfAPost). It has no key when nothing in all goes without another.
func newsPost(all []happening) post {
	var mark chat.Mark
	var says []string
	var parts []chat.Part
	var section line
	for i, h := range all {
		if h.says != "" && !slices.Contains(says, h.says) {
			says = append(says, h.says)
		}
		switch now := h.line[0].Mark; {
		case i == 0:
			mark = now
		case now != "" && now != mark:
			mark = ""
		}
		h.line = marked("", h.line)
		if section = sentences(section, h.line); h.quote != "" {
			parts, section = append(parts, quoted(section, h.quote)...), nil
		}
	}
	if len(says) == 0 {
		return post{}
	}
	if len(section) > 0 {
		parts = append(parts, chat.Part{Line: section})
	}
	parts[0].Line = marked(mark, parts[0].Line)
	return post{Key: newsKey + says[0], Kind: engine.KindNotice, Parts: parts, says: says}
}

// reported is the line over the report of a step.
func reported(run inbox.RunDetail, step string, well bool) line {
	if well {
		return marked(chat.Did, line{strong(named(run.Descriptions, step)), raw(" is done:")})
	}
	return from(run.Descriptions, step)
}

// partly says how many branches or items of the fan-out called name failed.
func partly(failed, of int, name chat.Piece) line {
	return line{raw(fmt.Sprintf("%d of %d failed in ", failed, of)), name}
}

// because says what happened in the step a run came back from. The run knows how that step
// ended, and not what its author made of the output.
func because(run inbox.RunDetail, back engine.Return) line {
	name := strong(named(run.Descriptions, back.From))
	var how line
	switch {
	case back.Failed > 0:
		how = append(partly(back.Failed, back.Of, name), raw(", so"))
	case back.Status == engine.StatusTimedOut:
		how = line{name, raw(" ran out of time, so")}
	case back.Status == engine.StatusFailed:
		how = line{name, raw(" failed, so")}
	case back.Status == engine.StatusRejected && unanswered(run, back.From):
		how = line{raw("Nobody answered "), name, raw(", so")}
	case back.Status == engine.StatusRejected:
		how = line{raw("The answer to "), name, raw(" was no, so")}
	default:
		return line{raw("After "), name, raw(",")}
	}
	return marked(chat.Failed, how)
}
