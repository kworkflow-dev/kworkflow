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
// also is another key that the post has then. own has the line stand alone under its mark, and alone has the
// quote go without its line.
type happening struct {
	at    time.Time
	says  string
	line  line
	quote string
	also  string
	own   bool
	alone bool
}

// cameOut is the key of how a visit of a step ended, and isOn of the run getting to it. Whichever
// post says one of them has it in post.says.
func cameOut(visit string) string        { return "out/" + visit }
func isOn(step *engine.StepState) string { return "on/" + step.Visit() }

// waitsFor is the key of a wait for the event of a step that asks nobody for anything, in any round.
func waitsFor(step engine.StepState) string { return "wait/" + step.Name }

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
		if at != nil && !at.Before(since) && !told[says] && !slices.ContainsFunc(all, func(h happening) bool { return says != "" && h.says == says }) {
			all = append(all, happening{at: *at, says: says, line: l, quote: quote})
		}
	}
	report := func(at *time.Time, says string, visit, from string, of int, well bool, text string) {
		add(at, says, reported(run, from, well), text)
		if last := len(all) - 1; last >= 0 && all[last].says == says {
			// The post before says which step the run was on. Several parts of a step can speak in one report. A
			// comment that another step took can stand above it, and then the report names its step
			// (TestAReportDoesNotAnswerAComment).
			all[last].alone = well && of == 0 && (visit == "" || !askedOthers(run, visit))
		}
	}
	moved, on := movedOn(run, since, at, told)
	went := ", and I went on."
	if len(moved) > 0 || on != nil {
		went = "."
	}
	visits := slices.Concat(run.Earlier, run.Steps)
	for i, s := range visits {
		earlier := i < len(run.Earlier)
		name := strong(named(run.Descriptions, s.Name))
		// A message in the thread sent the run back, so its writer knows.
		if s.Back != nil && s.Back.Status != engine.StatusReplied {
			well := s.Back.Status == engine.StatusSucceeded && s.Back.Failed == 0
			if s.Back.Report != "" {
				report(s.Since, cameOut(s.Back.Visit), s.Back.Visit, s.Back.From, s.Back.Of, well, s.Back.Report)
			}
			switch {
			case well && (earlier || s.Asks != ""):
				// What the step asks says enough (TestAWaitThatAsksAgain), or what came out of it.
			case well && waited(run, s.Back.From):
				add(s.Since, isOn(&s), words("I'm working on what came in."), "")
			default:
				add(s.Since, isOn(&s), dotted(append(because(run, *s.Back), raw(" I've gone back to "), name)), "")
			}
		}
		out := cameOut(s.Visit())
		mark, note := state(run, s)
		// The run went on when it is on another step, or ended well. Otherwise its end says why.
		wentOn := earlier || now != nil && now.Name != s.Name || run.Close != nil && run.Status == statusCompleted
		// Then the step that the run went back to says why.
		wentBack := slices.ContainsFunc(visits, func(to engine.StepState) bool { return to.Back != nil && to.Back.Visit == s.Visit() })
		switch {
		case s.Status == engine.StatusTimedOut && s.Asks != "" && s.Report == "":
			if wentOn && !wentBack {
				add(s.Ended, out, append(nothingCame(name), raw(went)), "")
			}
		case mark == chat.Failed && s.Status != engine.StatusRejected:
			if wentOn {
				failed := line{name, raw(" " + note)}
				if s.Failed > 0 {
					failed = partly(s.Failed, s.Of, name)
				}
				if !wentBack {
					add(s.Ended, "failed/"+s.Visit(), append(marked(chat.Failed, failed), raw(went)), "")
				}
				if s.Report != "" {
					report(s.Ended, out, s.Visit(), s.Name, s.Of, false, s.Report)
				}
			}
		case s.Report != "" && !s.Unlisted && !repeats(run, s):
			report(s.Ended, out, s.Visit(), s.Name, s.Of, s.Status == engine.StatusSucceeded, s.Report)
		}
	}
	all = append(all, moved...)
	// A step that only begins is no news (TestAStepThatNobodyNeeds).
	if on != nil && (on.own || len(all) > 0) {
		all = append(all, *on)
	}
	for _, m := range run.MessageReports {
		// What I read ends in one post, once the approval asks again.
		if reads(run) == "" {
			report(&m.At, messageKey(m), "", m.Step, 0, true, m.Report)
		}
	}
	for _, a := range run.AgentAnswers {
		// The count can still grow while the step runs.
		if now == nil || now.Visit() != a.Visit {
			add(&a.At, "asked/"+a.Visit+"/"+a.Step, line{raw("In "), strong(named(run.Descriptions, a.Step)), raw(", I checked what I did in "), strong(named(run.Descriptions, a.By)), raw(".")}, "")
		}
	}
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

// movedOn has the decisions that brought run where it is, and in on what it does now. Both are empty at a
// decision, or a step back that asks for nothing, whose own posts say it, and at the first step, which the first
// message has. A step that the checklist leaves out counts only after one that people follow, or when it asks for
// something.
func movedOn(run inbox.RunDetail, since, at time.Time, told map[string]bool) (moved []happening, on *happening) {
	now := run.Current()
	// A wait that began to ask while it waited says so in a post of its own, unless the post for the visit says it
	// (TestAWaitThatBeginsToAsk).
	var asked string
	var turn *happening
	if now != nil && now.Since != nil && now.Asked != nil && now.Asks != "" && !run.Stopping {
		if asked = isOn(now) + "@" + now.Asked.UTC().Format(time.RFC3339); !told[asked] && !now.Asked.Before(since) {
			turn = &happening{at: *now.Asked, says: asked, line: dotted(line{{Mark: chat.Asks, Text: yourTurn}, strong(now.Asks)}), own: true}
		}
		if told[isOn(now)] || now.Since.Before(since) {
			return nil, turn
		}
	}
	if now == nil || now.Since == nil || now.Since.Before(since) || now.Back != nil && now.Asks == "" || now.Kind == ir.KindApproval || run.Stopping || told[isOn(now)] {
		return nil, nil
	}
	// What ended before the last step that the thread said the run was on isn't news.
	for _, s := range run.Steps {
		if s.Since != nil && s.Name != now.Name && (s.Kind == ir.KindApproval || told[isOn(&s)]) && s.Since.After(since) {
			since = *s.Since
		}
	}
	wait, known := now.Kind == ir.KindWaitEvent, now.Asks == "" && told[waitsFor(*now)]
	first, follow := now.Times < 2, !known && (!now.Unlisted || now.Asks != "")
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
			how = marked(chat.Passed, line{raw("The answer to "), name, raw(" was no.")})
		case s.Status != engine.StatusSucceeded || s.Failed > 0:
			continue
		case s.Kind == ir.KindApproval:
			how = marked(chat.Did, words("Approved."))
		default:
			continue
		}
		moved = append(moved, happening{at: *s.Ended, says: out, line: how})
	}
	if first || !follow {
		return nil, turn
	}
	if known {
		return moved, nil
	}
	lead := "I'm on to the next step: "
	switch {
	case wait && run.Descriptions[now.Name] == "":
		lead = "I'm waiting for "
	case now.Times > 1:
		lead = "I'm on to "
	}
	next := line{raw(lead), strong(named(run.Descriptions, now.Name))}
	if now.Asks != "" {
		next = line{{Mark: chat.Asks, Text: yourTurn}, strong(now.Asks)}
	}
	next = dotted(next)
	if wait && now.Until != nil {
		next = append(next, raw(" I'll wait up to "+howLong(min(now.Until.Sub(at), now.Until.Sub(*now.Since)))+"."))
	}
	on = &happening{at: *now.Since, says: isOn(now), line: next, own: now.Asks != ""}
	if wait && now.Asks == "" {
		on.also = waitsFor(*now)
	} else {
		on.also = asked
	}
	return moved, on
}

// askedOthers says whether the last comment in run.Shown that a person wrote and the run acts on was taken by another
// step than visit. The report of visit is then no answer to that comment (TestAReportDoesNotAnswerAComment). The thread
// passes the events that it showed, the posts in the order of their newest messages.
func askedOthers(run inbox.RunDetail, visit string) bool {
	for _, p := range slices.Backward(run.Shown) {
		for _, e := range slices.Backward(p.Events) {
			if e.Author != "" && e.Fate != engine.ShownRefused {
				return e.Took != visit
			}
		}
	}
	return false
}

// waited says whether the step called name waits for events.
func waited(run inbox.RunDetail, name string) bool {
	return slices.ContainsFunc(run.Steps, func(s engine.StepState) bool { return s.Name == name && s.Kind == ir.KindWaitEvent })
}

// nothingCame says that the time of the wait called name was up.
func nothingCame(name chat.Piece) line { return line{raw("Nothing came in time for "), name} }

// dotted is l with a dot, unless it ends a sentence already.
func dotted(l line) line {
	if text := l[len(l)-1].Text; text != "" && strings.ContainsAny(text[len(text)-1:], ".!?") {
		return l
	}
	return append(l, raw("."))
}

// repeats says whether the report of s is what its agent answered to a message, which has a line of
// its own.
func repeats(run inbox.RunDetail, s engine.StepState) bool {
	return slices.ContainsFunc(run.MessageReports, func(m engine.MessageReport) bool {
		return m.Step == s.Name && m.Report == s.Report && s.Since != nil && !m.At.Before(*s.Since)
	})
}

// saysAgain says that m is what its step reported before anybody wrote. An agent that gives its whole reply again
// has no answer in it (TestAnAnswerThatSaysNothingNew).
func saysAgain(run inbox.RunDetail, m engine.MessageReport) bool {
	return len(m.Report) >= minRepeat && slices.ContainsFunc(slices.Concat(run.Earlier, run.Steps), func(s engine.StepState) bool {
		return s.Name == m.Step && s.Report == m.Report && (s.Back == nil || s.Back.Status != engine.StatusReplied)
	})
}

func messageKey(m engine.MessageReport) string { return fmt.Sprintf("message/%d", m.Number) }

// titleSays are the keys of the reports that the title or the body of task has.
func titleSays(run inbox.RunDetail, task inbox.TaskItem) []string {
	title := strings.Join(strings.Fields(task.Title+"\n"+engine.Excerpt(task.Body, maxBody, maxStart)), " ")
	var out []string
	has := func(report, key string) {
		if len(report) >= minRepeat && strings.Contains(title, strings.Join(strings.Fields(strings.TrimSuffix(report, "…")), " ")) {
			out = append(out, key)
		}
	}
	for _, s := range run.Steps {
		has(s.Report, cameOut(s.Visit()))
	}
	for _, m := range run.MessageReports {
		has(m.Report, messageKey(m))
	}
	return out
}

// newsPost is all in one post, which has the mark of its first line unless a later one has another
// (TestTheMarkOfAPost). It has no key when nothing in all goes without another.
func newsPost(all []happening) post {
	var says []string
	for _, h := range all {
		for _, key := range []string{h.says, h.also} {
			if key != "" && !slices.Contains(says, key) {
				says = append(says, key)
			}
		}
	}
	if len(says) == 0 {
		return post{}
	}
	var mark chat.Mark
	var parts, own []chat.Part
	var section line
	for i, h := range all {
		if h.own {
			own = append(own, chat.Part{Line: h.line})
			continue
		}
		switch now := h.line[0].Mark; {
		case i == 0:
			mark = now
		case now != "" && now != mark:
			mark = ""
		}
		if h.alone {
			parts, section = append(append(parts, flushed(section)...), chat.Part{Markdown: h.quote, Quote: true}), nil
			continue
		}
		h.line = marked("", h.line)
		if section = sentences(section, h.line); h.quote != "" {
			parts, section = append(parts, quoted(section, h.quote)...), nil
		}
	}
	parts = append(parts, flushed(section)...)
	if len(parts) > 0 && len(parts[0].Line) > 0 {
		parts[0].Line = marked(mark, parts[0].Line)
	}
	return post{Key: newsKey + says[0], Kind: engine.KindNotice, Parts: append(parts, own...), says: says}
}

// flushed is l as a part, or none without words.
func flushed(l line) []chat.Part {
	if len(l) == 0 {
		return nil
	}
	return []chat.Part{{Line: l}}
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
	case back.Status == engine.StatusTimedOut && waited(run, back.From):
		return append(nothingCame(name), raw(", so"))
	case back.Status == engine.StatusTimedOut:
		how = line{name, raw(" ran out of time, so")}
	case back.Status == engine.StatusFailed:
		how = line{name, raw(" failed, so")}
	case back.Status == engine.StatusRejected && unanswered(run, back.From):
		how = line{raw("Nobody answered "), name, raw(", so")}
	case back.Status == engine.StatusRejected:
		return marked(chat.Passed, line{raw("The answer to "), name, raw(" was no, so")})
	default:
		return line{raw("After "), name, raw(",")}
	}
	return marked(chat.Failed, how)
}
