package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
)

// answer is what a person is about to send for a task. It holds the task as it was on the screen, so a
// refresh can't change what they answer (TestTheAnswerGoesToTheTaskOnTheScreen).
type answer struct {
	task     task
	approved bool
	// yes is what is typed to confirm an approval or a rejection. One key isn't enough, because it could
	// belong to a sentence for somewhere else (TestTypingOnApprovesNothing).
	yes       string
	reasoning bool   // the keys go to the reason
	text      string // the reason, or what is typed for a question without choices
	at        int    // the question on the screen, or len(task.Questions) for the last look
	cursor    int    // the choice
	values    [][]string
	hint      string // what the person has to do before Enter works
	sending   bool
	err       error
	maybe     bool // an earlier try may have counted
	over      bool // the inbox takes no more answers to this task
	changed   bool // the inbox has the task with another text now
}

// response is the body of an answer. The inbox counts the same body once.
type response struct {
	ID       string     `json:"id"`
	Approved bool       `json:"approved"`
	Answers  [][]string `json:"answers,omitempty"`
	Reason   string     `json:"reason,omitempty"`
}

type decision struct {
	Approved bool `json:"approved"`
}

type answered struct {
	answer   *answer
	task     task // as the inbox had it just before the answer
	decision decision
	changed  bool // nothing was sent, because the task isn't the one that was read
	err      error
}

// seen is how much of a task was on the screen, counted from the first of its taskLines without a gap.
type seen struct {
	id    text
	lines string
	upTo  int
}

// Smaller windows cut lines off.
const (
	minWidth  = 20
	minHeight = chrome + 2
)

func (m model) tooSmall() bool { return m.width < minWidth || m.height < minHeight }

// same is whether a and b say the same. A task that an agent's turn closed comes back with new times.
func same(a, b *task) bool {
	if a == nil || b == nil {
		return a == b
	}
	x, y := *a, *b
	x.CreatedAt, y.CreatedAt = time.Time{}, time.Time{}
	x.DeadlineAt, y.DeadlineAt = nil, nil
	return reflect.DeepEqual(x, y)
}

// isRead is whether every line of t was on the screen. Its ID alone doesn't say so, because a task can
// come back with another text (TestATaskThatChangedIsReadAgain).
func (m model) isRead(t *task) bool {
	read, ok := m.read[t.ID]
	return ok && same(&read, t)
}

// isDone is whether the person answered t, and it didn't open again since.
func (m model) isDone(t *task) bool {
	done, ok := m.done[t.ID]
	return ok && reflect.DeepEqual(done, *t)
}

// markRead notes which lines of the selected task are on the screen.
func (m *model) markRead() {
	t := m.task()
	if t == nil || m.draft != nil || m.answer != nil || m.isDone(t) {
		return
	}
	lines := m.taskLines(t)
	if all := strings.Join(lines, "\n"); m.seen.id != t.ID || m.seen.lines != all {
		m.seen = seen{id: t.ID, lines: all}
	}
	above := len(m.detailLines()) - len(lines)
	m.scroll = min(m.scroll, m.seen.upTo+above) // A gap would keep the task unread.
	if m.tooSmall() {
		return
	}
	m.seen.upTo = max(m.seen.upTo, min(m.scroll+m.layout().detail-above, len(lines)))
	if m.seen.upTo == len(lines) {
		m.read[t.ID] = *t
	}
}

func (m model) pagesLeft(t *task) string {
	n := (len(m.taskLines(t)) - m.seen.upTo + m.page() - 1) / m.page()
	if n == 1 {
		return "1 page"
	}
	return strconv.Itoa(n) + " pages"
}

const youAnswered = "You answered this. It leaves the list when the run goes on."

// decide starts an answer to the selected task.
func (m *model) decide(approved bool) {
	t := m.task()
	switch {
	case t == nil:
		m.notice = "Select a task first."
	case m.isDone(t):
		m.notice = youAnswered
	case t.Kind == "question" && approved:
		m.scroll = 0
		m.answer = &answer{task: *t, values: make([][]string, len(t.Questions))}
	case t.Kind == "question":
		m.notice = "This is a question. Press a to answer it."
	case approved && m.tooSmall():
		m.notice = "The window is too small to read this."
	case approved && !m.isRead(t):
		m.notice = text("Read to the end before you approve: " + m.pagesLeft(t) + " left. Space shows the next.")
	default:
		m.scroll = 0
		m.answer = &answer{task: *t, approved: approved}
	}
}

func (a *answer) isQuestion() bool { return a.task.Kind == "question" }

// question is the one on the screen, or nil on the last look and for an approval.
func (a *answer) question() *question {
	if a.at < len(a.task.Questions) && a.isQuestion() {
		return &a.task.Questions[a.at]
	}
	return nil
}

// takesText is whether the keys go to a line of text.
func (a *answer) takesText() bool {
	if a.sending || a.maybe || a.over || a.changed {
		return false
	}
	if q := a.question(); q != nil {
		return len(q.Choices) == 0
	}
	return !a.isQuestion() && a.reasoning
}

func (m model) answering(key tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.answer.sending {
		return m, nil
	}
	a := *m.answer
	a.values = slices.Clone(a.values)
	a.hint = ""
	m.answer = &a
	q := a.question()
	switch k := key.String(); {
	case a.over && k == "enter" && a.task.run() != "":
		m.answer = nil
		return m.openRun(a.task.run())
	case k == "esc" && a.maybe:
		m.stopAnswering("Your answer may have counted. The run shows what happened.")
	case k == "esc" && (a.at == 0 || a.over || a.changed):
		m.stopAnswering("")
	case k == "esc":
		a.show(a.at - 1)
		m.scroll = 0
	case a.over || a.changed:
		// The rest of what somebody types must not become keys for the lists (TestATaskThatChangesTakesNoKeys).
	case k == "enter" && q != nil:
		a.next()
		m.scroll = 0
	case k == "enter" && !a.isQuestion() && !strings.EqualFold(strings.TrimSpace(a.yes), "yes"):
		a.yes, a.reasoning = "", false
		a.hint = "Type yes first."
	case k == "enter":
		return m.sendAnswer()
	case a.isQuestion() && q == nil:
		switch k {
		case "space", "pgdown", "down":
			m.scrollBy(m.page())
		case "b", "pgup", "up":
			m.scrollBy(-m.page())
		}
	case a.takesText() && k != "tab":
		if s := edited(a.text, key); s != a.text {
			a.text, a.err = s, nil
		}
	case a.maybe:
		// Only the same answer again counts once, so nothing may change it.
	case q != nil:
		a.choose(q, k)
	case k == "tab":
		a.reasoning = !a.reasoning
	default:
		a.yes = edited(a.yes, key)
	}
	return m, nil
}

func (m *model) stopAnswering(notice text) { m.answer, m.scroll, m.notice = nil, 0, notice }

func (a *answer) choose(q *question, key string) {
	last := len(q.Choices) - 1
	switch key {
	case "up", "k":
		a.cursor = max(a.cursor-1, 0)
		return
	case "down", "j":
		a.cursor = min(a.cursor+1, last)
		return
	case "space":
	default:
		n, err := strconv.Atoi(key)
		if err != nil || n < 1 || n > last+1 {
			return
		}
		a.cursor = n - 1
	}
	a.err = nil
	choice, chosen := q.Choices[a.cursor].raw, a.values[a.at]
	switch {
	case !q.Multiple:
		a.values[a.at] = []string{choice}
	case slices.Contains(chosen, choice):
		a.values[a.at] = slices.DeleteFunc(slices.Clone(chosen), func(c string) bool { return c == choice })
	default:
		a.values[a.at] = append(slices.Clone(chosen), choice)
	}
}

// next keeps the answer to the question on the screen, and shows the one after it.
func (a *answer) next() {
	a.hint = "Pick a choice first."
	if q := a.question(); len(q.Choices) == 0 {
		a.hint = "Write an answer first."
		a.values[a.at] = nil
		if s := strings.TrimSpace(a.text); s != "" {
			a.values[a.at] = []string{s}
		}
	}
	if len(a.values[a.at]) > 0 {
		a.hint = ""
		a.show(a.at + 1)
	}
}

func (a *answer) show(at int) {
	a.at, a.cursor, a.text, a.err = at, 0, "", nil
	if q := a.question(); q != nil && len(q.Choices) == 0 && len(a.values[at]) > 0 {
		a.text = a.values[at][0]
	}
}

// sendAnswer sends the answer, unless the task changed since the person read it.
func (m model) sendAnswer() (tea.Model, tea.Cmd) {
	a := *m.answer
	a.sending, a.err = true, nil
	m.answer = &a
	body := response{ID: string(a.task.ID), Approved: a.approved, Answers: a.values, Reason: strings.TrimSpace(a.text)}
	if a.isQuestion() {
		body.Reason = ""
	}
	return m, func() tea.Msg {
		out := answered{answer: &a, task: a.task}
		now, err := m.inbox.tasks(m.ctx)
		if err != nil {
			out.err = unsentError{err}
			return out
		}
		if t := a.task.in(now.Tasks); t != nil {
			out.task = *t
		}
		if out.changed = !same(&out.task, &a.task); !out.changed {
			out.decision, out.err = m.inbox.respond(m.ctx, body)
		}
		return out
	}
}

// in is the task of tasks with t's ID, or nil. When it isn't there, the inbox knows why.
func (t *task) in(tasks []task) *task {
	for i := range tasks {
		if tasks[i].ID == t.ID {
			return &tasks[i]
		}
	}
	return nil
}

// taskChanged ends the answer. The screen stays until Esc.
func (m *model) taskChanged() {
	a := *m.answer
	a.changed, a.sending, a.err, a.hint = true, false, nil, ""
	m.answer, m.scroll = &a, 0
}

func (m model) wasAnswered(msg answered) (tea.Model, tea.Cmd) {
	if m.answer != msg.answer {
		return m, nil
	}
	switch {
	case msg.changed:
		m.taskChanged()
	case msg.err != nil:
		a := *m.answer
		a.sending, a.err = false, msg.err
		a.maybe = a.maybe || mayHaveArrived(msg.err)
		r, refused := errors.AsType[refusal](msg.err)
		a.over = refused && r.status == http.StatusConflict
		m.answer, m.scroll = &a, 0
	default:
		a := m.answer
		m.done[a.task.ID] = msg.task
		did := text("Rejected: ")
		if a.isQuestion() {
			did = "Answered: "
		} else if msg.decision.Approved {
			did = "Approved: "
		}
		m.stopAnswering(did + a.task.Title)
	}
	return m.refresh()
}

func (a *answer) footer() string {
	hint := " "
	if a.hint != "" {
		hint = " " + a.hint + "   "
	}
	send := "reject"
	if a.approved {
		send = "approve"
	}
	switch q := a.question(); {
	case a.sending:
		return " Sending…"
	case a.over && a.task.run() != "":
		return " enter open the run   esc back"
	case a.over || a.changed:
		return " esc back"
	case a.maybe:
		return " enter send the same answer again   esc back"
	case q != nil && len(q.Choices) > 0:
		return hint + "enter next   space or a number picks   esc back   ↑↓ move"
	case q != nil:
		return hint + "enter next   esc back   ctrl+u clear"
	case a.isQuestion():
		return hint + "enter send these answers   esc back"
	}
	return hint + "yes and enter " + send + "   tab reason   esc back   ctrl+u clear"
}

// draw shows the step that the person is at, in height lines.
func (a *answer) draw(p *page, height int) {
	switch q := a.question(); {
	case a.changed:
		p.titled(0, "The task changed: ", text(oneLine(a.task.Title)))
		p.gap()
		if a.maybe {
			p.add(0, "Your answer to it as it was before may have counted.")
		} else {
			p.add(0, "Nothing was sent.")
		}
		p.add(0, "Press Esc and read it again.")
	case q != nil:
		p.titled(0, fmt.Sprintf("Question %d of %d for: ", a.at+1, len(a.task.Questions)), text(oneLine(a.task.Title)))
		p.gap()
		p.quote(0, q.Question)
		if q.Multiple {
			p.add(0, "(more than one may apply)")
		}
		p.gap()
		if len(q.Choices) == 0 {
			p.add(0, "> "+a.text+"_")
			p.keep(height, len(p.lines)-1)
			return
		}
		var at int
		for i, c := range q.Choices {
			cursor, mark := " ", "[ ]"
			if slices.Contains(a.values[a.at], c.raw) {
				mark = "[x]"
			}
			if i == a.cursor {
				cursor = ">"
			}
			p.titled(0, fmt.Sprintf("%s %s %d. ", cursor, mark, i+1), c.shown)
			if i == a.cursor {
				at = len(p.lines) - 1
			}
		}
		p.keep(height, at)
	case a.isQuestion():
		a.drawError(p)
		p.titled(0, "Send these answers for: ", text(oneLine(a.task.Title)))
		for i, q := range a.task.Questions {
			p.gap()
			p.quote(0, q.Question)
			for _, v := range a.values[i] {
				p.titled(2, "- ", visible(v))
			}
		}
	default:
		verb := "reject"
		if a.approved {
			verb = "approve"
		}
		p.titled(0, strings.ToUpper(verb[:1])+verb[1:]+": ", text(oneLine(a.task.Title)))
		p.add(0, a.task.where())
		a.task.drawDeadline(p)
		for _, c := range a.task.Tools {
			p.titled(0, "Tool: ", text(oneLine(c.Name)))
		}
		p.gap()
		yes, reason := a.yes+"_", a.text
		if a.reasoning {
			yes, reason = a.yes, a.text+"_"
		}
		p.add(0, "Type yes to "+verb+": "+yes)
		p.add(0, "Reason, optional: "+reason)
		a.drawError(p)
		p.keep(height, len(p.lines)-1)
	}
}

func (a *answer) drawError(p *page) {
	if a.err == nil && !a.maybe {
		return
	}
	p.gap()
	if a.err != nil {
		label := "Not counted: "
		if a.maybe {
			label = "Not confirmed: "
		}
		p.add(0, label+oneLine(clean(a.err.Error())))
	}
	switch {
	case a.over && a.maybe:
		p.add(0, "An earlier try of yours may have counted. The task takes no more answers. The run shows what happened.")
	case a.over:
		p.add(0, "The task takes no more answers. The run shows what happened.")
	case a.maybe:
		p.add(0, "Your answer may have counted already. Press Enter to send it again. It counts once.")
	}
	p.gap()
}

// keep cuts the page to height lines that include line at, and says how many it cut.
func (p *page) keep(height, at int) {
	n := len(p.lines)
	from := max(min(at+2, n)-height, 0) // The line after at has room for a hint.
	to := min(from+height, n)
	p.lines = p.lines[from:to]
	if height <= 2 {
		return
	}
	hint := func(cut int, where string) string {
		return ansi.Truncate(fmt.Sprintf(" … %d more lines %s. Esc shows the whole task.", cut, where), p.width, "…")
	}
	if to < n {
		p.lines[height-1] = hint(n-to+1, "below")
	}
	if from > 0 {
		p.lines[0] = hint(from+1, "above")
	}
}

// layOut shows a tool's arguments as the inbox page does, like YAML. Each line of a string with several
// starts with ">", so that none looks like an argument of its own.
func layOut(args json.RawMessage) text {
	d := json.NewDecoder(bytes.NewReader(args))
	d.UseNumber()
	var v any
	if d.Decode(&v) != nil {
		return visible(string(args))
	}
	return visible(strings.TrimLeft(yamlish(v, ""), " \n"))
}

func yamlish(v any, pad string) string {
	var out strings.Builder
	switch v := v.(type) {
	case []any:
		if len(v) == 0 {
			return " []"
		}
		for _, x := range v {
			out.WriteString("\n" + pad + "- " + strings.TrimLeft(yamlish(x, pad+"  "), " \n"))
		}
		return out.String()
	case map[string]any:
		if len(v) == 0 {
			return " {}"
		}
		for _, k := range slices.Sorted(maps.Keys(v)) {
			out.WriteString("\n" + pad + strconv.Quote(k) + ":" + yamlish(v[k], pad+"  "))
		}
		return out.String()
	case string:
		if lines := plain(v); strings.Contains(lines, "\n") {
			return " |\n" + pad + "> " + strings.ReplaceAll(lines, "\n", "\n"+pad+"> ")
		}
	}
	e := json.NewEncoder(&out)
	e.SetEscapeHTML(false)
	_ = e.Encode(v)
	return " " + strings.TrimSpace(out.String())
}
