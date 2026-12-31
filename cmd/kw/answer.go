package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// answer is what a person is about to send for a task. It holds the task as it was on the screen, so a
// refresh can't change what they answer (TestARefreshDoesntChangeWhatIsAnswered).
type answer struct {
	task     task
	approved bool
	text     string // the reason, or what is typed for a question without choices
	at       int    // the question on the screen, or len(task.Questions) for the last look
	cursor   int    // the choice
	values   [][]string
	sending  bool
	err      error
	maybe    bool // an earlier try may have counted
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
	decision decision
	err      error
}

// decide starts an answer to the selected task.
func (m *model) decide(approved bool) {
	t := m.task()
	switch {
	case t == nil:
		m.notice = "Select a task first."
	case t.Kind == "question" && approved:
		m.scroll = 0
		m.answer = &answer{task: *t, values: make([][]string, len(t.Questions))}
	case t.Kind == "question":
		m.notice = "This is a question. Press a to answer it."
	case approved && !m.read[t.ID]:
		m.notice = text("Read to the end before you approve: " + pages(m.pagesLeft()) + " left. Space shows the next.")
	default:
		m.scroll = 0
		m.answer = &answer{task: *t, approved: approved}
	}
}

// markRead notes that the end of the selected task was on the screen. The keys scroll by less than a
// page, so all of it was.
func (m *model) markRead() {
	if t := m.task(); t != nil && m.loaded && m.draft == nil && m.answer == nil && m.pagesLeft() == 0 {
		m.read[t.ID] = true
	}
}

func (m model) pagesLeft() int {
	height := m.layout().detail
	hidden := len(m.detailLines()) - m.scroll - height
	step := max(height-1, 1)
	return max((hidden+step-1)/step, 0)
}

func pages(n int) string {
	if n == 1 {
		return "1 page"
	}
	return strconv.Itoa(n) + " pages"
}

func (a *answer) isQuestion() bool { return a.task.Kind == "question" }

// takesText is whether the step has a line to type on.
func (a *answer) takesText() bool {
	if q := a.question(); q != nil {
		return len(q.Choices) == 0
	}
	return !a.isQuestion()
}

// question is the one on the screen, or nil on the last look and for an approval.
func (a *answer) question() *question {
	if a.at < len(a.task.Questions) && a.isQuestion() {
		return &a.task.Questions[a.at]
	}
	return nil
}

func (m model) answering(key tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.answer.sending {
		return m, nil
	}
	a := *m.answer
	a.values = slices.Clone(a.values)
	m.answer = &a
	q := a.question()
	switch k := key.String(); {
	case k == "esc" && a.at == 0:
		m.answer = nil
	case k == "esc":
		a.show(a.at - 1)
		m.scroll = 0
	case k == "enter" && q == nil:
		return m.sendAnswer()
	case k == "enter":
		a.next()
		m.scroll = 0
	case a.isQuestion() && q == nil:
		switch k {
		case "space", "pgdown", "down":
			m.scrollBy(m.layout().detail - 1)
		case "b", "pgup", "up":
			m.scrollBy(1 - m.layout().detail)
		}
	case !a.takesText():
		a.choose(q, k)
	default:
		if s := edited(a.text, key); s != a.text {
			a.text, a.err = s, nil
		}
	}
	return m, nil
}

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
	if q := a.question(); len(q.Choices) == 0 {
		a.values[a.at] = nil
		if s := strings.TrimSpace(a.text); s != "" {
			a.values[a.at] = []string{s}
		}
	}
	if len(a.values[a.at]) > 0 {
		a.show(a.at + 1)
	}
}

func (a *answer) show(at int) {
	a.at, a.cursor, a.text, a.err = at, 0, "", nil
	if q := a.question(); q != nil && len(q.Choices) == 0 && len(a.values[at]) > 0 {
		a.text = a.values[at][0]
	}
}

func (m model) sendAnswer() (tea.Model, tea.Cmd) {
	a := *m.answer
	a.sending, a.err = true, nil
	m.answer = &a
	body := response{ID: string(a.task.ID), Approved: a.approved, Answers: a.values, Reason: strings.TrimSpace(a.text)}
	return m, func() tea.Msg {
		d, err := m.inbox.respond(m.ctx, body)
		return answered{answer: &a, decision: d, err: err}
	}
}

func (m model) wasAnswered(msg answered) (tea.Model, tea.Cmd) {
	if m.answer != msg.answer {
		return m, nil
	}
	if msg.err != nil {
		a := *m.answer
		a.sending, a.err = false, msg.err
		a.maybe = a.maybe || mayHaveArrived(msg.err)
		m.answer = &a
		return m.refresh()
	}
	m.notice = "Rejected: "
	if m.answer.isQuestion() {
		m.notice = "Answered: "
	} else if msg.decision.Approved {
		m.notice = "Approved: "
	}
	m.notice += m.answer.task.Title
	m.answer = nil
	m.scroll = 0
	return m.refresh()
}

func (a *answer) footer() string {
	send := "reject"
	if a.approved {
		send = "approve"
	}
	switch q := a.question(); {
	case a.sending:
		return " Sending…"
	case q != nil && len(q.Choices) > 0 && q.Multiple:
		return " ↑↓ move   space or a number picks, more than one may apply   enter next   esc back"
	case q != nil && len(q.Choices) > 0:
		return " ↑↓ move   space or a number picks   enter next   esc back"
	case q != nil:
		return " enter next   ctrl+u clear   esc back"
	case a.isQuestion():
		return " enter send these answers   esc back"
	}
	return " enter " + send + "   ctrl+u clear the reason   esc back"
}

// draw shows the step that the person is at, in height lines.
func (a *answer) draw(p *page, height int) {
	if a.err != nil {
		label := "Not counted: "
		if a.maybe {
			label = "Not confirmed: "
		}
		p.add(0, label+oneLine(clean(a.err.Error())))
	}
	if a.maybe {
		p.add(0, "Your answer may have counted already. Press Enter to send it again. It counts once.")
	}
	p.gap()
	switch q := a.question(); {
	case q != nil:
		p.add(0, fmt.Sprintf("Question %d of %d", a.at+1, len(a.task.Questions)))
		p.quote(0, q.Question)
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
				cursor, at = ">", len(p.lines)
			}
			p.titled(0, fmt.Sprintf("%s %s %d. ", cursor, mark, i+1), c.shown)
		}
		p.keep(height, at)
		return
	case a.isQuestion():
		p.add(0, "Send these answers?")
		for i, q := range a.task.Questions {
			p.gap()
			p.quote(0, q.Question)
			for _, v := range a.values[i] {
				p.titled(2, "- ", visible(v))
			}
		}
	default:
		if a.approved {
			p.add(0, "Approve this?")
		} else {
			p.add(0, "Reject this?")
		}
		p.quote(0, text(oneLine(a.task.Title)))
		p.add(0, a.task.where())
		for _, c := range a.task.Tools {
			p.titled(0, "Tool: ", text(oneLine(c.Name)))
		}
		p.gap()
		p.add(0, "Reason (optional): "+a.text+"_")
	}
	if !a.isQuestion() {
		p.keep(height, len(p.lines)-1)
	}
}

// keep cuts the page to height lines that include line at.
func (p *page) keep(height, at int) {
	from := min(max(at-height+1, 0), max(len(p.lines)-height, 0))
	p.lines = p.lines[from:min(from+height, len(p.lines))]
}

// layOut shows a tool's arguments as the inbox page does: like YAML, with each line of a string on its own.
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
		if strings.Contains(v, "\n") {
			return " |\n" + pad + strings.ReplaceAll(v, "\n", "\n"+pad)
		}
	}
	b, _ := json.Marshal(v)
	return " " + string(b)
}
