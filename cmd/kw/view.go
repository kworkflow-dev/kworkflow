package main

import (
	"fmt"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/rivo/uniseg"
)

const (
	listTop = 2 // the tabs and a rule
	chrome  = 5 // the tabs, three rules and the last line
	minList = 3
)

// layout is how many lines the list and the lower pane have, and the first item that the list shows.
type layout struct{ list, detail, first int }

func (m model) layout() layout {
	room := max(m.height-chrome, 2)
	n := len(m.ids(m.tab))
	list := min(max(n, 1), max(room/3, min(minList, room-1)))
	l := layout{list: list, detail: room - list}
	l.first = min(max(m.index()-list/2, 0), max(n-list, 0))
	return l
}

func (m model) tabs() [2]string {
	return [2]string{fmt.Sprintf("Tasks (%d)", len(m.tasks)), fmt.Sprintf("Runs (%d)", len(m.runs))}
}

func (m model) header() string {
	var out strings.Builder
	out.WriteString(" kw ")
	for i, label := range m.tabs() {
		if tab(i) == m.tab {
			label = "[" + label + "]"
		} else {
			label = " " + label + " "
		}
		out.WriteString(" " + label)
	}
	return out.String()
}

func (m model) tabAt(x int) (tab, bool) {
	left := len(" kw ")
	for i, label := range m.tabs() {
		right := left + len(label) + 3
		if x >= left && x < right {
			return tab(i), true
		}
		left = right
	}
	return 0, false
}

func (m model) View() tea.View {
	l := m.layout()
	rule := strings.Repeat("─", max(m.width, 0))
	right := oneLine(m.user) + " "
	head := m.header()
	if gap := m.width - ansi.StringWidth(head) - ansi.StringWidth(right); gap > 0 {
		head += strings.Repeat(" ", gap) + right
	}
	lines := append([]string{head, rule}, fill(m.listLines(l), l.list)...)
	lines = append(lines, rule)
	below := m.detailLines()
	last := max(len(below)-l.detail, 0)
	from := min(m.scroll, last)
	if m.draft != nil {
		from = 0
	}
	lines = append(lines, fill(below[from:], l.detail)...)
	if m.draft == nil && from < last {
		more := fmt.Sprintf("── %d more lines below, space shows them ", last-from)
		rule = more + strings.Repeat("─", max(m.width-ansi.StringWidth(more), 0))
	}
	lines = append(lines, rule, m.footer())
	for i := range lines {
		lines[i] = ansi.Truncate(lines[i], m.width, "…")
	}
	v := tea.NewView(strings.Join(lines, "\n"))
	v.AltScreen = true
	v.MouseMode = tea.MouseModeCellMotion
	return v
}

// fill is exactly n lines.
func fill(lines []string, n int) []string {
	lines = slices.Clone(lines[:min(len(lines), n)])
	return append(lines, make([]string, n-len(lines))...)
}

func (m model) footer() string {
	switch {
	case m.draft != nil && m.draft.sending:
		return " Sending…"
	case m.draft != nil && m.draft.closes != "":
		return " enter send and close the approval or wait   esc leave   ctrl+u clear"
	case m.draft != nil:
		return " enter send   esc leave   ctrl+u clear"
	case m.answer != nil:
		return m.answer.footer()
	case m.err != nil && m.loaded:
		return fmt.Sprintf(" Not updated since %s. %s", clock(m.since), oneLine(m.notice+" "+clean(m.err.Error())))
	case m.notice != "":
		return " " + oneLine(m.notice)
	}
	const keys = "m message   enter open run   q quit   ↑↓ select   tab switch   r refresh"
	switch t := m.task(); {
	case t == nil:
		return " " + keys
	case m.isDone(t):
		return " " + keys
	case t.Kind == "question":
		return " a answer   " + keys
	case !m.isRead(t):
		return " space read on, " + m.pagesLeft(t) + " left, then a approves   x reject   " + keys
	}
	return " a approve   x reject   " + keys
}

func (m model) listLines(l layout) []string {
	switch {
	case !m.loaded && m.err != nil:
		return []string{" " + oneLine(clean(m.err.Error()))}
	case !m.loaded:
		return []string{" Reading the inbox…"}
	case len(m.ids(m.tab)) == 0 && m.tab == tabTasks:
		return []string{" Nothing waits for you."}
	case len(m.ids(m.tab)) == 0:
		return []string{" No runs are open, and none ended in the last day."}
	}
	var lines []string
	for i, id := range m.ids(m.tab) {
		if i < l.first || i >= l.first+l.list {
			continue
		}
		mark := "  "
		if id == m.selected[m.tab] {
			mark = "> "
		}
		if m.tab == tabTasks {
			t := &m.tasks[i]
			what := kindName(t.Kind)
			if m.isDone(t) {
				what = "Answered"
			}
			lines = append(lines, mark+row(m.width-2, clock(t.CreatedAt), what, oneLine(t.Title)))
			continue
		}
		r := m.runs[i]
		lines = append(lines, mark+row(m.width-2, listed(r.Start), oneLine(r.Status), shortID(r.ID)))
	}
	return lines
}

func row(width int, when, what, title string) string {
	return ansi.Truncate(pad(when, 13)+pad(what, 15)+title, width, "…")
}

func pad(s string, width int) string {
	return s + strings.Repeat(" ", max(width-ansi.StringWidth(s), 1))
}

func kindName(kind text) string {
	switch kind {
	case "approval":
		return "Approve"
	case "question":
		return "Question"
	case "tool_approval":
		return "Allow a tool"
	}
	return oneLine(kind)
}

// page collects the lines of the lower pane, each at most width wide.
type page struct {
	width int
	lines []string
}

func (p *page) add(indent int, s string) {
	margin := strings.Repeat(" ", indent+1)
	for line := range strings.SplitSeq(ansi.Wrap(s, max(p.width-indent-2, 1), ""), "\n") {
		p.lines = append(p.lines, margin+line)
	}
}

// quote adds what other people or agents wrote. The bar tells it from kw's own lines
// (TestServerTextCantPassAsKw).
func (p *page) quote(indent int, s text) {
	p.titled(indent, "| ", s)
}

// titled is quote with a label on the first line.
func (p *page) titled(indent int, label string, s text) {
	margin := strings.Repeat(" ", indent+1)
	for line := range strings.SplitSeq(ansi.Wrap(string(s), max(p.width-indent-2-ansi.StringWidth(label), 1), ""), "\n") {
		p.lines = append(p.lines, margin+label+line)
		label = "| "
	}
}

// exact is quote for text whose spaces count. A line that goes on starts with "…".
func (p *page) exact(indent int, s text) {
	margin := strings.Repeat(" ", indent+1) + "| "
	for line := range strings.SplitSeq(string(s), "\n") {
		for part := range strings.SplitSeq(ansi.Hardwrap(line, max(p.width-indent-6, 1), true), "\n") {
			p.lines = append(p.lines, margin+part)
			margin = strings.TrimSuffix(margin, "… ") + "… "
		}
		margin = strings.TrimSuffix(margin, "… ")
	}
}

func (p *page) gap() {
	if n := len(p.lines); n > 0 && p.lines[n-1] != "" {
		p.lines = append(p.lines, "")
	}
}

// taskLines is what somebody reads before they approve t. The deadline isn't part of it, because it changes
// while the text stays (TestANewDeadlineMovesNothing).
func (m model) taskLines(t *task) []string {
	p := &page{width: m.width}
	t.draw(p)
	p.gap()
	if t.DiscussWith != "" {
		p.add(0, fmt.Sprintf("Not ready to decide? A message to the run goes to the %s agent, and closes this task.", oneLine(t.DiscussWith)))
	}
	return p.lines
}

func (m model) detailLines() []string {
	p := &page{width: m.width}
	switch {
	case m.draft != nil:
		m.draft.draw(p, m.layout().detail)
	case m.answer != nil:
		m.answer.draw(p, m.layout().detail)
	case m.tab == tabTasks:
		if t := m.task(); t != nil && m.isDone(t) {
			p.quote(0, text(oneLine(t.Title)))
			p.add(0, youAnswered)
		} else if t != nil {
			t.drawDeadline(p)
			p.lines = append(p.lines, m.taskLines(t)...)
		} else if m.selected[tabTasks] != "" {
			p.add(0, "The task that you selected is no longer open. Select another.")
		}
	case m.runErr != nil:
		p.add(0, "Can't read this run: "+oneLine(clean(m.runErr.Error())))
		if m.detail != nil {
			p.add(0, "This is what the inbox said before:")
			p.gap()
			m.detail.draw(p)
		}
	case m.opened != "" && m.detail == nil:
		p.add(0, "Reading the run…")
	case m.detail != nil:
		m.detail.draw(p)
	case m.index() >= 0:
		p.add(0, "Press Enter to open this run.")
	case m.selected[tabRuns] != "":
		p.add(0, "The run that you selected is no longer listed. Select another.")
	}
	if m.tab == tabRuns && m.cut && m.opened == "" && m.draft == nil && m.answer == nil {
		p.gap()
		p.add(0, "More runs exist than this list shows.")
	}
	return p.lines
}

// draw fits the draft in height lines. The run and the warning stay, and a long message shows its end.
func (d *draft) draw(p *page, height int) {
	p.add(0, "Message to run "+shortID(d.run))
	if d.title != "" {
		p.quote(0, text(oneLine(d.title)))
	}
	if d.closes != "" {
		p.add(0, fmt.Sprintf("This closes the open approval or wait without a decision, and the %s agent answers.", oneLine(d.closes)))
	}
	p.gap()
	below := &page{width: p.width}
	if d.sent != "" {
		below.add(0, d.sent)
	}
	below.add(0, "> "+d.text+"_")
	if d.err != nil {
		below.gap()
		label := "Not sent: "
		if d.maybe {
			label = "Not confirmed: "
		}
		below.add(0, label+oneLine(clean(d.err.Error())))
	}
	if d.maybe {
		below.add(0, "The run may have this message already. Press Enter to try again. The run gets it once.")
	}
	room := max(height-len(p.lines), 1)
	p.lines = append(p.lines, below.lines[max(len(below.lines)-room, 0):]...)
}

func (t *task) draw(p *page) {
	p.titled(0, kindName(t.Kind)+": ", text(oneLine(t.Title)))
	p.add(0, t.where())
	if t.Body != "" {
		p.gap()
		p.quote(0, t.Body)
	}
	for _, q := range t.Questions {
		p.gap()
		p.quote(0, q.Question)
		for _, c := range q.Choices {
			p.titled(2, "- ", c.shown)
		}
		if q.Multiple {
			p.add(2, "(more than one may apply)")
		}
	}
	for _, c := range t.Tools {
		p.gap()
		p.titled(0, "Tool: ", text(oneLine(c.Name)))
		p.exact(2, layOut(c.Args))
	}
}

func (t *task) drawDeadline(p *page) {
	if t.DeadlineAt != nil {
		p.add(0, "Answer before "+clock(*t.DeadlineAt))
	}
}

func (t *task) where() string {
	s := fmt.Sprintf("%s/%s, step %s", oneLine(t.Namespace), oneLine(t.Workflow), oneLine(t.Step))
	if t.Item != nil {
		s += fmt.Sprintf(", item %d", *t.Item)
	}
	return s
}

func (d *runDetail) draw(p *page) {
	if d.Title != "" {
		p.titled(0, "Run: ", text(oneLine(d.Title)))
	}
	p.add(0, shortID(d.ID))
	state := oneLine(d.Status) + ", started " + clock(d.Start)
	if d.Close != nil {
		state += ", ended " + clock(*d.Close)
	} else if d.Stopping {
		state += ", stopping"
	}
	p.add(0, state)
	if d.FailedStep != "" || d.FailureType != "" {
		p.add(0, strings.TrimSpace(fmt.Sprintf("Failed at step %s: %s", oneLine(d.FailedStep), oneLine(d.FailureType))))
	}
	if d.About != "" {
		p.gap()
		p.quote(0, d.About)
	}
	p.gap()
	for _, s := range d.Steps {
		s.draw(p)
	}
	p.gap()
	for i := range d.Tasks {
		p.titled(0, "Waits for you: ", text(oneLine(d.Tasks[i].Title)))
	}
	if d.Truncated {
		p.add(0, "More of its tasks wait for you.")
	}
	if d.Elsewhere {
		p.add(0, "Waits for someone else to answer.")
	}
	if n := len(d.Waiting); n > 0 {
		p.add(0, fmt.Sprintf("Messages that no agent has read yet: %d of %d", n, d.Messages))
	}
	if r := d.Result; r != nil {
		p.gap()
		p.add(0, "Result:")
		for _, s := range []text{r.Text, r.Quote} {
			if s != "" {
				p.quote(0, s)
			}
		}
		for _, l := range r.Links {
			p.quote(0, text(oneLine(l.Text)+": "+oneLine(l.URL)))
		}
	}
}

func (s *step) draw(p *page) {
	mark := map[text]string{"succeeded": "[x]", "running": "[>]", "pending": "[ ]", "skipped": "[-]"}[s.Status]
	line := oneLine(s.Name)
	if mark == "" {
		mark = "[!]"
		line += ", " + strings.ReplaceAll(oneLine(s.Status), "_", " ")
	}
	if s.Of > 0 {
		line += fmt.Sprintf(", %d of %d done", s.Done, s.Of)
		if s.Failed > 0 {
			line += fmt.Sprintf(", %d failed", s.Failed)
		}
	}
	if s.Status == "running" && s.Since != nil {
		line += ", since " + clock(*s.Since)
	}
	p.add(0, mark+" "+line)
	for _, more := range []text{s.Report, s.Now, s.Asks} {
		if more != "" {
			p.quote(4, more)
		}
	}
}

func shortID(id text) string { return strings.TrimPrefix(oneLine(id), "run/") }

// clock is a time that doesn't change while the screen stands still, unlike an age.
func clock(t time.Time) string {
	t = t.Local()
	if time.Since(t) < 12*time.Hour && time.Until(t) < 12*time.Hour {
		return t.Format("15:04")
	}
	return t.Format("Jan 2 15:04")
}

// listed is a time of the runs list.
func listed(s text) string {
	t, err := time.Parse("2006-01-02 15:04:05Z", string(s))
	if err != nil {
		return oneLine(s)
	}
	return clock(t)
}

func oneLine(s text) string { return strings.Join(strings.Fields(string(s)), " ") }

func dropLast(s string) string {
	last := 0
	for g := uniseg.NewGraphemes(s); g.Next(); {
		last, _ = g.Positions()
	}
	return s[:last]
}
