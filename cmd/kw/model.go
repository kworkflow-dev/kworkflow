package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
)

// api is what the screens need of an inboxClient.
type api interface {
	tasks(ctx context.Context) (taskList, error)
	runs(ctx context.Context) (runList, error)
	run(ctx context.Context, id text) (runDetail, error)
	send(ctx context.Context, id text, key, message string) (sent, error)
	respond(ctx context.Context, body response) (decision, error)
}

type tab int

const (
	tabTasks tab = iota
	tabRuns
)

// draft is a message that someone writes to a run.
type draft struct {
	run     text
	title   text
	closes  text // the agent that gets the message instead of a decision, once the draft says so
	text    string
	sending bool
	err     error
	// maybe is set once a try wasn't confirmed, until one is. The run may have the message whatever a later
	// try answers (TestARetryKeepsItsKey).
	maybe bool
	sent  string // what the inbox said about the message before this one
}

// message is what was sent to a run.
type message struct {
	run  text
	text string
}

type model struct {
	inbox    api
	ctx      context.Context
	interval time.Duration

	width, height int

	tab      tab
	user     text
	tasks    []task
	runs     []run
	cut      bool
	selected [2]text // the ID on each tab
	opened   text    // the run that the lower pane shows on the runs tab
	detail   *runDetail
	runErr   error // why the inbox didn't return the open run
	scroll   int

	loaded   bool
	fetching bool
	asked    int // counts the fetches, so that a tick from before the last one starts none
	err      error
	since    time.Time // when the inbox last answered
	notice   text
	draft    *draft
	answer   *answer
	seen     seen
	read     map[text]task // the tasks of which every line was on the screen, as they were then
	done     map[text]task // the tasks that this person answered and the inbox still lists
	// unconfirmed has the key of each message that may have arrived without an answer. The inbox delivers a
	// key once, so the same message again must have the same key (TestARetryKeepsItsKey).
	unconfirmed map[message]string
}

type fetched struct {
	tasks  taskList
	runs   runList
	opened text
	detail *runDetail
	runErr error
	at     time.Time
	err    error
}

type opened struct {
	id     text
	detail runDetail
	err    error
}

type delivered struct {
	draft *draft
	key   string
	sent  sent
	err   error
	// closes is set when the message wasn't sent, because it would close what the draft doesn't name.
	closes text
}

type tick int

func newModel(ctx context.Context, in api, interval time.Duration) model {
	return model{ctx: ctx, inbox: in, interval: interval, width: 80, height: 24, fetching: true, unconfirmed: map[message]string{}, read: map[text]task{}, done: map[text]task{}}
}

func (m model) Init() tea.Cmd { return m.fetch() }

// fetch reads both lists and the open run.
func (m model) fetch() tea.Cmd {
	id := m.opened
	return func() tea.Msg {
		out := fetched{opened: id, at: time.Now()}
		if out.tasks, out.err = m.inbox.tasks(m.ctx); out.err != nil {
			return out
		}
		if out.runs, out.err = m.inbox.runs(m.ctx); out.err != nil || id == "" {
			return out
		}
		d, err := m.inbox.run(m.ctx, id)
		if out.runErr = err; err == nil {
			out.detail = &d
		}
		return out
	}
}

func (m model) refresh() (model, tea.Cmd) {
	if m.fetching {
		return m, nil
	}
	m.fetching = true
	return m, m.fetch()
}

func (m model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	next, cmd := m.update(msg)
	m = next.(model)
	m.markRead()
	return m, cmd
}

func (m model) update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		if msg.Width != m.width {
			m.scroll = 0 // Lines wrap elsewhere now.
		}
		m.width, m.height = msg.Width, msg.Height
	case fetched:
		return m.took(msg)
	case tick:
		if int(msg) == m.asked {
			return m.refresh()
		}
	case opened:
		if msg.id != m.opened {
			break
		}
		if m.runErr = msg.err; msg.err == nil {
			m.detail = &msg.detail
		}
	case delivered:
		return m.wasDelivered(msg)
	case answered:
		return m.wasAnswered(msg)
	case tea.PasteMsg:
		pasted := strings.ReplaceAll(string(clean(strings.ReplaceAll(plain(msg.Content), "\r", "\n"))), "\n", " ")
		switch {
		case m.draft != nil && !m.draft.sending:
			m.write(m.draft.text + pasted)
		case m.answer != nil && m.answer.takesText():
			a := *m.answer
			a.text, a.hint = a.text+pasted, ""
			m.answer = &a
		}
	case tea.KeyPressMsg:
		if msg.String() == "ctrl+c" {
			return m, tea.Quit
		}
		if m.draft != nil {
			return m.typed(msg)
		}
		if m.answer != nil {
			return m.answering(msg)
		}
		return m.pressed(msg.String())
	case tea.MouseClickMsg:
		if m.draft == nil && m.answer == nil {
			return m.clicked(msg.X, msg.Y)
		}
	case tea.MouseWheelMsg:
		switch msg.Button {
		case tea.MouseWheelUp:
			m.scrollBy(-3)
		case tea.MouseWheelDown:
			m.scrollBy(3)
		}
	}
	return m, nil
}

func (m model) took(f fetched) (tea.Model, tea.Cmd) {
	m.fetching = false
	m.asked++
	asked := m.asked
	next := tea.Tick(m.interval, func(time.Time) tea.Msg { return tick(asked) })
	m.err = f.err
	if f.err != nil {
		return m, next
	}
	var before *task
	if t := m.task(); t != nil {
		shown := *t
		before = &shown
	}
	m.loaded, m.since = true, f.at
	m.user, m.tasks, m.runs, m.cut = f.tasks.User.User, f.tasks.Tasks, f.runs.Runs, f.runs.Truncated
	if f.opened == m.opened {
		if f.detail != nil {
			m.detail = f.detail
		}
		m.runErr = f.runErr
	}
	for t := range m.selected {
		// A selection that is gone stays. Moving it could send a message to another run
		// (TestATaskThatIsGoneTakesNoMessage).
		if ids := m.ids(tab(t)); len(ids) == 0 {
			m.selected[t] = ""
		} else if m.selected[t] == "" {
			m.selected[t] = ids[0]
		}
	}
	maps.DeleteFunc(m.done, func(id text, _ task) bool { return !slices.Contains(m.ids(tabTasks), id) })
	switch a := m.answer; {
	case a != nil && !a.sending && !a.over:
		if t := a.task.in(m.tasks); t != nil && !same(t, &a.task) {
			m.taskChanged()
		}
	case a == nil && m.tab == tabTasks && !same(before, m.task()):
		m.scroll = 0
	}
	return m, next
}

func (m model) ids(t tab) []text {
	var ids []text
	if t == tabTasks {
		for i := range m.tasks {
			ids = append(ids, m.tasks[i].ID)
		}
		return ids
	}
	for _, r := range m.runs {
		ids = append(ids, r.ID)
	}
	return ids
}

func (m model) index() int { return slices.Index(m.ids(m.tab), m.selected[m.tab]) }

func (m model) task() *task {
	if i := m.index(); m.tab == tabTasks && i >= 0 {
		return &m.tasks[i]
	}
	return nil
}

// run is the ID of the run that a task belongs to, or "" for a task of a conversation. A task's ID is
// its run's, which has four parts, and then the step's (TestATaskKnowsItsRun).
func (t *task) run() text {
	parts := strings.SplitN(string(t.ID), "/", 5)
	if len(parts) < 5 || parts[0] != "run" {
		return ""
	}
	return text(strings.Join(parts[:4], "/"))
}

func (m model) pressed(key string) (tea.Model, tea.Cmd) {
	m.notice = ""
	switch key {
	case "q":
		return m, tea.Quit
	case "tab", "left", "right":
		m.show(1 - m.tab)
	case "1":
		m.show(tabTasks)
	case "2":
		m.show(tabRuns)
	case "down", "j":
		m.move(1)
	case "up", "k":
		m.move(-1)
	case "pgdown", "space":
		m.scrollBy(m.page())
	case "pgup", "b":
		m.scrollBy(-m.page())
	case "enter":
		return m.open()
	case "esc":
		m.closeRun()
	case "r":
		return m.refresh()
	case "m":
		m.compose()
	case "a":
		m.decide(true)
	case "x":
		m.decide(false)
	}
	return m, nil
}

func (m *model) show(t tab) {
	if t != m.tab {
		m.tab, m.scroll = t, 0
	}
}

func (m *model) closeRun() { m.opened, m.detail, m.runErr, m.scroll = "", nil, nil, 0 }

func (m *model) move(by int) {
	ids := m.ids(m.tab)
	if len(ids) == 0 {
		return
	}
	m.pick(ids[min(max(m.index()+by, 0), len(ids)-1)])
}

func (m *model) pick(id text) {
	if m.selected[m.tab] == id {
		return
	}
	m.selected[m.tab], m.scroll = id, 0
	if m.tab == tabRuns {
		m.closeRun()
	}
}

// open shows the selected run, or the run of the selected task.
func (m model) open() (tea.Model, tea.Cmd) {
	id := m.selected[m.tab]
	if t := m.task(); t != nil {
		if id = t.run(); id == "" {
			m.notice = "This task belongs to a conversation, not to a run."
			return m, nil
		}
		return m.openRun(id)
	}
	if id == m.opened || m.tab == tabTasks || m.index() < 0 && m.selected[tabRuns] != id {
		return m, nil
	}
	return m.openRun(id)
}

func (m model) openRun(id text) (tea.Model, tea.Cmd) {
	m.show(tabRuns)
	m.pick(id)
	if id == m.opened {
		return m, nil
	}
	m.closeRun()
	m.opened = id
	return m, func() tea.Msg {
		d, err := m.inbox.run(m.ctx, id)
		return opened{id: id, detail: d, err: err}
	}
}

func (m model) clicked(x, y int) (tea.Model, tea.Cmd) {
	m.notice = ""
	l := m.layout()
	switch row := y - listTop; {
	case y == 0:
		if t, ok := m.tabAt(x); ok {
			m.show(t)
		}
	case row >= 0 && row < l.list:
		ids := m.ids(m.tab)
		if i := l.first + row; i < len(ids) {
			if ids[i] == m.selected[m.tab] {
				return m.open()
			}
			m.pick(ids[i])
		}
	}
	return m, nil
}

// page is how far a key scrolls. One line stays, so that the eye finds its place.
func (m model) page() int { return max(m.layout().detail-1, 1) }

func (m *model) scrollBy(n int) {
	m.scroll = min(max(m.scroll+n, 0), max(len(m.detailLines())-m.layout().detail, 0))
	if t := m.task(); t != nil && m.answer == nil && !m.isRead(t) {
		m.scroll = min(m.scroll, m.seen.upTo) // A gap would keep the task unread.
	}
}

// compose starts a message to the run of the selected task, or to the open run.
func (m *model) compose() {
	if m.tab == tabTasks {
		switch t := m.task(); {
		case t == nil:
			m.notice = "Select a task first."
		case t.run() == "":
			m.notice = "This task belongs to a conversation, not to a run."
		default:
			m.draft = &draft{run: t.run(), title: t.Title, closes: t.DiscussWith}
		}
		return
	}
	switch d := m.detail; {
	case d == nil:
		m.notice = "Open a run with Enter first."
	case d.Close != nil:
		m.notice = "This run has ended, so it takes no messages."
	default:
		m.draft = &draft{run: d.ID, title: d.Title, closes: d.closes()}
	}
}

// closes is the agent that gets a message sent now instead of a decision, or "" when the message closes nothing.
func (d *runDetail) closes() text {
	for _, s := range d.Steps {
		if s.Status == "running" && s.MessagesTo != "" && (s.Kind == "approval" || s.Kind == "wait_event") {
			return s.MessagesTo
		}
	}
	for i := range d.Tasks {
		if d.Tasks[i].DiscussWith != "" {
			return d.Tasks[i].DiscussWith
		}
	}
	return ""
}

// write replaces the draft's text. The draft is copied, because a send that is under way holds the old one.
func (m *model) write(s string) {
	d := *m.draft
	if d.text != s {
		d.text, d.err, d.maybe = s, nil, false
	}
	m.draft = &d
}

func (m model) typed(key tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	d := m.draft
	if d.sending {
		return m, nil
	}
	switch key.String() {
	case "esc":
		m.draft = nil
	case "enter":
		next := *d
		if strings.TrimSpace(d.text) == "" {
			next.err = unsentError{errors.New("write a message first")}
			m.draft = &next
			return m, nil
		}
		next.sending, next.err = true, nil
		m.draft = &next
		key := m.unconfirmed[message{next.run, next.text}]
		if key == "" {
			key = rand.Text()
		}
		return m, m.deliver(&next, key)
	default:
		m.write(edited(d.text, key))
	}
	return m, nil
}

// edited is s after a key.
func edited(s string, key tea.KeyPressMsg) string {
	switch key.String() {
	case "backspace":
		return dropLast(s)
	case "ctrl+u":
		return ""
	}
	return s + string(clean(key.Text))
}

// deliver sends d, unless an approval or a wait opened after the draft last said what it closes.
func (m model) deliver(d *draft, key string) tea.Cmd {
	return func() tea.Msg {
		out := delivered{draft: d, key: key}
		now, err := m.inbox.run(m.ctx, d.run)
		if err != nil {
			out.err = unsentError{err}
			return out
		}
		if closes := now.closes(); closes != "" && closes != d.closes {
			out.closes = closes
			return out
		}
		out.sent, out.err = m.inbox.send(m.ctx, d.run, key, d.text)
		return out
	}
}

// unsentError says why a try sent nothing.
type unsentError struct{ error }

// mayHaveArrived is whether the run can have the message although the try ended with err.
func mayHaveArrived(err error) bool {
	if _, unsent := errors.AsType[unsentError](err); err == nil || unsent {
		return false
	}
	r, refused := errors.AsType[refusal](err)
	return !refused || r.status >= http.StatusInternalServerError
}

func (m model) wasDelivered(msg delivered) (tea.Model, tea.Cmd) {
	if m.draft != msg.draft {
		return m, nil
	}
	what := message{m.draft.run, m.draft.text}
	if msg.err != nil || msg.closes != "" {
		if mayHaveArrived(msg.err) {
			m.unconfirmed[what] = msg.key
		}
		d := *m.draft
		d.sending, d.err, d.maybe = false, msg.err, m.unconfirmed[what] != ""
		if msg.closes != "" {
			d.closes = msg.closes
		}
		m.draft = &d
		return m, nil
	}
	delete(m.unconfirmed, what)
	// The screen stays, because what somebody types on would be keys for the lists (TestTypingOnApprovesNothing).
	next := draft{run: m.draft.run, title: m.draft.title, closes: m.draft.closes, sent: fmt.Sprintf("Sent. It is message %d to this run.", msg.sent.Number)}
	if msg.sent.Discussed {
		next.closes = ""
		next.sent += " It closed the open approval or wait."
	}
	m.draft = &next
	return m.refresh()
}

// unsettled says what may have arrived although the inbox didn't confirm it.
func (m model) unsettled() string {
	switch {
	case m.answer != nil && (m.answer.sending || m.answer.maybe):
		return fmt.Sprintf("your answer to %q may have counted. Look at the task or its run before you answer again.", oneLine(m.answer.task.Title))
	case m.draft != nil && (m.draft.sending || m.draft.maybe):
		return fmt.Sprintf("your message to run %s may have arrived.", shortID(m.draft.run))
	}
	return ""
}
