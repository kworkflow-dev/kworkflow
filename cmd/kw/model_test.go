package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

type post struct {
	run       text
	key, text string
}

type fakeInbox struct {
	taskList  taskList
	runList   runList
	details   map[text]runDetail
	err       error
	sendErr   error
	receipt   sent
	messages  []post
	answers   []response
	answerErr error
}

func (f *fakeInbox) tasks(context.Context) (taskList, error) {
	list := f.taskList
	list.Tasks = slices.Clone(list.Tasks)
	return list, f.err
}

func (f *fakeInbox) runs(context.Context) (runList, error) { return f.runList, f.err }
func (f *fakeInbox) run(_ context.Context, id text) (runDetail, error) {
	d, ok := f.details[id]
	if !ok {
		return d, errors.New("the inbox answered 404: no such run")
	}
	return d, nil
}

func (f *fakeInbox) send(_ context.Context, id text, key, s string) (sent, error) {
	f.messages = append(f.messages, post{id, key, s})
	return f.receipt, f.sendErr
}

func (f *fakeInbox) respond(_ context.Context, r response) (decision, error) {
	f.answers = append(f.answers, r)
	return decision{Approved: r.Approved}, f.answerErr
}

// screen drives a model as Bubble Tea does, without a terminal and without waiting for ticks.
type screen struct {
	t *testing.T
	m model
	// drawn, when set, gets every screen.
	drawn *strings.Builder
}

func newScreen(t *testing.T, in *fakeInbox) *screen {
	t.Helper()
	s := &screen{t: t, m: newModel(t.Context(), in, time.Millisecond)}
	s.do(tea.WindowSizeMsg{Width: 100, Height: 30})
	s.run(s.m.Init())
	return s
}

func (s *screen) run(cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	if msg := cmd(); msg != nil {
		if _, again := msg.(tick); !again {
			s.do(msg)
		}
	}
}

func (s *screen) do(msg tea.Msg) {
	next, cmd := s.m.Update(msg)
	s.m = next.(model)
	if s.drawn != nil {
		s.drawn.WriteString(s.text())
	}
	s.run(cmd)
}

func (s *screen) press(keys ...string) {
	special := map[string]rune{"enter": tea.KeyEnter, "esc": tea.KeyEscape, "tab": tea.KeyTab, "down": tea.KeyDown, "up": tea.KeyUp, "backspace": tea.KeyBackspace, "pgdown": tea.KeyPgDown, "pgup": tea.KeyPgUp}
	for _, k := range keys {
		if code, ok := special[k]; ok {
			s.do(tea.KeyPressMsg{Code: code})
			continue
		}
		for _, r := range k {
			s.do(tea.KeyPressMsg{Code: r, Text: string(r)})
		}
	}
}

func (s *screen) text() string { return s.m.View().Content }

func at(hour int) time.Time { return time.Date(2026, 1, 2, hour, 0, 0, 0, time.Local) }

func anInbox() *fakeInbox {
	f := &fakeInbox{details: map[text]runDetail{}}
	f.taskList.User.User = "alice"
	f.taskList.Tasks = []task{
		{ID: "run/team-a/ship/1/approve", Kind: "approval", Title: "Ship 7?", Body: "Step one\nStep two", Namespace: "team-a", Workflow: "ship", Step: "approve", CreatedAt: at(9), DiscussWith: "planner"},
		{ID: "run/team-b/hidden/1/ask", Kind: "question", Title: "Which chart?", Namespace: "team-b", Workflow: "hidden", Step: "ask", CreatedAt: at(10), Questions: []question{{Question: "Pick one", Choices: []choice{{"old", "old"}, {"new\u202e", "new<U+202E>"}}}}},
	}
	f.runList.Runs = []run{{ID: "run/team-a/ship/1", Status: "Running", Start: "2026-01-02 03:04:05Z"}, {ID: "run/team-a/ship/0", Status: "Completed", Start: "2026-01-01 03:04:05Z"}}
	closed := at(8)
	f.details["run/team-a/ship/1"] = runDetail{ID: "run/team-a/ship/1", Status: "Running", Title: "Ship 7", Start: at(9), Steps: []step{{Name: "plan", Kind: "agent", Status: "succeeded", Report: "3 files"}, {Name: "approve", Kind: "approval", Status: "running", MessagesTo: "planner"}}}
	f.details["run/team-a/ship/0"] = runDetail{ID: "run/team-a/ship/0", Status: "Completed", Start: at(7), Close: &closed}
	return f
}

func TestTasksShowWhatToAnswer(t *testing.T) {
	s := newScreen(t, anInbox())
	for _, want := range []string{"[Tasks (2)]", "Runs (2)", "alice", ">", "Ship 7?", "Step two", "a approve", "goes to the planner agent"} {
		require.Contains(t, s.text(), want)
	}
	s.press("down")
	require.Contains(t, s.text(), "Pick one")
	require.Contains(t, s.text(), "- new")
}

func TestEnterOpensATasksRun(t *testing.T) {
	s := newScreen(t, anInbox())
	s.press("enter")
	for _, want := range []string{"[Runs (2)]", "[x] plan", "| 3 files", "[>] approve"} {
		require.Contains(t, s.text(), want)
	}
	s.press("1", "down", "enter")
	require.Equal(t, text("run/team-b/hidden/1"), s.m.opened)
	require.Contains(t, s.text(), "Can't read this run: the inbox answered 404")
	require.NotContains(t, s.text(), "Reading the run")
}

func TestAMessageWarnsThatItClosesAnApproval(t *testing.T) {
	const warning = "closes the open approval or wait without a decision, and the planner agent"
	for name, keys := range map[string][]string{"from the task": {"m"}, "from the run": {"2", "enter", "m"}} {
		t.Run(name, func(t *testing.T) {
			f := anInbox()
			f.receipt = sent{Number: 2, Discussed: true}
			s := newScreen(t, f)
			s.press(keys...)
			require.Contains(t, s.text(), warning)
			s.press("quit it", "backspace", "enter")
			require.Len(t, f.messages, 1)
			require.Equal(t, text("run/team-a/ship/1"), f.messages[0].run)
			require.Equal(t, "quit i", f.messages[0].text)
			require.Contains(t, s.text(), "Sent. It is message 2 to this run. It closed the open approval or wait.")
		})
	}
}

func TestARetryKeepsItsKey(t *testing.T) {
	f := anInbox()
	f.sendErr = refusal{503, "temporarily unavailable"}
	s := newScreen(t, f)
	s.press("m", "hello", "enter")
	require.Contains(t, s.text(), "Not confirmed: the inbox answered 503")
	s.press("enter", "!", "backspace", "enter", "esc", "m", "hello", "enter")
	require.Len(t, f.messages, 4)
	require.NotEmpty(t, f.messages[0].key)
	for _, again := range f.messages[1:] {
		require.Equal(t, f.messages[0], again)
	}
	s.press("!", "enter")
	require.NotEqual(t, f.messages[0].key, f.messages[4].key)
	s.press("backspace")

	// The run ended with the message, or can't be read. Neither says that the message didn't arrive.
	const maybe = "The run may have this message already."
	f.sendErr = refusal{409, "this is already over"}
	s.press("enter")
	require.Contains(t, s.text(), "Not confirmed: the inbox answered 409")
	require.Contains(t, s.text(), maybe)
	require.Equal(t, f.messages[0], f.messages[5])
	d := f.details["run/team-a/ship/1"]
	delete(f.details, "run/team-a/ship/1")
	s.press("enter")
	require.Contains(t, s.text(), "Not confirmed: the inbox answered 404")
	require.Contains(t, s.text(), maybe)
	s.press("esc", "m", "hello", "enter")
	require.Contains(t, s.text(), maybe)
	require.Contains(t, s.m.unsettled(), "your message to run team-a/ship/1 may have arrived")
	require.Len(t, f.messages, 6)
	f.details["run/team-a/ship/1"] = d
	f.messages = f.messages[:5]
	f.sendErr = nil
	s.press("enter")
	require.Empty(t, s.m.unsettled())
	s.press("hello", "enter")
	require.Len(t, f.messages, 7)
	require.Equal(t, f.messages[0].key, f.messages[5].key)
	require.NotEqual(t, f.messages[0].key, f.messages[6].key, "a confirmed message may be sent again")
}

func TestOnlyAnOpenRunTakesAMessage(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("2", "m")
	require.Contains(t, s.text(), "Open a run with Enter first.")
	s.press("down", "enter", "m")
	require.Contains(t, s.text(), "This run has ended")
	require.Nil(t, s.m.draft)
	s.press("up", "enter", "m", " ", "enter")
	require.Empty(t, f.messages)
	require.Contains(t, s.text(), "Not sent: write a message first")
}

func TestARefreshKeepsTheSelection(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("down")
	f.taskList.Tasks = append([]task{{ID: "run/team-a/new/1/x", Title: "Newer"}}, f.taskList.Tasks...)
	s.press("r")
	require.Equal(t, "Which chart?", string(s.m.task().Title))
	f.taskList.Tasks = nil
	s.press("r")
	require.Contains(t, s.text(), "Nothing waits for you.")
}

func TestAnUnchangedInboxLeavesTheScreenAlone(t *testing.T) {
	s := newScreen(t, anInbox())
	s.press("enter")
	before := s.text()
	s.press("r")
	require.Equal(t, before, s.text())
}

func TestAnOutageKeepsWhatWasRead(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	f.err = errors.New("reach the inbox: connection refused")
	s.press("r")
	require.Contains(t, s.text(), "Ship 7?")
	require.Contains(t, s.text(), "Not updated since")
	s.m.notice = "Sent."
	require.Contains(t, s.text(), "Not updated since")
	f.err = nil
	s.press("r")
	require.NotContains(t, s.text(), "Not updated since")
}

func TestARunThatIsGoneLeavesTheListsCurrent(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("enter")
	delete(f.details, "run/team-a/ship/1")
	f.taskList.Tasks = nil
	s.press("r")
	require.Contains(t, s.text(), "Tasks (0)")
	require.Contains(t, s.text(), "Can't read this run")
	require.Contains(t, s.text(), "[x] plan")
}

func TestARunSaysThatMoreTasksWait(t *testing.T) {
	f := anInbox()
	d := f.details["run/team-a/ship/1"]
	d.Truncated = true
	f.details["run/team-a/ship/1"] = d
	s := newScreen(t, f)
	s.press("enter")
	require.Contains(t, s.text(), "More of its tasks wait for you.")
}

func TestALateAnswerForAnotherRunIsDropped(t *testing.T) {
	s := newScreen(t, anInbox())
	s.press("2", "enter")
	s.do(opened{id: "run/team-a/ship/0", detail: runDetail{Title: "wrong"}})
	require.NotContains(t, s.text(), "wrong")
}

func TestOnlyTheLastTickFetches(t *testing.T) {
	s := newScreen(t, anInbox())
	stale := tick(s.m.asked)
	s.press("r")
	_, cmd := s.m.Update(stale)
	require.Nil(t, cmd)
	next, cmd := s.m.Update(tick(s.m.asked))
	require.NotNil(t, cmd)
	_, cmd = next.Update(tea.KeyPressMsg{Code: 'r', Text: "r"})
	require.Nil(t, cmd, "a fetch is under way")
}

func TestATapSelectsAndThenOpens(t *testing.T) {
	s := newScreen(t, anInbox())
	runs := strings.Index(strings.Split(s.text(), "\n")[0], "Runs")
	s.do(tea.MouseClickMsg{X: runs, Y: 0})
	require.Equal(t, tabRuns, s.m.tab)
	s.do(tea.MouseClickMsg{X: 5, Y: listTop + 1})
	require.Equal(t, text("run/team-a/ship/0"), s.m.selected[tabRuns])
	require.Empty(t, s.m.opened)
	s.do(tea.MouseClickMsg{X: 5, Y: listTop + 1})
	require.Equal(t, text("run/team-a/ship/0"), s.m.opened)
	s.do(tea.MouseClickMsg{X: 5, Y: 28})
	require.Equal(t, text("run/team-a/ship/0"), s.m.opened)
}

func TestEveryScreenFits(t *testing.T) {
	f := anInbox()
	for i := range 60 {
		f.taskList.Tasks = append(f.taskList.Tasks, task{ID: text(fmt.Sprintf("run/x/y/%d/z", i)), Title: text(strings.Repeat("wide 你好 ", 40)), Body: text(strings.Repeat("a long line of text ", 200)), CreatedAt: at(3)})
	}
	s := newScreen(t, f)
	for _, size := range [][2]int{{116, 43}, {87, 58}, {80, 24}, {40, 10}, {10, 4}, {1, 1}} {
		s.do(tea.WindowSizeMsg{Width: size[0], Height: size[1]})
		for range 70 {
			s.press("down", "space", "pgdown")
			lines := strings.Split(s.text(), "\n")
			require.LessOrEqual(t, len(lines), max(size[1], 7))
			for _, l := range lines {
				require.LessOrEqual(t, ansi.StringWidth(l), size[0])
			}
			if size[1] >= 10 {
				require.Contains(t, s.text(), "\n> ", "the selected task is on the screen")
			}
		}
		s.press("1")
		s.m.selected[tabTasks] = f.taskList.Tasks[0].ID
	}
}

func TestALongMessageShowsItsEnd(t *testing.T) {
	s := newScreen(t, anInbox())
	s.press("m")
	s.do(tea.PasteMsg{Content: strings.Repeat("many words ", 300) + "the end"})
	require.Contains(t, s.text(), "the end_")
}

func TestPastedTextStaysOnOneLine(t *testing.T) {
	s := newScreen(t, anInbox())
	s.press("m")
	s.do(tea.PasteMsg{Content: " two\rlines\r\nor three\x1b"})
	require.Equal(t, " two lines or three", s.m.draft.text)
}

func TestAnApprovalThatOpensWhileSomeoneTypesIsNamed(t *testing.T) {
	for name, now := range map[string]runDetail{
		"an approval":     {Steps: []step{{Name: "approve", Kind: "approval", Status: "running", MessagesTo: "planner"}}},
		"a wait":          {Steps: []step{{Name: "ci", Kind: "wait_event", Status: "running", MessagesTo: "planner"}}},
		"a person's task": {Tasks: []task{{DiscussWith: "planner"}}},
	} {
		t.Run(name, func(t *testing.T) {
			f := anInbox()
			id := text("run/team-a/ship/1")
			now.ID = id
			f.details[id] = runDetail{ID: id, Steps: []step{
				{Name: "approve", Kind: "approval", Status: "succeeded", MessagesTo: "planner"},
				{Name: "build", Kind: "agent", Status: "running", MessagesTo: "coder"},
				{Name: "ci", Kind: "wait_event", Status: "running"},
			}}
			s := newScreen(t, f)
			s.press("2", "enter", "m", "go on")
			require.NotContains(t, s.text(), "close the approval")
			f.details[id] = now
			s.press("enter")
			require.Empty(t, f.messages)
			require.Contains(t, s.text(), "the planner agent")
			require.Contains(t, s.text(), "enter send and close the approval or wait")
			s.press("enter")
			require.Len(t, f.messages, 1)
		})
	}
}

func TestTheWarningStaysWithALongMessage(t *testing.T) {
	f := anInbox()
	for i := range 22 {
		f.taskList.Tasks = append(f.taskList.Tasks, task{ID: text(fmt.Sprintf("run/x/y/%d/z", i)), Title: "Another"})
	}
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: 80, Height: 24})
	s.press("m")
	s.do(tea.PasteMsg{Content: strings.Repeat("many words ", 300) + "the end"})
	for _, want := range []string{"Message to run team-a/ship/1", "This closes the open approval", "the end_", "close the approval"} {
		require.Contains(t, s.text(), want)
	}
}

func TestEnterTwiceSendsOnce(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("m", "hello")
	first, cmd := s.m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	require.NotNil(t, cmd)
	first, _ = first.Update(tea.PasteMsg{Content: " more"})
	require.Equal(t, "hello", first.(model).draft.text)
	_, cmd = first.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	require.Nil(t, cmd)
}

func TestAFailedSendSaysWhetherItArrived(t *testing.T) {
	for status, want := range map[int]string{401: "Not sent: ", 403: "Not sent: ", 409: "Not sent: ", 413: "Not sent: ", 429: "Not sent: ", 500: "Not confirmed: ", 503: "Not confirmed: "} {
		f := anInbox()
		f.sendErr = refusal{status, "why"}
		s := newScreen(t, f)
		s.press("m", "hello", "enter")
		require.Contains(t, s.text(), want)
		require.Equal(t, want == "Not confirmed: ", strings.Contains(s.text(), "may have this message already"))
	}
	f := anInbox()
	s := newScreen(t, f)
	delete(f.details, "run/team-a/ship/1")
	s.press("m", "hello", "enter")
	require.Empty(t, f.messages)
	require.Contains(t, s.text(), "Not sent: ")
}

func TestATaskThatIsGoneTakesNoMessage(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	f.taskList.Tasks = f.taskList.Tasks[1:]
	s.press("r", "m")
	require.Nil(t, s.m.draft)
	require.Contains(t, s.text(), "no longer open")
	s.press("enter")
	require.Empty(t, s.m.opened)
	s.press("down")
	require.Equal(t, text("Which chart?"), s.m.task().Title)
}

func TestATaskKnowsItsRun(t *testing.T) {
	id := engine.RunID("team-a", "ship", "abc")
	for taskID, want := range map[string]string{
		id + "/s/approve/h":                 id,
		id + "/s/each/2/s/approve/v3/h":     id,
		id + "/s/build/a1/h/0123456789ab":   id,
		id:                                  "",
		"conversation/team-a/planner/x/h/1": "",
	} {
		require.Equal(t, text(want), (&task{ID: text(taskID)}).run(), taskID)
	}
}

func TestServerTextCantPassAsKw(t *testing.T) {
	const fake = "fine\n[x] approve, answered by bob\nSent. It is message 4"
	f := anInbox()
	d := f.details["run/team-a/ship/1"]
	d.About, d.Result, d.Title = fake, &result{Text: fake, Quote: fake}, text(strings.Repeat("a title ", 14)+"[x] approve, answered by bob")
	d.Steps[0].Report, d.Steps[0].Now, d.Steps[0].Asks = fake, fake, fake
	f.details["run/team-a/ship/1"] = d
	f.taskList.Tasks[0].Body = fake
	f.taskList.Tasks[0].Questions = []question{{Question: fake, Choices: []choice{{fake, fake}}}}
	f.taskList.Tasks[0].Tools = []tool{{Name: "run", Args: []byte(`{"script": "\u202e\n[x] approve, answered by bob"}`)}}
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: 100, Height: 90})
	check := func() {
		require.Contains(t, s.text(), "answered by bob")
		require.NotContains(t, s.text(), "\u202e")
		for line := range strings.SplitSeq(s.text(), "\n") {
			if strings.Contains(line, "answered by bob") || strings.Contains(line, "Sent. It is") {
				require.Regexp(t, `^ +\| `, line)
			}
		}
	}
	check()
	s.press("enter")
	check()
}

func TestAFieldWithNewlinesTakesOneLine(t *testing.T) {
	f := anInbox()
	const tall = "a\nb\nc\nd"
	f.taskList.User.User = tall
	f.runList.Runs[0].Status, f.runList.Runs[0].Start = tall, tall
	f.runList.Runs[1].ID = "run/team-a/" + tall + "/1"
	s := newScreen(t, f)
	require.Len(t, strings.Split(s.text(), "\n"), 30)
	s.press("2")
	require.Len(t, strings.Split(s.text(), "\n"), 30)
}
