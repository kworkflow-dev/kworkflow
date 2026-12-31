package main

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/require"
)

func TestApproveAsksOnceMore(t *testing.T) {
	for key, want := range map[string]struct {
		asks, sent string
		approved   bool
	}{"a": {"Approve this?", "Approved: Ship 7?", true}, "x": {"Reject this?", "Rejected: Ship 7?", false}} {
		f := anInbox()
		s := newScreen(t, f)
		s.press(key)
		require.Empty(t, f.answers)
		for _, w := range []string{want.asks, "| Ship 7?", "team-a/ship, step approve"} {
			require.Contains(t, s.text(), w)
		}
		s.press(" too soon", "backspace", "enter")
		require.Equal(t, []response{{ID: "run/team-a/ship/1/approve", Approved: want.approved, Reason: "too soo"}}, f.answers)
		require.Contains(t, s.text(), want.sent)
	}
}

func TestEscSendsNoAnswer(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a", "esc", "down", "a", "1", "esc")
	require.Empty(t, f.answers)
	require.Nil(t, s.m.answer)
}

func TestALongTaskIsReadBeforeItIsApproved(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Body = text(strings.Repeat("a step of the plan\n", 60) + "and drop the database")
	s := newScreen(t, f)
	require.Contains(t, s.text(), "space read on, 2 pages left before you can approve")
	require.Contains(t, s.text(), "more lines below, space shows them")
	s.press("a")
	require.Nil(t, s.m.answer)
	require.Contains(t, s.text(), "Read to the end before you approve: 2 pages left.")
	s.press(" ")
	require.Contains(t, s.text(), "1 page left before you can approve")
	require.NotContains(t, s.text(), "drop the database")
	s.press("down", "up", "a")
	require.Nil(t, s.m.answer, "a look at another task starts over")
	s.press(" ")
	s.do(tea.WindowSizeMsg{Width: 60, Height: 30})
	s.press("a")
	require.Nil(t, s.m.answer, "a turned screen starts over")
	for range 5 {
		s.press(" ")
	}
	require.Contains(t, s.text(), "drop the database")
	require.NotContains(t, s.text(), "more lines below")
	s.press("b", "a")
	require.NotNil(t, s.m.answer)
	s.press("esc", "x")
	require.NotNil(t, s.m.answer)
}

func TestALongTaskCanBeRejectedUnread(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Body = text(strings.Repeat("a step\n", 60))
	s := newScreen(t, f)
	s.press("x", "enter")
	require.Len(t, f.answers, 1)
	require.False(t, f.answers[0].Approved)
}

func TestARefreshDoesntChangeWhatIsAnswered(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a")
	f.taskList.Tasks = f.taskList.Tasks[1:]
	s.run(s.m.fetch())
	require.Contains(t, s.text(), "| Ship 7?")
	s.press("enter")
	require.Equal(t, "run/team-a/ship/1/approve", f.answers[0].ID)
}

func TestAnswerQuestions(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[1].Questions = []question{
		{Question: "Pick one", Choices: []choice{{"old", "old"}, {"new\u202e", "new<U+202E>"}}},
		{Question: "Pick some", Choices: []choice{{"x", "x"}, {"y", "y"}, {"z", "z"}}, Multiple: true},
		{Question: "Say why"},
	}
	s := newScreen(t, f)
	s.press("down", "a", "enter")
	require.Contains(t, s.text(), "Question 1 of 3", "an answer is needed")
	s.press("1", "2", "enter", "1", "2", "2", "down", " ", "enter")
	require.Contains(t, s.text(), "Question 3 of 3")
	s.press("enter")
	require.Contains(t, s.text(), "Question 3 of 3")
	s.press("becaus")
	s.do(tea.PasteMsg{Content: "e"})
	s.press("enter", "esc")
	require.Contains(t, s.text(), "> because_")
	s.press("enter")
	require.Empty(t, f.answers)
	for _, want := range []string{"Send these answers?", "- new<U+202E>", "- x", "- z", "- because"} {
		require.Contains(t, s.text(), want)
	}
	s.press("enter")
	require.Equal(t, []response{{ID: "run/team-b/hidden/1/ask", Answers: [][]string{{"new\u202e"}, {"x", "z"}, {"because"}}}}, f.answers)
	require.Contains(t, s.text(), "Answered: Which chart?")
}

func TestAPastedKeyNameIsText(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a")
	s.do(tea.PasteMsg{Content: "enter"})
	require.Empty(t, f.answers)
	require.Equal(t, "enter", s.m.answer.text)
}

func TestTheChosenLineStaysOnTheScreen(t *testing.T) {
	f := anInbox()
	q := question{Question: "Which?"}
	for range 40 {
		q.Choices = append(q.Choices, choice{"c", "c"})
	}
	f.taskList.Tasks[1].Questions = []question{q}
	s := newScreen(t, f)
	s.press("down", "a")
	for range 40 {
		s.press("down")
	}
	require.Contains(t, s.text(), "> [ ] 40. c")
}

func TestARefusedAnswerSaysWhetherItCounted(t *testing.T) {
	f := anInbox()
	f.answerErr = refusal{409, "already decided by bob"}
	s := newScreen(t, f)
	s.press("a", "enter")
	require.Contains(t, s.text(), "Not counted: the inbox answered 409: already decided by bob")
	require.NotContains(t, s.text(), "may have counted")

	f.answerErr = errors.New("reach the inbox: timeout")
	s.press("enter")
	require.Contains(t, s.text(), "Not confirmed: ")
	f.answerErr = refusal{409, "already decided by alice"}
	s.press("enter")
	require.Contains(t, s.text(), "Not confirmed: the inbox answered 409")
	require.Contains(t, s.text(), "may have counted already")
	require.Len(t, f.answers, 3)
	require.Equal(t, f.answers[0], f.answers[2])
}

func TestEnterTwiceAnswersOnce(t *testing.T) {
	s := newScreen(t, anInbox())
	s.press("a")
	first, cmd := s.m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	require.NotNil(t, cmd)
	_, cmd = first.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	require.Nil(t, cmd)
}

func TestAToolShowsWhatItRuns(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Kind = "tool_approval"
	f.taskList.Tasks[0].Tools = []tool{{Name: "shell", Args: json.RawMessage(`{"script":"cd /srv\nrm -rf \u202edata","n":12345678901234567890,"env":{},"list":[1,{"a":null}]}`)}}
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: 100, Height: 60})
	for _, want := range []string{"Allow a tool", "Tool: shell", "|   cd /srv", "|   rm -rf <U+202E>data", `"n": 12345678901234567890`, `"env": {}`, `"list":`, "- 1"} {
		require.Contains(t, s.text(), want)
	}
	s.press("a")
	require.Contains(t, s.text(), "Tool: shell")
}

func TestOnlyTheTaskItselfCountsAsRead(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Body = text(strings.Repeat("a long line of the plan ", 200))
	s := newScreen(t, f)
	s.press("x", "esc", "m", "esc", "a")
	require.Nil(t, s.m.answer)

	s.do(tea.WindowSizeMsg{Width: 50, Height: 30})
	s.press(" ", " ", " ")
	s.do(tea.WindowSizeMsg{Width: 100, Height: 30})
	s.press("a")
	require.Nil(t, s.m.answer, "wider lines moved text above the screen that was never on it")
}

func TestATapDoesntChangeAnAnswer(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a")
	s.do(tea.MouseClickMsg{X: 5, Y: listTop + 1})
	require.Equal(t, text("run/team-a/ship/1/approve"), s.m.selected[tabTasks])
	require.NotNil(t, s.m.answer)
}
