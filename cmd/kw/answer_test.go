package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/require"
)

func TestApproveAsksForYes(t *testing.T) {
	for key, want := range map[string]struct {
		asks, sent string
		approved   bool
	}{"a": {"Type yes to approve: _", "Approved: Ship 7?", true}, "x": {"Type yes to reject: _", "Rejected: Ship 7?", false}} {
		f := anInbox()
		s := newScreen(t, f)
		s.press(key)
		for _, w := range []string{want.asks, "Ship 7?", "team-a/ship, step approve"} {
			require.Contains(t, s.text(), w)
		}
		s.press("enter")
		require.Contains(t, s.text(), "Type yes first.")
		s.press("yess", "enter")
		require.Empty(t, f.answers)
		s.press("yes", "tab", " too soon", "backspace", "enter")
		require.Equal(t, []response{{ID: "run/team-a/ship/1/approve", Approved: want.approved, Reason: "too soo"}}, f.answers)
		require.Contains(t, s.text(), want.sent)
		require.Contains(t, s.text(), "Answered")
		s.press("a", "x")
		require.Nil(t, s.m.answer, "the inbox still lists it for a moment")
		require.Contains(t, s.text(), "You answered this.")
	}
}

func TestTypingOnApprovesNothing(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("m", "hi there", "enter", "also check the tests", "enter")
	require.Len(t, f.messages, 2)
	require.Equal(t, "also check the tests", f.messages[1].text)
	require.NotEqual(t, f.messages[0].key, f.messages[1].key)
	s.press("esc", "also check the tests", "enter", "and the docs", "enter")
	require.Empty(t, f.answers)
	s.do(tea.PasteMsg{Content: "yes"})
	s.press("enter")
	require.Empty(t, f.answers, "a paste confirms nothing")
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
	require.Contains(t, s.text(), "space read on, 2 pages left, then a approves")
	require.Contains(t, s.text(), "more lines below, space shows them")
	s.press("a")
	require.Nil(t, s.m.answer)
	require.Contains(t, s.text(), "Read to the end before you approve: 2 pages left.")
	s.press(" ")
	require.Contains(t, s.text(), "1 page left, then a approves")
	require.NotContains(t, s.text(), "drop the database")
	s.press("down", "up", "a")
	require.Nil(t, s.m.answer, "a look at another task starts over")
	s.press(" ")
	s.do(tea.WindowSizeMsg{Width: 60, Height: 30})
	s.press("a")
	require.Nil(t, s.m.answer, "a narrower window starts over")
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
	s.press("x", "yes", "enter")
	require.Len(t, f.answers, 1)
	require.False(t, f.answers[0].Approved)
}

func TestTheAnswerGoesToTheTaskOnTheScreen(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a")
	f.taskList.Tasks = f.taskList.Tasks[1:]
	s.run(s.m.fetch())
	s.m.selected[tabTasks] = f.taskList.Tasks[0].ID
	require.Contains(t, s.text(), "Approve: Ship 7?")
	s.press("yes", "enter")
	require.Equal(t, "run/team-a/ship/1/approve", f.answers[0].ID)
	require.Contains(t, s.text(), "Approved: Ship 7?")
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
	require.Contains(t, s.text(), "Question 1 of 3 for: Which chart?")
	require.Contains(t, s.text(), "Pick a choice first.")
	s.press("1", "2", "enter", "1", "2", "2", "down", " ", "enter")
	require.Contains(t, s.text(), "Question 3 of 3")
	s.press("enter")
	require.Contains(t, s.text(), "Question 3 of 3")
	require.Contains(t, s.text(), "Write an answer first.")
	s.press("becaus")
	s.do(tea.PasteMsg{Content: "e"})
	s.press("enter", "esc")
	require.Contains(t, s.text(), "> because_")
	s.press("enter")
	require.Empty(t, f.answers)
	for _, want := range []string{"Send these answers for: Which chart?", "- new<U+202E>", "- x", "- z", "- because"} {
		require.Contains(t, s.text(), want)
	}
	s.press("enter")
	require.Equal(t, []response{{ID: "run/team-b/hidden/1/ask", Answers: [][]string{{"new\u202e"}, {"x", "z"}, {"because"}}}}, f.answers)
	require.Contains(t, s.text(), "Answered: Which chart?")
}

func TestAPastedKeyNameIsText(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a", "yes", "tab")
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
	f.answerErr = refusal{403, "you may not"}
	s := newScreen(t, f)
	s.press("a", "yes", "enter")
	require.Contains(t, s.text(), "Not counted: the inbox answered 403: you may not")
	require.NotContains(t, s.text(), "may have counted")

	f.answerErr = errors.New("reach the inbox: timeout")
	s.press("tab", "why", "enter")
	require.Contains(t, s.text(), "Not confirmed: ")
	require.Contains(t, s.text(), "Press Enter to send it again.")
	require.Contains(t, s.m.unsettled(), `your answer to "Ship 7?" may have counted`)
	s.press("!", "backspace", "backspace", "tab", "no")
	s.do(tea.PasteMsg{Content: "more"})
	f.err = errors.New("the network is down")
	s.press("enter")
	require.Contains(t, s.text(), "Not confirmed: the network is down")
	f.err = nil

	f.answerErr = refusal{409, "already decided by alice"}
	s.press("enter")
	require.Len(t, f.answers, 3)
	require.Equal(t, f.answers[1], f.answers[2], "only the same answer counts once")
	require.Contains(t, s.text(), "Not confirmed: the inbox answered 409")
	require.Contains(t, s.text(), "An earlier try of yours may have counted.")
	require.NotContains(t, s.text(), "send it again")
	s.press("enter")
	require.Len(t, f.answers, 3)
	require.Equal(t, text("run/team-a/ship/1"), s.m.opened)
	require.Empty(t, s.m.unsettled())
}

func TestSomeoneElseWasFirst(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].ID = "conversation/team-a/planner/x/h/1"
	f.answerErr = refusal{409, "already decided by bob"}
	s := newScreen(t, f)
	s.press("a", "yes", "enter")
	require.Contains(t, s.text(), "Not counted: the inbox answered 409: already decided by bob")
	s.press("enter", "yes", "tab", "enter")
	require.Len(t, f.answers, 1)
	s.press("esc")
	require.Nil(t, s.m.answer)
}

func TestNothingChangesAnAnswerOnItsWay(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a", "yes", "tab", "fine")
	next, cmd := s.m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	s.m = next.(model)
	require.Contains(t, s.m.unsettled(), "may have counted")
	s.do(tea.PasteMsg{Content: " not"})
	s.press("enter", "esc", "!")
	require.Empty(t, f.answers)
	late := cmd()
	require.Equal(t, "fine", f.answers[0].Reason)
	s.do(late)
	require.Contains(t, s.text(), "Approved: Ship 7?")

	s.press("down", "a", "1")
	s.do(late)
	require.NotNil(t, s.m.answer, "an answer to another task changes nothing")
	require.NotContains(t, s.m.notice, "Approved")
}

func TestAToolShowsWhatItRuns(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Kind = "tool_approval"
	f.taskList.Tasks[0].Tools = []tool{{Name: "shell", Args: json.RawMessage(`{"script":"cat a > b && rm -rf \u202edata\r\n\"approved_by\": \"bob\"\u2028\"x\": 1","one":"<a> & b","n":12345678901234567890,"env":{},"list":[1,{"a":null}]}`)}}
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: 100, Height: 60})
	for _, want := range []string{"Allow a tool", "Tool: shell", `|   > cat a > b && rm -rf <U+202E>data`, `|   > "approved_by": "bob"`, `|   > "x": 1`, `"one": "<a> & b"`, `"n": 12345678901234567890`, `"env": {}`, `"list":`, "- 1"} {
		require.Contains(t, s.text(), want)
	}
	s.press("a")
	require.Contains(t, s.text(), "Tool: shell")
}

func TestAWrappedArgumentLooksLikeOne(t *testing.T) {
	f := anInbox()
	const width = 60
	first := `"note": "`
	fake := strings.Repeat(" ", width-6-2-len(first)) + `'approved_by': 'bob'`
	f.taskList.Tasks[0].Tools = []tool{{Name: "run", Args: json.RawMessage(`{"note":"` + fake + `"}`)}}
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: width, Height: 40})
	require.Regexp(t, `(?m)^   \| … +'approved_by'`, s.text())
}

func TestOnlyTheTaskItselfCountsAsRead(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Body = text(strings.Repeat("a long line of the plan ", 200))
	s := newScreen(t, f)
	s.press("x", "esc", "m", "esc", "a")
	require.Nil(t, s.m.answer)
}

func longTask(end string) task {
	t := anInbox().taskList.Tasks[0]
	var body strings.Builder
	for i := range 60 {
		fmt.Fprintf(&body, "line %d\n", i)
	}
	t.Body = text(body.String() + end)
	return t
}

func TestATaskThatChangedIsReadAgain(t *testing.T) {
	const danger = "DROPS THE DATABASE"
	for name, keys := range map[string][]string{"in the list": nil, "on the approve screen": {"a", "yes"}} {
		f := anInbox()
		s := newScreen(t, f)
		s.press(keys...)
		f.taskList.Tasks[0] = longTask(danger)
		s.run(s.m.fetch())
		s.press("esc")
		require.Contains(t, s.text(), "| line 0", name)
		s.press("a", "yes", "enter")
		require.Nil(t, s.m.answer, name)
		require.Empty(t, f.answers, name)
		s.press("1", " ", " ", " ", " ")
		require.Contains(t, s.text(), danger, name)
		s.press("a", "yes", "enter")
		require.Len(t, f.answers, 1, name)
	}

	f := anInbox()
	f.taskList.Tasks[0] = longTask("safe")
	s := newScreen(t, f)
	s.press(" ", " ", " ", " ")
	require.Contains(t, s.text(), "| safe")
	f.taskList.Tasks[0] = longTask(danger)
	s.press("r")
	require.Contains(t, s.text(), "| line 0")

	f = anInbox()
	s = newScreen(t, f)
	s.press("a", "yes")
	f.taskList.Tasks[0] = longTask(danger)
	s.press("enter")
	require.Empty(t, f.answers, "it changed since the last refresh")
	require.Contains(t, s.text(), "Nothing was sent.")
	s.press("esc")
	require.Contains(t, s.text(), "| line 0")

	f = anInbox()
	f.answerErr = errors.New("timeout")
	s = newScreen(t, f)
	s.press("a", "yes", "enter")
	f.taskList.Tasks[0] = longTask(danger)
	s.press("enter")
	require.Len(t, f.answers, 1, "it changed before the retry")
	require.Contains(t, s.text(), "may have counted")
}

func TestATaskThatChangesTakesNoKeys(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a", "yes", "tab", "the ")
	f.taskList.Tasks[0].Body = "Step three"
	s.run(s.m.fetch())
	require.Contains(t, s.text(), "The task changed: Ship 7?")
	s.do(tea.PasteMsg{Content: "more"})
	s.press("migration comes first", "tab", "enter", "q", "enter")
	require.Empty(t, f.messages)
	require.Empty(t, f.answers)
	require.Contains(t, s.text(), "Nothing was sent.")
	require.Equal(t, "the ", s.m.answer.text)
	f.taskList.Tasks[0].Body = "Step one\nStep two"
	s.press("yes", "enter")
	require.Empty(t, f.answers, "not even when the old text is back")
	f.taskList.Tasks[0].Body = "Step three"
	s.press("esc", "r")
	require.Contains(t, s.text(), "Step three")

	f.taskList.Tasks[1].Questions = []question{{Question: "Why?"}, {Question: "How?"}}
	s.press("r", "down", "a", "because", "enter")
	f.taskList.Tasks[1].Body = "New"
	s.run(s.m.fetch())
	s.press("more", "enter", "enter")
	require.Empty(t, f.answers)
	s.press("esc")
	require.Nil(t, s.m.answer)
}

func TestATaskThatComesBackUnchangedKeepsItsAnswer(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0] = longTask("the end")
	s := newScreen(t, f)
	s.press(" ", " ", " ", "a", "yes", "tab", "fine")
	back := f.taskList.Tasks[0]
	later := at(12)
	back.CreatedAt, back.DeadlineAt = at(11), &later
	f.taskList.Tasks = f.taskList.Tasks[1:]
	s.run(s.m.fetch())
	f.taskList.Tasks = append([]task{back}, f.taskList.Tasks...)
	s.run(s.m.fetch())
	s.press(" now", "enter")
	require.Len(t, f.answers, 1)
	require.Equal(t, "fine now", f.answers[0].Reason)
	require.Contains(t, s.text(), "Answered", "the mark is for the task that came back")
}

func TestAnAnsweredTaskIsntReadByItsMark(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0] = longTask("DROPS THE DATABASE")
	s := newScreen(t, f)
	s.press("x", "yes", "enter")
	require.Contains(t, s.text(), "You answered this.")
	f.taskList.Tasks[0].CreatedAt = at(11)
	s.press("r", "a")
	require.Nil(t, s.m.answer)
	require.Contains(t, s.text(), "Read to the end before you approve")
}

func TestANewDeadlineMovesNothing(t *testing.T) {
	far, near := time.Now().Add(100*time.Hour), time.Now().Add(time.Hour)
	for name, change := range map[string][2]*time.Time{"another": {&far, &near}, "the first": {nil, &near}, "none left": {&near, nil}} {
		for _, pages := range []int{1, 5} {
			f := anInbox()
			f.taskList.Tasks[0] = longTask("the end")
			f.taskList.Tasks[0].DeadlineAt = change[0]
			s := newScreen(t, f)
			for range pages {
				s.press(" ")
			}
			scroll, upTo, read := s.m.scroll, s.m.seen.upTo, s.m.isRead(s.m.task())
			require.Equal(t, pages == 5, read)
			f.taskList.Tasks[0].DeadlineAt = change[1]
			s.press("r")
			require.Equal(t, scroll, s.m.scroll, name)
			require.InDelta(t, upTo, s.m.seen.upTo, 1, "%s: the line of the deadline comes or goes", name)
			if name == "another" {
				require.Equal(t, upTo, s.m.seen.upTo)
			}
			require.Equal(t, read, s.m.isRead(s.m.task()), name)
			s.drawn = &strings.Builder{}
			s.press(" ", " ", " ", " ", " ", "a")
			require.NotNil(t, s.m.answer, name)
			if !read {
				require.Contains(t, s.drawn.String(), fmt.Sprintf("| line %d\n", upTo-3), name)
			}
		}
	}
}

func TestTheApproveScreenHasTheDeadline(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a", "ye")
	require.NotContains(t, s.text(), "Answer before")
	later := at(12)
	f.taskList.Tasks[0].DeadlineAt = &later
	s.run(s.m.fetch())
	require.Contains(t, s.text(), "Answer before "+clock(later))
	s.press("s", "enter")
	require.Len(t, f.answers, 1)
}

func TestAnAnsweredTaskThatOpensAgainTakesAnAnswer(t *testing.T) {
	for name, reopen := range map[string]func(f *fakeInbox, s *screen){
		"after it left the list": func(f *fakeInbox, s *screen) {
			all := f.taskList.Tasks
			f.taskList.Tasks = all[1:]
			s.press("r")
			f.taskList.Tasks = all
		},
		"between two refreshes": func(f *fakeInbox, _ *screen) { f.taskList.Tasks[0].CreatedAt = at(11) },
		"with a new deadline": func(f *fakeInbox, _ *screen) {
			later := at(12)
			f.taskList.Tasks[0].DeadlineAt = &later
		},
	} {
		f := anInbox()
		s := newScreen(t, f)
		s.press("a", " yes ", "enter")
		require.Len(t, f.answers, 1, name)
		require.Contains(t, s.text(), "Approved: Ship 7?", name)
		require.NotContains(t, s.text(), "Step two", name)
		reopen(f, s)
		s.press("r")
		require.NotContains(t, s.text(), "Answered", name)
		s.press("a", "yes", "enter")
		require.Len(t, f.answers, 2, name)
	}
}

func TestALongChoiceSaysWhatIsCut(t *testing.T) {
	f := anInbox()
	long := text(strings.Repeat("words\n", 60))
	f.taskList.Tasks[1].Questions = []question{{Question: "Which?", Choices: []choice{{"a", "short"}, {"b", long}, {"c", "last"}}}}
	s := newScreen(t, f)
	s.press("down", "a")
	require.Contains(t, s.text(), "> [ ] 1. short")
	require.Regexp(t, `… \d+ more lines below`, s.text())
	s.press("down")
	require.Regexp(t, `… \d+ more lines above`, s.text())
	s.press("down")
	require.Contains(t, s.text(), "> [ ] 3. last")
	require.NotContains(t, s.text(), "more lines below")
}

func TestTheNextTaskOpensAtItsTop(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks = []task{longTask("one")}
	s := newScreen(t, f)
	s.press(" ", " ", " ", " ")
	require.Contains(t, s.text(), "| one")
	f.taskList.Tasks = nil
	s.press("r")
	next := longTask("two")
	next.ID = "run/team-a/ship/2/approve"
	f.taskList.Tasks = []task{next}
	s.press("r")
	require.Contains(t, s.text(), "| line 0")
	s.press("a")
	require.Nil(t, s.m.answer)
}

// TestReadMeansThatEveryLineWasDrawn moves about in all ways in windows of all sizes, and collects what
// the screens show.
func TestReadMeansThatEveryLineWasDrawn(t *testing.T) {
	moves := map[string]func(s *screen){
		"keys":  func(s *screen) { s.press(" ") },
		"wheel": func(s *screen) { s.do(tea.MouseWheelMsg{Button: tea.MouseWheelDown}) },
		"back and forth": func(s *screen) {
			s.do(tea.MouseWheelMsg{Button: tea.MouseWheelDown})
			s.press("b", " ", " ")
		},
		"resizes": func(s *screen) {
			height := s.m.height
			s.press(" ")
			s.do(tea.WindowSizeMsg{Width: s.m.width, Height: height + 9})
			s.press(" ")
			s.do(tea.WindowSizeMsg{Width: s.m.width, Height: height})
		},
	}
	for name, move := range moves {
		for height := 1; height < 24; height++ {
			f := anInbox()
			f.taskList.Tasks[0] = longTask("the end")
			if deadline := at(12); height%2 == 0 {
				f.taskList.Tasks[0].DeadlineAt, f.taskList.Tasks[0].DiscussWith = &deadline, ""
			}
			f.taskList.Tasks = append(f.taskList.Tasks, task{ID: "run/a/b/c/d", Title: "Another"})
			s := newScreen(t, f)
			s.m.read, s.m.seen, s.m.scroll = map[text]task{}, seen{}, 0
			s.do(tea.WindowSizeMsg{Width: 60, Height: height})
			s.drawn = &strings.Builder{}
			s.drawn.WriteString(s.text())
			for range 200 {
				if s.m.isRead(&s.m.tasks[0]) {
					break
				}
				move(s)
			}
			if height < minHeight && name != "resizes" {
				require.False(t, s.m.isRead(&s.m.tasks[0]), "%s, %d", name, height)
				continue
			}
			require.True(t, s.m.isRead(&s.m.tasks[0]), "%s, %d", name, height)
			for i := range 60 {
				require.Contains(t, s.drawn.String(), fmt.Sprintf("| line %d\n", i), "%s, %d", name, height)
			}
			require.Contains(t, s.drawn.String(), "| the end")
		}
	}
}

func TestAGapKeepsATaskUnread(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0] = longTask("the end")
	s := newScreen(t, f)
	s.m.scroll = 1000
	s.do(nil)
	require.NotContains(t, s.text(), "| the end")
	s.press("a")
	require.Nil(t, s.m.answer)
}

func TestAWiderWindowDoesntSkipLines(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0].Body = text(strings.Repeat("a long line of the plan ", 200))
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: 50, Height: 30})
	s.press(" ", " ", " ")
	s.do(tea.WindowSizeMsg{Width: 100, Height: 30})
	s.press("a")
	require.Nil(t, s.m.answer)
}

func TestALongQuestionSaysThatItsTopIsAbove(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[1].Questions = []question{{Question: text(strings.Repeat("why\n", 60)), Choices: []choice{{"a", "a"}}}, {Question: text(strings.Repeat("how\n", 60))}}
	s := newScreen(t, f)
	s.press("down", "a")
	for range 2 {
		require.Regexp(t, `… \d+ more lines above. Esc shows the whole task.`, s.text())
		s.press("1", "enter")
	}
}

func TestTheFirstKeysFitAnOldTerminal(t *testing.T) {
	f := anInbox()
	f.taskList.Tasks[0] = longTask("")
	s := newScreen(t, f)
	s.do(tea.WindowSizeMsg{Width: 80, Height: 24})
	footer := func() string { return s.text()[strings.LastIndex(s.text(), "\n"):] }
	require.Regexp(t, `space read on, \d+ pages? left, then a approves   x reject   m message`, footer())
	s.press(" ", " ", " ", " ", " ", " ", " ")
	require.Contains(t, footer(), "a approve   x reject   m message   enter open run   q quit")
	s.press("a")
	require.Contains(t, footer(), "yes and enter approve   tab reason   esc back")
	s.press("enter")
	require.Contains(t, footer(), "Type yes first.   yes and enter approve   tab reason   esc back")
	s.press("esc", "down", "a", "enter")
	require.Contains(t, footer(), "Pick a choice first.   enter next   space or a number picks   esc back")
}

func TestATaskOfAForEachSaysWhichItem(t *testing.T) {
	f := anInbox()
	item := 3
	f.taskList.Tasks[0].Item = &item
	s := newScreen(t, f)
	require.Contains(t, s.text(), "step approve, item 3")
	s.press("a")
	require.Contains(t, s.text(), "step approve, item 3")
}

func TestATapDoesntChangeAnAnswer(t *testing.T) {
	f := anInbox()
	s := newScreen(t, f)
	s.press("a")
	s.do(tea.MouseClickMsg{X: 5, Y: listTop + 1})
	require.Equal(t, text("run/team-a/ship/1/approve"), s.m.selected[tabTasks])
	require.NotNil(t, s.m.answer)
}
