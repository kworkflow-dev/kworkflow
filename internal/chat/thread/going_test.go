package thread

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const toldOn = "I'm on to the next step: {b:Write the fix}."

// called sets the tool calls of the step that works.
func called(n int, latest time.Time) func(*inbox.RunDetail) {
	return func(run *inbox.RunDetail) {
		*run = with(*run, "implement", func(s *engine.StepState) { s.ToolCalls = &engine.ToolCalls{Count: n, Latest: latest} })
	}
}

func current(run inbox.RunDetail) *engine.StepState { return run.Current() }

// tail is the last line of text.
func tail(text string) string { return text[strings.LastIndex(text, "\n")+1:] }

// lines is how many messages of shown have a line of the work.
func lines(shown []string) (n int) {
	for _, s := range shown {
		if strings.Contains(s, "\n~ Write the fix") || strings.Contains(s, "\n~ Review the fix") {
			n++
		}
	}
	return n
}

func hm(at time.Time) string { return at.UTC().Format("15:04 UTC") }

// goingWorld is a thread in which I'm at work on "implement", after an approval or after news, and what shows the work.
type goingWorld struct {
	t     *testing.T
	w     *world
	show  func(func(*inbox.RunDetail))
	since time.Time
	// message is my newest message, which carries the line.
	message func() string
	// head is what comes before the line.
	head string
	// edits is how many times a message got a line of the work.
	edits atomic.Int32
}

func goingAfter(t *testing.T, approval bool, mods ...func(*inbox.RunDetail)) *goingWorld {
	g := &goingWorld{t: t}
	defer func() {
		inOne := g.w.OnPost
		g.w.OnPost = func(p chat.Post) {
			inOne(p)
			if p.Key != firstKey && strings.Contains(drawnWithLine(p), "\n~ Write the fix ·") {
				g.edits.Add(1)
			}
		}
	}()
	if approval {
		p := newPlanTalk(t, true)
		g.w, g.head = p.world, goAhead+"\n~ <@UALICE> approved. I'm on it."
		p.then(func() { p.click(p.post(taskKey+"t1"), alice, "Approve"); p.approves("implement") })
		g.show = p.shows
		g.message = func() string { return newest(p.shownWithLines()) }
		p.after(time.Second, func() { g.since = *p.run.Current().Since })
		return g
	}
	planning := runs(issueToPR(), "plan", clock(9, 0))
	for _, mod := range mods {
		mod(&planning)
	}
	g.w = newWorld(t, planning)
	g.w.begins()
	g.head = "> " + planned + "\n" + toldOn
	g.show = func(change func(*inbox.RunDetail)) {
		run := g.w.Run(stubRun)
		change(&run)
		g.w.show(run)
	}
	g.message = func() string { return newest(g.w.shownWithLines()) }
	g.w.then(func() { g.show(func(run *inbox.RunDetail) { *run = moves(*run, "plan", planned, "implement") }) })
	g.w.after(time.Second, func() { g.since = *current(g.w.Run(stubRun)).Since })
	return g
}

// change has the run change, as the inbox shows it.
func (g *goingWorld) change(do func(*inbox.RunDetail)) {
	g.w.then(func() {
		run := g.w.Run(stubRun)
		if run.Current() == nil {
			return
		}
		do(&run)
		g.w.show(run)
	})
}

func newest(shown []string) string { return shown[len(shown)-1] }

// line is the line of the work with rest after the step's name, as the last line of my newest message.
func (g *goingWorld) line(rest string) string { return "~ Write the fix" + rest }

// last is the last line of my newest message.
func (g *goingWorld) last() string { return tail(g.message()) }

func (g *goingWorld) started() string { return " · started at " + hm(g.since) }

// TestTheLineOfTheWorkShows has the message that says that I'm on a step carry how the work goes, and change with the
// count, after an approval and after news alike.
func TestTheLineOfTheWorkShows(t *testing.T) {
	for name, approval := range map[string]bool{"after an approval": true, "after news": false} {
		t.Run(name, func(t *testing.T) {
			g := goingAfter(t, approval)
			latest := *clock(9, 2)
			g.change(called(14, latest))
			g.w.after(workRead, func() {
				require.Equal(t, g.line(g.started()+" · 14 tool calls, the latest at "+hm(latest)), g.last())
			})
			g.change(called(20, *clock(9, 5)))
			g.w.after(workRead, func() {
				require.Contains(t, g.message(), " · 20 tool calls, the latest at 09:05 UTC")
				require.NotContains(t, g.message(), "14 tool calls")
			})
			g.w.then(g.w.close)
			g.w.lives()
		})
	}
}

// TestTheLineOfTheWorkChangesOnceAMinute has the count change every ten seconds, and the message change at most
// once in a minute. Nothing changes without a new count.
func TestTheLineOfTheWorkChangesOnceAMinute(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	var edits int32
	g.w.after(time.Second, func() { edits = g.edits.Load() })
	for n := range 5 {
		g.w.after(10*time.Second, func() { g.show(called(15+n, *clock(9, 3))) })
	}
	g.w.after(5*time.Second, func() {
		require.Equal(t, edits, g.edits.Load())
		require.Contains(t, g.message(), " · 14 tool calls")
	})
	g.w.after(workRead, func() {
		require.Equal(t, edits+1, g.edits.Load())
		require.Contains(t, g.message(), " · 19 tool calls")
	})
	g.w.after(10*workRead, func() { require.Equal(t, edits+1, g.edits.Load(), "nothing new, nothing changed") })
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkKeepsTheLastCountItRead has no count, or zero, and the line keeps the step and when it started. A
// read that fails to count keeps the last count that was read. A count of zero is a count.
func TestTheLineOfTheWorkKeepsTheLastCountItRead(t *testing.T) {
	g := goingAfter(t, true)
	g.change(func(run *inbox.RunDetail) {})
	g.w.after(workRead, func() { require.Equal(t, g.line(g.started()), g.last()) })
	g.change(called(0, time.Time{}))
	g.w.after(workRead, func() { require.Equal(t, g.line(g.started()), g.last()) })
	g.change(called(7, *clock(9, 2)))
	g.change(func(run *inbox.RunDetail) {
		*run = with(*run, "implement", func(s *engine.StepState) { s.ToolCalls = nil })
	})
	g.w.after(2*workRead, func() { require.Contains(t, g.message(), " · 7 tool calls, the latest at 09:02 UTC") })
	g.change(called(0, time.Time{}))
	g.w.after(2*workRead, func() { require.Equal(t, g.line(g.started()), g.last()) })
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAStepWithPartsShowsTheirProgress has several agents work on a step.
func TestTheLineOfAStepWithPartsShowsTheirProgress(t *testing.T) {
	g := goingAfter(t, false)
	g.change(func(run *inbox.RunDetail) {
		*run = with(*run, "implement", func(s *engine.StepState) {
			s.Kind, s.Agents, s.Of = ir.KindForEach, 3, 5
			s.ToolCalls = &engine.ToolCalls{Count: 23, Latest: *clock(9, 30)}
		})
	})
	g.w.after(workRead, func() {
		require.Contains(t, g.message(), "Write the fix · 0 of 5 done · started at "+hm(g.since)+" · 3 parts in progress, 23 tool calls, the latest at 09:30 UTC")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkStopsSayingItGoesOn has the work end each way, and the message keep how long it took and how many
// tool calls it made, with nothing that says the work goes on.
func TestTheLineOfTheWorkStopsSayingItGoesOn(t *testing.T) {
	for name, tt := range map[string]struct {
		end  func(run *inbox.RunDetail)
		want string
	}{
		"it ends well": {func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "ci") }, " · took 1 minute · 14 tool calls"},
		"it fails": {func(run *inbox.RunDetail) {
			*run = ends(*run, "implement", engine.StatusFailed)
		}, " · took 1 minute · 14 tool calls"},
		"it is being stopped": {func(run *inbox.RunDetail) { run.Stopping = true }, " · stopping · 14 tool calls"},
		"it is stopped": {func(run *inbox.RunDetail) {
			run.Status, run.Close = string(statusCanceled), new(run.Current().Since.Add(3*time.Minute))
		}, " · took 3 minutes · 14 tool calls"},
		"it is stopped at once": {func(run *inbox.RunDetail) {
			run.Status, run.Close = string(statusCanceled), new(run.Current().Since.Add(30*time.Second))
		}, " · took under a minute · 14 tool calls"},
		"it has no end, and the run goes on": {func(run *inbox.RunDetail) {
			*run = moves(*run, "implement", fixed, "ci")
			*run = with(*run, "implement", func(s *engine.StepState) { s.Ended = nil })
		}, " · 14 tool calls"},
		"it goes to a question": {func(run *inbox.RunDetail) {
			*run = with(*run, "implement", func(s *engine.StepState) { s.Agents, s.ToolCalls = 0, nil })
		}, " · waiting for an answer · 14 tool calls"},
	} {
		for _, approval := range []bool{true, false} {
			t.Run(name, func(t *testing.T) {
				g := goingAfter(t, approval)
				g.change(called(14, *clock(9, 2)))
				var closed bool
				g.change(func(run *inbox.RunDetail) { tt.end(run); closed = run.Close != nil })
				check := func() {
					require.Equal(t, g.line(tt.want), g.last())
					require.NotContains(t, g.message(), "started")
				}
				g.w.after(2*workRead, check)
				g.w.then(g.w.close)
				g.w.lives()
				if closed {
					check()
				}
			})
		}
	}
}

// TestTheLineOfTheWorkGoesOnAfterARestart has the thread continue as new while the agent works. The next execution changes
// the same message, and posts none.
func TestTheLineOfTheWorkGoesOnAfterARestart(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.then(func() { g.w.env.SetCurrentHistoryLength(continueAfter) })
	next := g.w.continues()
	require.NotNil(t, next.Going)
	posts := len(g.w.Posts())
	g.w.again(*next, time.Second)
	g.w.after(time.Second, func() { g.show(called(30, *clock(9, 9))) })
	g.w.after(2*workRead, func() {
		require.Contains(t, g.message(), " · 30 tool calls, the latest at 09:09 UTC")
		require.Len(t, g.w.Posts(), posts)
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestNoProgressWithFullDetail leaves the message as it is when the agent's own messages show the work.
func TestNoProgressWithFullDetail(t *testing.T) {
	g := goingAfter(t, false, func(run *inbox.RunDetail) { run.Detail = ir.DetailFull })
	g.change(called(14, *clock(9, 2)))
	g.change(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "review") })
	g.w.after(workRead, func() {
		require.Zero(t, lines(g.w.shownWithLines()))
		require.NotContains(t, strings.Join(g.w.shownWithLines(), "\n"), "took")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestAnOldStateHasNoLine opens a thread that a version without Going carried, and one that has a line for a step that
// the run doesn't have.
func TestAnOldStateHasNoLine(t *testing.T) {
	for name, going := range map[string]*Going{"none": nil, "a missing step": {Visit: "gone/1", Message: "1.1"}} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, atWork())
			w.begins()
			w.then(func() { w.env.SetCurrentHistoryLength(continueAfter) })
			next := w.continues()
			next.Going = going
			w.again(*next, time.Second)
			w.after(2*workRead, func() {
				w.show(with(w.Run(stubRun), "implement", func(s *engine.StepState) { s.ToolCalls = &engine.ToolCalls{Count: 3} }))
			})
			w.after(2*workRead, w.close)
			w.lives()
		})
	}
}

// both runs a test after an approval and after news.
func both(t *testing.T, test func(t *testing.T, g *goingWorld)) {
	for name, approval := range map[string]bool{"after an approval": true, "after news": false} {
		t.Run(name, func(t *testing.T) {
			g := goingAfter(t, approval)
			g.change(called(14, *clock(9, 2)))
			test(t, g)
		})
	}
}

// TestTheLineOfAMissingStep has the run end without the step. The message then says the step and the count, and no more
// that the work goes on.
func TestTheLineOfAMissingStep(t *testing.T) {
	for name, gone := range map[string]func(*inbox.RunDetail){
		"a closed run without steps": func(run *inbox.RunDetail) {
			run.Status, run.Close, run.Steps, run.Decisions = string(statusCanceled), new(clock(9, 30).Add(0)), nil, nil
		},
		"a step that never started": func(run *inbox.RunDetail) {
			run.Status, run.Close = string(statusCanceled), new(clock(9, 30).Add(0))
			*run = with(*run, "implement", func(s *engine.StepState) { s.Since, s.Ended = nil, clock(9, 5) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			both(t, func(t *testing.T, g *goingWorld) {
				g.change(gone)
				g.change(called(40, *clock(9, 20)))
				g.w.then(g.w.close)
				g.w.lives()
				require.Equal(t, g.line(" · 14 tool calls"), g.last())
			})
		})
	}
}

// TestTheLineOfARunThatNobodyCanRead loses the claim when a read fails, and has it again with the next read that works, at
// once.
func TestTheLineOfARunThatNobodyCanRead(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		g.w.after(time.Second, func() { g.w.Always("ReadRun", chattest.Unreadable) })
		g.w.after(2*workRead, func() { require.Equal(t, g.line(" · 14 tool calls"), g.last()) })
		g.w.after(5*time.Second, func() {
			g.w.Always("ReadRun", chattest.Fault{})
			g.show(called(20, *clock(9, 5)))
		})
		g.w.after(workRead+time.Second, func() {
			require.Equal(t, g.line(g.started()+" · 20 tool calls, the latest at 09:05 UTC"), g.last())
		})
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfTheWorkShowsAChangeAtOnce has a question come seconds after a new count.
func TestTheLineOfTheWorkShowsAChangeAtOnce(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		g.w.then(func() { g.show(called(15, *clock(9, 3))) })
		g.w.after(5*time.Second, func() {
			g.show(func(run *inbox.RunDetail) {
				*run = with(*run, "implement", func(s *engine.StepState) { s.Agents, s.ToolCalls = 0, nil })
			})
		})
		g.w.after(5*time.Second, func() { require.Equal(t, g.line(" · waiting for an answer · 15 tool calls"), g.last()) })
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfAnEndWithPartsHasNoCount has a step with parts end. The count covers only the agents that work now, so
// the end says none.
func TestTheLineOfAnEndWithPartsHasNoCount(t *testing.T) {
	g := goingAfter(t, false)
	for i := range 5 {
		g.change(func(run *inbox.RunDetail) {
			*run = with(*run, "implement", func(s *engine.StepState) {
				s.Kind, s.Agents, s.Of, s.Done = ir.KindForEach, 1, 5, i
				s.ToolCalls = &engine.ToolCalls{Count: 10 - 8*(i/4), Latest: *clock(9, 30+i)}
			})
		})
	}
	g.change(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "ci") })
	g.w.after(workRead, func() { require.Equal(t, g.line(" · took 1 minute"), g.last()) })
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAnEndThatTheChatServiceRefused has the chat service refuse the last change for a while. It comes again.
func TestTheLineOfAnEndThatTheChatServiceRefused(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		g.w.then(func() {
			g.w.Always("Change", chattest.Refused)
			g.show(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "ci") })
		})
		g.w.after(20*time.Minute, func() { g.w.Always("Change", chattest.Fault{}) })
		g.w.after(time.Hour, func() { require.Equal(t, g.line(" · took 1 minute · 14 tool calls"), g.last()) })
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfTheWorkMovesToTheNewestMessage has a newer message of mine come while the run works, after a second approval
// and after news. The older message loses its line and the newer one has it, and no read shows two lines.
func TestTheLineOfTheWorkMovesToTheNewestMessage(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		twice := func() {
			require.Equal(t, 1, lines(g.w.shownWithLines()), "%q", g.w.shownWithLines())
		}
		g.w.after(workRead, twice)
		g.w.then(func() {
			g.show(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "review") })
		})
		for range 12 {
			g.w.after(time.Second, twice)
		}
		g.w.after(workRead, func() {
			shown := g.w.shownWithLines()
			require.Equal(t, 1, lines(shown), "%q", shown)
			require.NotContains(t, shown[len(shown)-2], "Write the fix ·")
			require.Contains(t, g.last(), "Review the fix · started at ")
		})
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfTheWorkComesAfterTheDecision has the decision first and the work below it, so that the end of the thread
// shows the work.
func TestTheLineOfTheWorkComesAfterTheDecision(t *testing.T) {
	g := goingAfter(t, true)
	g.change(called(14, *clock(9, 2)))
	g.w.after(workRead, func() {
		lines := strings.Split(g.message(), "\n")
		require.Equal(t, "~ <@UALICE> approved. I'm on it.", lines[len(lines)-2])
		require.Contains(t, lines[len(lines)-1], "~ Write the fix · started at")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAStepThatStartsAgain has the step fail and start again as the next visit. The line follows the new visit by
// its own start and count.
func TestTheLineOfAStepThatStartsAgain(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		var again time.Time
		g.w.then(func() {
			g.show(func(run *inbox.RunDetail) {
				failed := *current(*run)
				failed.Status, failed.Ended = engine.StatusFailed, new(failed.Since.Add(time.Minute))
				run.Earlier = append(run.Earlier, failed)
				again = g.w.env.Now()
				*run = with(*run, "implement", func(s *engine.StepState) {
					s.Times, s.Status, s.Since, s.Ended, s.ToolCalls = 2, engine.StatusRunning, &again, nil, &engine.ToolCalls{Count: 2, Latest: again}
				})
			})
		})
		g.w.after(workRead, func() {
			require.Contains(t, strings.Join(g.w.shownWithLines(), "\n"), "\n~ Write the fix · started at "+hm(again)+" · 2 tool calls, the latest at "+hm(again))
		})
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfANextStepThatNeedsNoPost has the run go on to a step that no post announces, because the step before
// reported nothing. The line follows it, and the thread has no new post.
func TestTheLineOfANextStepThatNeedsNoPost(t *testing.T) {
	g := goingAfter(t, false)
	g.w.after(time.Second, func() { g.show(called(14, *clock(9, 2))) })
	posts := 0
	g.w.after(10*time.Second, func() {
		posts = len(g.w.shownWithLines())
		g.show(func(run *inbox.RunDetail) { *run = moves(*run, "implement", "", "review") })
	})
	g.w.after(5*time.Second, func() {
		require.Equal(t, posts, len(g.w.shownWithLines()))
		require.Contains(t, g.message(), "\n~ Review the fix · started at ")
		require.NotContains(t, g.message(), "tool call", "the count of the step before is not this step's")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAPostThatCannotChange has a post of two messages, which the chat service can't change. The message before it
// loses its line and none has one.
func TestTheLineOfAPostThatCannotChange(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.after(workRead, func() { require.Equal(t, 1, lines(g.w.shownWithLines())) })
	g.w.then(func() {
		g.w.Split(1)
		g.show(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "review") })
	})
	g.w.after(2*workRead, func() { require.Zero(t, lines(g.w.shownWithLines()), "%q", g.w.shownWithLines()) })
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAFailedStepKeepsItsOwnEnd has the run close an hour after the step failed.
func TestTheLineOfAFailedStepKeepsItsOwnEnd(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		g.change(func(run *inbox.RunDetail) { *run = ends(*run, "implement", engine.StatusFailed) })
		g.w.after(time.Hour, g.w.close)
		g.w.lives()
		require.Equal(t, g.line(" · took 1 minute · 14 tool calls"), g.last())
	})
}

// TestTheLineOfTheWorkKeepsAnotherNote has a click that the inbox took come late, and change the note of the approval while
// the work goes on. The message has the new note, and the line stays.
func TestTheLineOfTheWorkKeepsAnotherNote(t *testing.T) {
	p := newPlanTalk(t, true)
	g := &goingWorld{t: t, w: p.world, head: goAhead + "\n~ <@UALICE> approved. I'm on it.", show: p.shows}
	g.message = func() string { return p.shownWithLines()[0] }
	var click chat.Event
	p.then(func() { click = p.Click(p.post(taskKey+"t1"), alice, "Approve"); p.approves("implement") })
	g.change(called(14, *clock(9, 2)))
	p.then(func() { p.deliver(click) })
	p.after(2*workRead, func() {
		require.Contains(t, g.message(), "\n~ <@UALICE> approved. I'm on it.\n~ Write the fix · started at")
		require.Contains(t, g.message(), " · 14 tool calls")
	})
	p.then(p.close)
	p.lives()
}

// TestTheLineOfAnApprovalWhoseAnswerWasLost has the chat service show the post of an approval and lose the answer. The
// person approves before the thread knows the message, and the line comes to it once the thread does.
func TestTheLineOfAnApprovalWhoseAnswerWasLost(t *testing.T) {
	p := newPlanTalk(t, true)
	p.Fail("Post", chattest.Fault{Lost: true})
	p.after(5*time.Second, func() {
		p.click(p.post(taskKey+"t1"), alice, "Approve")
		p.approves("implement")
	})
	p.after(10*time.Second, func() {
		require.Equal(t, 1, p.Calls("Change"), "only the first message changes, the approval has no message yet")
	})
	p.after(2*workRead, func() { p.shows(called(5, p.env.Now())) })
	p.after(2*workRead, func() {
		require.Regexp(t, `<@UALICE> approved. I'm on it.\n~ Write the fix · started at \d\d:\d\d UTC · 5 tool calls`, p.shownWithLines()[0])
	})
	p.then(p.close)
	p.lives()
}

// TestTheLineOfARetryShowsAtOnce has an attempt fail ten seconds after the line changed, and the next try be minutes away.
// A change of what goes on doesn't wait for the minute.
func TestTheLineOfARetryShowsAtOnce(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		g.w.after(workRead+30*time.Second, func() { g.show(called(15, g.w.env.Now())) })
		g.w.after(10*time.Second, func() {
			next := g.w.env.Now().Add(4 * time.Minute)
			g.show(func(run *inbox.RunDetail) {
				*run = with(*run, "implement", func(s *engine.StepState) {
					s.Agents, s.ToolCalls, s.Retries = 0, nil, &engine.Retries{Count: 1, Next: next}
				})
			})
		})
		g.w.after(time.Second, func() { require.Contains(t, g.message(), "Write the fix · I'll try again on") })
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfTheWorkShowsAHeldChangeWhenTheMinuteIsOver has a change of the count wait for the minute. It goes out when
// the minute is over, not with the next read.
func TestTheLineOfTheWorkShowsAHeldChangeWhenTheMinuteIsOver(t *testing.T) {
	g := goingAfter(t, false)
	var first, second, third time.Time
	in := g.w.OnPost
	g.w.OnPost = func(p chat.Post) {
		in(p)
		switch text := drawnWithLine(p); {
		case !strings.Contains(text, toldOn):
		case strings.Contains(text, "· 14 tool calls") && first.IsZero():
			first = g.w.env.Now()
		case strings.Contains(text, "· 15 tool calls") && second.IsZero():
			second = g.w.env.Now()
		case strings.Contains(text, "· 16 tool calls") && third.IsZero():
			third = g.w.env.Now()
		}
	}
	g.change(called(14, *clock(9, 2)))
	g.w.after(20*time.Second, func() { g.show(called(15, *clock(9, 3))) })
	g.w.after(45*time.Second, func() { g.show(called(16, *clock(9, 4))) })
	g.w.after(3*workRead, func() {
		require.False(t, first.IsZero() || second.IsZero() || third.IsZero())
		require.Equal(t, first.Add(statusEvery), second)
		require.Equal(t, second.Add(statusEvery), third)
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAStepWithPartsThatWait has a step with parts or a call that no agent works on now. Its line still says when
// it started, and what the parts wait for.
func TestTheLineOfAStepWithPartsThatWait(t *testing.T) {
	for name, tt := range map[string]struct {
		step func(*engine.StepState)
		says string
	}{
		"for a person": {func(s *engine.StepState) {}, " · 0 of 3 done · started at "},
		"to start again": {func(s *engine.StepState) {
			s.Retries = &engine.Retries{Count: 2, Next: *clock(10, 0)}
		}, " · 0 of 3 done · I'll try 2 parts again from"},
		"for a try to stop": {func(s *engine.StepState) { s.Ending = 2 }, " · 0 of 3 done · waiting for 2 earlier tries to stop"},
	} {
		for _, kind := range []ir.StepKind{ir.KindForEach, ir.KindParallel, ir.KindWorkflow} {
			t.Run(name+" "+string(kind), func(t *testing.T) {
				g := goingAfter(t, false)
				g.change(func(run *inbox.RunDetail) {
					*run = with(*run, "implement", func(s *engine.StepState) {
						s.Kind, s.Agents, s.Of = kind, 0, 3
						tt.step(s)
					})
				})
				g.w.after(20*time.Minute, func() { require.Contains(t, g.last(), "~ Write the fix"+tt.says) })
				g.w.then(g.w.close)
				g.w.lives()
			})
		}
	}
}

// TestTheLineOfARunThatRefusesForASecond has reads fail for a few seconds between good ones, twice. The line keeps its
// claim and the message isn't edited. A read that no person may make takes the claim at once.
func TestTheLineOfARunThatRefusesForASecond(t *testing.T) {
	for name, tt := range map[string]struct {
		fault chattest.Fault
		stays bool
	}{
		"for a while":   {chattest.Refused, true},
		"for good":      {chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Forbidden}}, false},
		"a busy reader": {chattest.Unreadable, true},
	} {
		t.Run(name, func(t *testing.T) {
			g := goingAfter(t, false)
			g.change(called(14, *clock(9, 2)))
			var edits int32
			g.w.after(time.Second, func() { edits = g.edits.Load() })
			for range 2 {
				g.w.after(3*time.Minute, func() {
					g.w.Always("ReadRun", tt.fault)
					g.w.env.SignalWorkflow(engine.RunChangedSignal, nil)
				})
				g.w.after(10*time.Second, func() {
					if tt.stays {
						require.Contains(t, g.message(), g.started())
						require.Equal(t, edits, g.edits.Load())
					} else {
						require.NotContains(t, g.message(), g.started())
					}
					g.w.Always("ReadRun", chattest.Fault{})
					g.w.env.SignalWorkflow(engine.RunChangedSignal, nil)
				})
				g.w.after(time.Second, func() {
					require.Contains(t, g.message(), g.started())
					if tt.stays {
						require.Equal(t, edits, g.edits.Load())
					}
					edits = g.edits.Load()
				})
			}
			g.w.then(g.w.close)
			g.w.lives()
		})
	}
}

// TestTheLineOfAQuestionComesAtOnce has a line that doesn't claim that the work goes on change to another one at once.
func TestTheLineOfAQuestionComesAtOnce(t *testing.T) {
	g := goingAfter(t, false)
	g.change(func(run *inbox.RunDetail) { run.Stopping = true })
	g.w.after(5*time.Second, func() {
		require.Contains(t, g.message(), " · stopping")
		g.show(func(run *inbox.RunDetail) {
			run.Stopping = false
			*run = with(*run, "implement", func(s *engine.StepState) { s.Agents = 0 })
		})
	})
	g.w.after(time.Second, func() { require.Contains(t, g.message(), "Write the fix · waiting for an answer") })
	g.w.then(g.w.close)
	g.w.lives()
}

// TestNoProgressWithFullDetailAfterAnApproval has an approval whose note says that I'm on it, with the agent's own messages
// showing the work.
func TestNoProgressWithFullDetailAfterAnApproval(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.shows(func(run *inbox.RunDetail) { run.Detail = ir.DetailFull }) })
	p.then(func() { p.click(p.post(taskKey+"t1"), alice, "Approve"); p.approves("implement") })
	p.after(2*workRead, func() { p.shows(called(5, p.env.Now())) })
	p.after(2*workRead, func() {
		require.Equal(t, goAhead+"\n~ <@UALICE> approved. I'm on it.", p.shownWithLines()[0])
		require.Zero(t, lines(p.shownWithLines()))
	})
	p.then(p.close)
	p.lives()
}

// TestTheLineOfANewVisitStartsWithoutTheOldCount has the step start again before a read has a count for it.
func TestTheLineOfANewVisitStartsWithoutTheOldCount(t *testing.T) {
	g := goingAfter(t, false)
	g.w.after(20*time.Second, func() {
		g.show(func(run *inbox.RunDetail) {
			failed := *current(*run)
			failed.Status, failed.Ended = engine.StatusFailed, new(g.w.env.Now())
			run.Earlier = append(run.Earlier, failed)
			now := g.w.env.Now()
			*run = with(*run, "implement", func(s *engine.StepState) { s.Times, s.Since, s.ToolCalls = 2, &now, nil })
		})
	})
	g.w.after(5*time.Second, func() {
		shown := g.w.shownWithLines()
		require.Contains(t, shown[len(shown)-1], "\n~ Write the fix · started at ")
		require.NotContains(t, shown[len(shown)-1], "tool call")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkFollowsPastAWait has a post that says that I wait come after the work, and the run go on with an agent
// whose start no post says. The line is on my newest message all the while.
func TestTheLineOfTheWorkFollowsPastAWait(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.change(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "ci") })
	g.w.after(workRead, func() {
		require.Equal(t, g.line(" · took 1 minute · 14 tool calls"), g.last())
		require.Contains(t, g.message(), "Wait for the tests")
	})
	g.w.then(func() {
		g.show(func(run *inbox.RunDetail) {
			now := g.w.env.Now()
			*run = runs(ends(*run, "ci", engine.StatusSucceeded), "review", &now)
		})
	})
	g.w.after(20*time.Minute, func() {
		require.Contains(t, g.message(), "Wait for the tests")
		require.Equal(t, 1, lines(g.w.shownWithLines()))
		require.Contains(t, g.last(), "~ Review the fix · started at ")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkWaitsForTheMinuteWhenPartsFinish has an item of a step with parts finish every ten seconds. The
// message changes at most once a minute.
func TestTheLineOfTheWorkWaitsForTheMinuteWhenPartsFinish(t *testing.T) {
	g := goingAfter(t, false)
	var start int32
	g.w.after(time.Second, func() { start = g.edits.Load() })
	for i := range 180 {
		g.w.after(10*time.Second, func() {
			g.show(func(run *inbox.RunDetail) {
				*run = with(*run, "implement", func(s *engine.StepState) { s.Kind, s.Agents, s.Of, s.Done = ir.KindForEach, 1, 200, i })
			})
		})
	}
	g.w.after(time.Millisecond, func() {
		require.LessOrEqual(t, g.edits.Load()-start, int32(31), "30 minutes")
		require.Contains(t, g.last(), " of 200 done")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkStaysBlankWhileNobodyCanReadTheRun has messages of mine come while reads of the run are refused. None
// gets a claim that the work goes on.
func TestTheLineOfTheWorkStaysBlankWhileNobodyCanReadTheRun(t *testing.T) {
	for name, why := range map[string]chat.Reason{"for good": chat.Forbidden, "for a while": chat.Access} {
		t.Run(name, func(t *testing.T) {
			g := goingAfter(t, false)
			g.change(called(14, *clock(9, 2)))
			g.w.after(time.Second, func() {
				g.w.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: why}})
				g.w.env.SignalWorkflow(engine.RunChangedSignal, nil)
			})
			var edits int32
			g.w.after(2*time.Minute, func() {
				require.NotContains(t, g.message(), g.started())
				edits = g.edits.Load()
			})
			for range 5 {
				g.w.after(30*time.Second, func() { g.w.say(bob, "hello?") })
			}
			g.w.after(time.Second, func() {
				require.Equal(t, edits, g.edits.Load())
				require.NotContains(t, strings.Join(g.w.shownWithLines(), "\n"), g.started())
				g.w.Always("ReadRun", chattest.Fault{})
			})
			g.w.then(g.w.close)
			g.w.lives()
		})
	}
}

// TestTheLineOfAnApprovalDecidedBeforeItsPost has the inbox decide a second approval before the post for it goes out. The
// post comes later, and the line, once, is on it.
func TestTheLineOfAnApprovalDecidedBeforeItsPost(t *testing.T) {
	g := goingAfter(t, true)
	g.change(called(14, *clock(9, 2)))
	g.w.then(func() {
		g.w.Fail("Post", chattest.Refused)
		g.show(func(run *inbox.RunDetail) {
			now := g.w.env.Now()
			r := runs(ends(*run, "implement", engine.StatusSucceeded), "approve_plan", &now)
			r.Tasks = []inbox.TaskItem{{ID: "t2", Kind: engine.KindApproval, Title: "Again?", Step: "approve_plan"}}
			*run = r
		})
	})
	g.w.then(func() {
		g.show(func(run *inbox.RunDetail) {
			now := g.w.env.Now()
			r := runs(ends(*run, "approve_plan", engine.StatusSucceeded), "review", &now)
			r = with(r, "approve_plan", func(s *engine.StepState) { s.Ended = &now })
			r.Decisions = append(slices.Clone(r.Decisions), engine.TaskDecision{Task: "t2", Step: "approve_plan", Outcome: engine.OutcomeApproved})
			*run = r
		})
	})
	g.w.after(20*time.Minute, func() {
		require.Equal(t, 1, lines(g.w.shownWithLines()), "%q", g.w.shownWithLines())
		require.Contains(t, g.last(), "~ Review the fix · started at ")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAClickThatComesAfterTheRun has the run show an approval's answer before the click comes. One message has the
// line.
func TestTheLineOfAClickThatComesAfterTheRun(t *testing.T) {
	g := goingAfter(t, true)
	g.change(called(14, *clock(9, 2)))
	g.w.then(func() {
		g.show(func(run *inbox.RunDetail) {
			now := g.w.env.Now()
			r := runs(ends(*run, "implement", engine.StatusSucceeded), "approve_plan", &now)
			r.Tasks = []inbox.TaskItem{{ID: "t2", Kind: engine.KindApproval, Title: "Again?", Step: "approve_plan"}}
			*run = r
		})
	})
	var click chat.Event
	g.w.then(func() {
		click = g.w.Click(g.w.post(taskKey+"t2"), alice, "Approve")
		g.show(func(run *inbox.RunDetail) {
			now := g.w.env.Now()
			r := runs(ends(*run, "approve_plan", engine.StatusSucceeded), "review", &now)
			r = with(r, "approve_plan", func(s *engine.StepState) { s.Ended = &now })
			r.Decisions = append(slices.Clone(r.Decisions), engine.TaskDecision{Task: "t2", Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true})
			*run = r
		})
	})
	g.w.after(3*time.Second, func() { g.w.deliver(click) })
	g.w.after(20*time.Minute, func() {
		require.Equal(t, 1, lines(g.w.shownWithLines()), "%q", g.w.shownWithLines())
		require.Contains(t, g.last(), "~ Review the fix · started at ")
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkIsNotOnTheFirstMessage has the run work, and the thread post the first message itself. The first message
// has its own row, and no line.
func TestTheLineOfTheWorkIsNotOnTheFirstMessage(t *testing.T) {
	w := newWorld(t, wantsAChannel())
	w.env.OnActivity(w.activities.LoadThread, mock.Anything, mock.Anything, mock.Anything).Return(State{About: "fix it", Read: w.env.Now()}, nil)
	w.env.OnActivity(w.activities.Chosen, mock.Anything, mock.Anything).Return(func(context.Context, string) (Choice, error) { return Choice{Closed: true}, nil })
	w.after(0, func() { w.opened(Shows{Run: stubRun}) })
	w.after(2*workRead, func() {
		require.NotEmpty(t, w.Posts())
		for _, m := range w.Posts() {
			require.Empty(t, m.Post.After, "%q", drawnWithLine(m.Post))
		}
	})
	w.then(w.close)
	w.lives()
}

// TestTheLineOfAnEndStaysWhenNobodyCanReadTheRun has the work end, and then the run become unreadable. The line keeps how long
// the work took, and doesn't go back to claiming less.
func TestTheLineOfAnEndStaysWhenNobodyCanReadTheRun(t *testing.T) {
	both(t, func(t *testing.T, g *goingWorld) {
		g.change(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "ci") })
		g.w.after(workRead, func() {
			require.Equal(t, g.line(" · took 1 minute · 14 tool calls"), g.last())
			g.w.Always("ReadRun", chattest.Unreadable)
			g.w.env.SignalWorkflow(engine.RunChangedSignal, nil)
		})
		g.w.after(5*workRead, func() {
			require.Equal(t, g.line(" · took 1 minute · 14 tool calls"), g.last())
			g.w.Always("ReadRun", chattest.Fault{})
		})
		g.w.then(g.w.close)
		g.w.lives()
	})
}

// TestTheLineOfAnUnreadableRunAfterARestart has the thread restart, and then find that it may not read the run. It knows no
// names of steps yet, so the line has the step's own name, and the count it carried.
func TestTheLineOfAnUnreadableRunAfterARestart(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.then(func() { g.w.env.SetCurrentHistoryLength(continueAfter) })
	next := g.w.continues()
	g.w.again(*next, time.Second)
	g.w.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Forbidden}})
	g.w.after(2*workRead, func() {
		require.Equal(t, "~ implement · 14 tool calls", g.last())
		g.w.Always("ReadRun", chattest.Fault{})
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAnUnreadableRunStaysOffAMessageThatANewOneReplaced has a new message of mine come, late, while the thread can't
// read the run. The minute that ends later doesn't give the line back to the message before it.
func TestTheLineOfAnUnreadableRunStaysOffAMessageThatANewOneReplaced(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.after(time.Second, func() {
		g.w.Fail("Post", chattest.Limited(45*time.Second))
		g.show(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "review") })
	})
	g.w.after(time.Second, func() {
		g.w.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Access}})
		g.w.env.SignalWorkflow(engine.RunChangedSignal, nil)
	})
	g.w.after(3*workRead, func() {
		shown := g.w.shownWithLines()
		require.Contains(t, newest(shown), "Review the fix", "%q", shown)
		require.Equal(t, 0, lines(shown), "%q", shown)
		g.w.Always("ReadRun", chattest.Fault{})
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkKeepsTheCountThroughAMessage has a new message of mine come after the count, and a read that has no
// count. The line on the new message has the count and the time that the old one had.
func TestTheLineOfTheWorkKeepsTheCountThroughAMessage(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.after(time.Second, func() {
		g.show(func(run *inbox.RunDetail) {
			*run = about(*run, 1, []engine.ShownEvent{remark("alice", "Split this.", "1")})
			*run = with(*run, "implement", func(s *engine.StepState) { s.ToolCalls = nil })
		})
	})
	g.w.after(workRead, func() {
		require.Contains(t, g.message(), "Split this.")
		require.Equal(t, g.line(g.started()+" · 14 tool calls, the latest at 09:02 UTC"), g.last())
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAnEndLooksAtTheVisitThatTheMessageHas has a step that started again. The line ends with the visit that the
// message was about, and not with another of the same name.
func TestTheLineOfAnEndLooksAtTheVisitThatTheMessageHas(t *testing.T) {
	for name, followed := range map[string]bool{"the message saw the second visit": true, "the message saw the first": false} {
		t.Run(name, func(t *testing.T) {
			g := goingAfter(t, false)
			var again time.Time
			restart := func(run *inbox.RunDetail) {
				failed := *current(*run)
				failed.Status, failed.Ended = engine.StatusFailed, new(failed.Since.Add(5*time.Minute))
				run.Earlier = append(run.Earlier, failed)
				again = *failed.Ended
				*run = with(*run, "implement", func(s *engine.StepState) { s.Times, s.Since, s.Ended = 2, &again, nil })
			}
			end := func(run *inbox.RunDetail) {
				run.Status, run.Close = string(statusCanceled), new(again.Add(2*time.Minute))
			}
			want := " · took 5 minutes"
			if followed {
				g.w.then(func() { g.show(restart) })
				want = " · took 2 minutes"
				g.w.after(workRead, func() { g.show(func(*inbox.RunDetail) {}) })
				g.w.after(time.Second, func() { g.show(end) })
			} else {
				g.w.then(func() { g.show(func(run *inbox.RunDetail) { restart(run); end(run) }) })
			}
			g.w.then(g.w.close)
			g.w.lives()
			require.Equal(t, g.line(want), tail(strings.TrimSpace(g.message())))
		})
	}
}

// TestTheLineOfTheWorkShowsAHeldChangeAfterAnotherMessage has a change wait for the minute, and then a new message of mine
// come. The change that waits on the new message comes when its minute is over too.
func TestTheLineOfTheWorkShowsAHeldChangeAfterAnotherMessage(t *testing.T) {
	g := goingAfter(t, false)
	shownAt := map[string]time.Time{}
	in := g.w.OnPost
	g.w.OnPost = func(p chat.Post) {
		in(p)
		if text := drawnWithLine(p); strings.Contains(text, "\n~ Write the fix") {
			for _, n := range []string{"15", "16"} {
				if _, ok := shownAt[n]; !ok && strings.Contains(text, " · "+n+" tool calls") {
					shownAt[n] = g.w.env.Now()
				}
			}
		}
	}
	g.change(called(14, *clock(9, 2)))
	g.w.after(10*time.Second, func() { g.show(called(15, *clock(9, 3))) })
	g.w.after(5*time.Second, func() { g.w.say(bob, "hello?") })
	g.w.after(5*time.Second, func() { g.show(called(16, *clock(9, 4))) })
	g.w.after(3*workRead, func() {
		require.Len(t, shownAt, 2)
		require.Equal(t, shownAt["15"].Add(statusEvery), shownAt["16"])
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfTheWorkIgnoresAFailedReadOfTheConversation has a thread that still waits for an answer of the channel's agent
// while its run works. The run reads well, so a read of the conversation that fails leaves the line as it is.
func TestTheLineOfTheWorkIgnoresAFailedReadOfTheConversation(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.then(func() { g.w.env.SetCurrentHistoryLength(continueAfter) })
	next := g.w.continues()
	next.Asked, next.Turn = []Ask{{ID: "m1", Person: alice.ID, At: g.w.env.Now(), Turn: 1}}, 1
	g.w.again(*next, time.Second)
	var reads, quiet atomic.Int32
	in := g.w.OnPost
	g.w.OnPost = func(p chat.Post) {
		in(p)
		if text := drawnWithLine(p); strings.Contains(text, "\n~ Write the fix") && !strings.Contains(text, " · started at ") && !strings.Contains(text, " · took ") {
			quiet.Add(1)
		}
	}
	g.w.env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if info.ActivityType.Name == "ReadTalk" {
			reads.Add(1)
		}
	})
	g.w.Always("ReadTurns", chattest.Unreadable)
	g.w.after(time.Second, func() { g.show(called(15, *clock(9, 3))) })
	g.w.after(2*workRead, func() {
		require.Positive(t, reads.Load())
		require.Zero(t, quiet.Load(), "the line never stopped saying that the work goes on")
		require.Contains(t, g.message(), g.started())
		g.w.Always("ReadTurns", chattest.Fault{})
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestTheLineOfAnUnreadableRunLeavesAChangeToAnOlderMessage has a new message of mine take over while the thread can't read
// the run, and then a change to the note of the message before it. The minute that ends later doesn't bring the note back.
func TestTheLineOfAnUnreadableRunLeavesAChangeToAnOlderMessage(t *testing.T) {
	p := newPlanTalk(t, true)
	g := &goingWorld{t: t, w: p.world, head: goAhead, show: p.shows}
	var click chat.Event
	p.then(func() { click = p.Click(p.post(taskKey+"t1"), alice, "Approve"); p.approves("implement") })
	g.change(called(14, *clock(9, 2)))
	p.after(time.Second, func() {
		p.Fail("Post", chattest.Limited(45*time.Second))
		p.shows(func(run *inbox.RunDetail) { *run = moves(*run, "implement", fixed, "review") })
	})
	p.after(time.Second, func() {
		p.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Access}})
		p.env.SignalWorkflow(engine.RunChangedSignal, nil)
	})
	p.after(50*time.Second, func() { p.deliver(click) })
	p.after(workRead, func() {
		shown := p.shownWithLines()
		require.Equal(t, goAhead+"\n~ <@UALICE> approved.", shown[0], "%q", shown)
		p.Always("ReadRun", chattest.Fault{})
	})
	p.then(p.close)
	p.lives()
}

// TestTheLineOfTheWorkShowsAHeldChangeAfterARetry has a change wait for the minute, and a retry that shows at once before the
// minute is over. A change that comes after the retry waits for the minute since the retry, and no longer.
func TestTheLineOfTheWorkShowsAHeldChangeAfterARetry(t *testing.T) {
	g := goingAfter(t, false)
	var retried, held time.Time
	in := g.w.OnPost
	g.w.OnPost = func(p chat.Post) {
		in(p)
		switch text := drawnWithLine(p); {
		case strings.Contains(text, "\n~ Write the fix · I'll try again") && retried.IsZero():
			retried = g.w.env.Now()
		case strings.Contains(text, "\n~ Write the fix") && strings.Contains(text, "· 16 tool calls") && held.IsZero():
			held = g.w.env.Now()
		}
	}
	g.change(called(14, *clock(9, 2)))
	g.w.after(10*time.Second, func() { g.show(called(15, *clock(9, 3))) })
	g.w.after(10*time.Second, func() {
		next := g.w.env.Now().Add(4 * time.Minute)
		g.show(func(run *inbox.RunDetail) {
			*run = with(*run, "implement", func(s *engine.StepState) {
				s.Agents, s.ToolCalls, s.Retries = 0, nil, &engine.Retries{Count: 1, Next: next}
			})
		})
	})
	g.w.after(10*time.Second, func() {
		g.show(func(run *inbox.RunDetail) {
			*run = with(*run, "implement", func(s *engine.StepState) {
				s.Agents, s.ToolCalls = 1, &engine.ToolCalls{Count: 16, Latest: g.w.env.Now()}
			})
		})
	})
	g.w.after(5*workRead, func() {
		require.False(t, retried.IsZero() || held.IsZero())
		require.Equal(t, retried.Add(statusEvery), held)
	})
	g.w.then(g.w.close)
	g.w.lives()
}

// TestWhichReadTheThreadDependsOn has the read of the run count for a thread with a run, and the read of the conversation for
// one without, and only while a message waits for an answer.
func TestWhichReadTheThreadDependsOn(t *testing.T) {
	for name, tt := range map[string]struct {
		th   thread
		want bool
	}{
		"a run that can't be read":                     {thread{Run: "r", runUnread: true}, true},
		"a run, and a conversation that can't be read": {thread{Run: "r", talkUnread: true}, false},
		"no run, a conversation that can't be read":    {thread{Asked: []Ask{{ID: "m"}}, talkUnread: true}, true},
		"no run, a run that can't be read":             {thread{Asked: []Ask{{ID: "m"}}, runUnread: true}, false},
		"no run, the answer is lost":                   {thread{Asked: []Ask{{ID: "m", Lost: true}}, talkUnread: true}, false},
		"no run, nothing waits":                        {thread{talkUnread: true}, false},
	} {
		t.Run(name, func(t *testing.T) { require.Equal(t, tt.want, tt.th.unread()) })
	}
}

// TestTheLineOfTheWorkWithAConversationThatCantBeRead has a thread whose run works, and whose conversation with the agent
// fails to read. The run is read every minute, and the status line says what the run does.
func TestTheLineOfTheWorkWithAConversationThatCantBeRead(t *testing.T) {
	g := goingAfter(t, false)
	g.change(called(14, *clock(9, 2)))
	g.w.then(func() { g.w.env.SetCurrentHistoryLength(continueAfter) })
	next := g.w.continues()
	next.Asked, next.Turn = []Ask{{ID: "m1", Person: alice.ID, At: g.w.env.Now(), Turn: 1}}, 1
	g.w.again(*next, time.Second)
	var reads atomic.Int32
	g.w.env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if info.ActivityType.Name == "ReadRun" {
			reads.Add(1)
		}
	})
	g.w.Always("ReadTurns", chattest.Unreadable)
	g.w.after(time.Minute, g.w.showsStatus(statusWorking+"Write the fix"))
	g.w.after(30*time.Minute, func() {
		require.GreaterOrEqual(t, reads.Load(), int32(25))
		g.w.Always("ReadTurns", chattest.Fault{})
	})
	g.w.then(g.w.close)
	g.w.lives()
}
