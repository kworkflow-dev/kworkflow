package thread

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// Going is my newest message in the thread, except the first, and the line under it that says how the work goes. While the
// run works, whatever the message says, its line follows the step that the run works on (TestTheLineOfAStepThatStartsAgain).
type Going struct {
	Message string
	// Post is what the message shows without the line, as the last writer wanted it (TestTheLineOfTheWorkKeepsAnotherNote).
	Post chat.Post
	// Visit is the visit of the step that Line is about, and Calls and Latest the last count of its tool calls that a read had.
	Visit  string    `json:",omitempty"`
	Calls  int       `json:",omitempty"`
	Latest time.Time `json:",omitzero"`
	// Line is the line now on the message. State is what it claims: working, retrying, stopping or asking, or "" when it
	// claims nothing. Held says that the minute held back a change of the count or the times.
	Line   line      `json:",omitempty"`
	State  string    `json:",omitempty"`
	Held   bool      `json:",omitempty"`
	Edited time.Time `json:",omitzero"`
}

// handOver makes next my newest message, or none, and has the message before it show no line
// (TestTheLineOfTheWorkMovesToTheNewestMessage). The new message gets its line from the next read of the run.
func (t *thread) handOver(ctx workflow.Context, next *Going) {
	old := t.Going
	t.Going = next
	if old == nil {
		return
	}
	if next != nil {
		next.Visit, next.Calls, next.Latest = old.Visit, old.Calls, old.Latest
	}
	t.want(ctx, old.Message, withoutButtons(old.Post), t.cause)
}

// works says whether step is work, and not a wait for a person or an event.
func works(step *engine.StepState) bool {
	return step != nil && step.Kind != ir.KindApproval && step.Kind != ir.KindWaitEvent
}

// quiet is the name of the step and the last count, and claims nothing.
func (g *Going) quiet(run *inbox.RunDetail) line {
	name := g.Visit[:strings.LastIndex(g.Visit, "/")]
	if run != nil {
		name = named(run.Descriptions, name)
	}
	return append(line{raw(name)}, calls(g.Calls)...)
}

// ended is how long the step took and its count, or quiet when the run no longer has the step, or nothing when the message
// had no step.
func (g *Going) ended(run inbox.RunDetail) line {
	if g.Visit == "" {
		return nil
	}
	step := stepOf(slices.Concat(run.Earlier, run.Steps), func(s engine.StepState) bool { return s.Visit() == g.Visit })
	if step == nil {
		return g.quiet(&run)
	}
	next := line{raw(named(run.Descriptions, step.Name))}
	if end := cmp.Or(step.Ended, run.Close); end != nil && step.Since != nil {
		took := "under a minute"
		if d := end.Sub(*step.Since); d >= time.Minute {
			took = howLong(d)
		}
		next = append(next, raw(" · took "+took))
	}
	return append(next, calls(g.Calls)...)
}

func calls(n int) line {
	if n == 0 {
		return nil
	}
	return words(" · " + countOf(n, "tool call"))
}

// showGoing has the newest message say how the work of the run goes, or how it ended. It waits for a read that works, and
// has no line with detail: full, where the agent's own messages show the work and a count above them could differ from what
// they list (TestNoProgressWithFullDetail).
func (t *thread) showGoing(ctx workflow.Context, run inbox.RunDetail) {
	g := t.Going
	if g == nil || t.runUnread || run.Detail == ir.DetailFull {
		return
	}
	g.Held = false
	step := run.Current()
	if run.Close != nil || !works(step) {
		t.showLine(ctx, g, g.ended(run), "")
		return
	}
	at := workflow.Now(ctx)
	moved := step.Visit() != g.Visit
	if moved {
		g.Visit, g.Calls = step.Visit(), 0
	}
	now := *step
	if c := now.ToolCalls; now.Kind == ir.KindAgent && c != nil {
		g.Calls, g.Latest = c.Count, c.Latest
	}
	if now.ToolCalls == nil {
		now.ToolCalls = &engine.ToolCalls{Count: g.Calls, Latest: g.Latest}
	}
	next, state := line{raw(named(run.Descriptions, step.Name))}, "working"
	switch {
	case run.Stopping:
		next, state = append(append(next, raw(" · stopping")), calls(g.Calls)...), "stopping"
	case step.AsksSomeone():
		next, state = append(append(next, raw(" · waiting for an answer")), calls(g.Calls)...), "asking"
	default:
		if step.Retries != nil {
			state = "retrying"
		}
		next = append(next, progress(now, at)...)
	}
	// A new step or state shows at once. Anything else, a count, a time or the parts done, waits for the minute
	// (TestTheLineOfTheWorkChangesOnceAMinute).
	if !moved && state == g.State && at.Sub(g.Edited) < statusEvery {
		g.Held = true
		return
	}
	t.showLine(ctx, g, next, state)
}

// showLine puts next under the message of g, unless it is there.
func (t *thread) showLine(ctx workflow.Context, g *Going, next line, state string) {
	g.State = state
	if digestOf(next) == digestOf(g.Line) {
		return
	}
	g.Line, g.Edited = next, workflow.Now(ctx)
	t.want(ctx, g.Message, g.Post, t.cause)
}

// keepGoing takes the claim that the work goes on from the message when the thread can't read the run for unreadFor, as
// the status line goes, or at once when no read can work (TestTheLineOfARunThatNobodyCanRead). The next read that works
// has showGoing go on.
func (t *thread) keepGoing(ctx workflow.Context) {
	for workflow.Await(ctx, func() bool { g := t.Going; return t.runUnread && g != nil && g.State != "" }) == nil {
		g := t.Going
		if !t.denied {
			wait := max(t.failedAt.Add(unreadFor).Sub(workflow.Now(ctx)), 0)
			ok, err := workflow.AwaitWithTimeout(ctx, wait, func() bool { return !t.runUnread || t.Going != g })
			if err != nil {
				return
			}
			if ok {
				continue
			}
		}
		t.showLine(ctx, g, g.quiet(t.run), "")
	}
}

// keepHeld says the change that the minute held back when the minute is over, and not with the next read
// (TestTheLineOfTheWorkShowsAHeldChangeWhenTheMinuteIsOver).
func (t *thread) keepHeld(ctx workflow.Context) {
	for workflow.Await(ctx, func() bool { g := t.Going; return g != nil && g.Held }) == nil {
		g, edited := t.Going, t.Going.Edited
		if workflow.Sleep(ctx, max(edited.Add(statusEvery).Sub(workflow.Now(ctx)), 0)) != nil {
			return
		}
		t.decide = true
		// A change that the pass holds comes after an edit, whose time is new (TestTheLineOfTheWorkShowsAHeldChangeAfterARetry).
		_ = workflow.Await(ctx, func() bool { return t.Going != g || !g.Edited.Equal(edited) })
	}
}
