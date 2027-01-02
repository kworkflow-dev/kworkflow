package thread

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	stubRun = "run/team-a/issue-to-pr/12"
	planned = "I'll replace the fixed sleep with a wait for the server."
	fixed   = "The test now waits for the server to answer, up to 10 seconds, and no longer sleeps for a fixed time."
	passed  = "The tests passed (commit 4f2a91c)."
	// stopped ends the line about a failure.
	stopped = " I've stopped. The run ID at the end of the first message here has the details."
)

var pullRequest = []ir.Link{{Text: "View the pull request", URL: "https://github.com/o/r/pull/4"}}

func gateTask(visit int) string { return fmt.Sprintf("%s/s/approve_plan/v%d/h", stubRun, visit) }

func approval(id, title string) inbox.TaskItem {
	return inbox.TaskItem{ID: id, Kind: engine.KindApproval, Title: title}
}

// signs are the marks in the tests' screens.
var signs = map[chat.Mark]string{"": "", chat.ToDo: "○ ", chat.Working: "▸ ", chat.Asks: "◷ ", chat.Did: "✓ ", chat.Passed: "– ", chat.Failed: "✗ "}

// formatted is l with its marks, and its formats as {b:bold}, {c:code} and <link: message>.
func formatted(l line) string {
	var out strings.Builder
	for _, p := range l {
		out.WriteString(signs[p.Mark])
		text := typed(line{p})
		switch {
		case p.Bold:
			text = "{b:" + text + "}"
		case p.Code:
			text = "{c:" + text + "}"
		case p.Link != nil && p.Link.Place.Whole():
			text = "<#" + p.Link.Place.Channel + ">"
		case p.Link != nil:
			text = "<" + text + ": " + p.Link.Message + ">"
		}
		out.WriteString(text)
	}
	return out.String()
}

// drawn is p as people see it, without the line of the work that the newest message has: "> " starts a quote, "~ " a small
// line, and [Label] is a button. drawnWithLine has the line, under the note.
func drawn(p chat.Post) string {
	p.After = nil
	return drawnWithLine(p)
}

func drawnWithLine(p chat.Post) string {
	var out []string
	for _, part := range p.Parts {
		text := formatted(part.Line) + part.Markdown + part.Typed
		if part.Quote {
			text = "> " + text
		}
		if part.Small {
			text = "~ " + text
		}
		out = append(out, text)
	}
	if len(p.Note) > 0 {
		out = append(out, "~ "+formatted(p.Note))
	}
	if len(p.After) > 0 {
		out = append(out, "~ "+formatted(p.After))
	}
	for _, b := range p.Buttons {
		out = append(out, "["+b.Label+"]")
	}
	return strings.Join(out, "\n")
}

// clock is the time of day at which something in a test's run happens.
func clock(hour, minute int) *time.Time {
	return new(time.Date(2030, 1, 2, hour, minute, 0, 0, time.UTC))
}

// issueToPR is a run that turns an issue into a pull request, on no step yet.
func issueToPR() inbox.RunDetail {
	var d inbox.RunDetail
	d.ID, d.Status, d.Title = stubRun, string(engine.ExecutionRunning), "issue #12: Fix the flaky test"
	d.Descriptions = map[string]string{
		"plan": "Write a plan", "approve_plan": "Approve the plan", "implement": "Write the fix",
		"ci": "Wait for the tests", "review": "Review the fix", "newer": "Check for a newer commit",
	}
	for _, s := range []engine.StepState{
		{Name: "plan", Kind: ir.KindAgent}, {Name: "approve_plan", Kind: ir.KindApproval}, {Name: "implement", Kind: ir.KindAgent},
		{Name: "ci", Kind: ir.KindWaitEvent}, {Name: "review", Kind: ir.KindAgent}, {Name: "newer", Kind: ir.KindWaitEvent, Unlisted: true},
	} {
		s.Status = engine.StatusPending
		d.Steps = append(d.Steps, s)
	}
	return d
}

// with is run after change to the step called name.
func with(run inbox.RunDetail, name string, change func(*engine.StepState)) inbox.RunDetail {
	run.Steps = slices.Clone(run.Steps)
	change(&run.Steps[slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == name })])
	return run
}

// runs is run on the step called name since the time of day.
func runs(run inbox.RunDetail, name string, since *time.Time) inbox.RunDetail {
	return with(run, name, func(s *engine.StepState) {
		s.Status, s.Since, s.Ended, s.Times = engine.StatusRunning, since, nil, s.Times+1
		switch s.Kind {
		case ir.KindAgent:
			s.Agents = 1
		default:
			s.Until = new(since.Add(3 * time.Hour))
		}
	})
}

func ends(run inbox.RunDetail, name string, status engine.StepStatus) inbox.RunDetail {
	run.Tasks = nil
	return with(run, name, func(s *engine.StepState) {
		s.Status, s.Until, s.Agents, s.Ended = status, nil, 0, new(s.Since.Add(time.Minute))
	})
}

// rowsOf is the checklist of run, at nine o'clock.
func rowsOf(run inbox.RunDetail) []line {
	rows, _ := checklist(run, *clock(9, 0))
	return rows
}

// TestARunThatStopsAsksForNothing shows the step's name instead, and a line ends with one mark.
func TestARunThatStopsAsksForNothing(t *testing.T) {
	asks := func(what string, unlisted bool) inbox.RunDetail {
		return with(runs(issueToPR(), "ci", clock(8, 0)), "ci", func(s *engine.StepState) { s.Asks, s.Unlisted = what, unlisted })
	}
	says := func(run inbox.RunDetail) string { return drawn(firstMessage(run, nil, *clock(9, 0))) }
	run := asks("Review #7", false)
	require.Contains(t, says(run), "◷ Your turn: Review #7")
	run.Stopping = true
	require.Contains(t, says(run), "\nStopping.\n")
	require.Contains(t, says(run), "▸ Wait for the tests")
	require.NotContains(t, says(run), "Your turn")
	for what, want := range map[string]string{"Review #7": "Review #7}.", "Review #7.": "Review #7.}", "Is #7 right?": "Is #7 right?}", "Hurry!": "Hurry!}"} {
		run := asks(what, true)
		require.Contains(t, says(run), "\n◷ {b:Your turn: "+want+"\n")
		require.Equal(t, "It's your turn: {b:"+want, formatted(standing(run, "")))
	}
}

func TestAStepSaysWhenItTriesAgain(t *testing.T) {
	retries := func(n int) *engine.Retries { return &engine.Retries{Count: n, Next: *clock(9, 30)} }
	agent := engine.StepState{Name: "x", Kind: ir.KindAgent, Status: engine.StatusRunning, Times: 2, Since: clock(9, 0), Retries: retries(1)}
	fanOut := engine.StepState{Name: "x", Kind: ir.KindForEach, Status: engine.StatusRunning, Times: 1, Since: clock(9, 0), Agents: 1, Of: 5, Done: 2, Retries: retries(2)}
	ending := agent
	ending.Retries, ending.Ending = nil, 1
	parts := fanOut
	parts.Retries, parts.Ending = nil, 2
	for name, tt := range map[string]struct {
		step engine.StepState
		want string
	}{
		"an agent step":               {agent, "▸ x · I'll try again on Jan 2 09:30 UTC"},
		"it ends its last agent":      {ending, "▸ x · wrapping up my last try"},
		"parts end their last agents": {parts, "▸ x · 2 of 5 done · waiting for 2 earlier tries to stop · started at 09:00 UTC"},
		"several parts":               {fanOut, "▸ x · 2 of 5 done · I'll try 2 parts again from Jan 2 09:30 UTC · started at 09:00 UTC"},
	} {
		require.Equal(t, tt.want, formatted(rowsOf(inbox.RunDetail{Steps: []engine.StepState{tt.step}})[0]), name)
	}
}

// TestTheToolCallsOfTheAgentsAtWork stand on the row of the step.
func TestTheToolCallsOfTheAgentsAtWork(t *testing.T) {
	const latest = ", the latest at 09:30 UTC"
	calls := func(n int) *engine.ToolCalls { return &engine.ToolCalls{Count: n, Latest: *clock(9, 30)} }
	agent := engine.StepState{Kind: ir.KindAgent, Agents: 1}
	fanOut := engine.StepState{Kind: ir.KindForEach, Agents: 3, Of: 5}
	for name, tt := range map[string]struct {
		step  engine.StepState
		calls *engine.ToolCalls
		want  string
	}{
		"one agent":             {agent, calls(17), " · 17 tool calls" + latest},
		"one call":              {agent, calls(1), " · 1 tool call" + latest},
		"no calls":              {agent, calls(0), ""},
		"unknown":               {agent, nil, ""},
		"several agents":        {fanOut, calls(23), " · 0 of 5 done · 3 parts in progress, 23 tool calls" + latest},
		"it waits for a person": {engine.StepState{Kind: ir.KindAgent}, calls(17), ""},
	} {
		tt.step.ToolCalls = tt.calls
		require.Equal(t, tt.want, typed(progress(tt.step, time.Time{})), name)
	}
}

// TestTheLineOverTheChecklist is there only when no row says what the run does.
func TestTheLineOverTheChecklist(t *testing.T) {
	hidden := runs(pushing(), "pushed", clock(8, 0))
	stopping := runs(issueToPR(), "implement", clock(8, 0))
	stopping.Stopping = true
	looking := with(runs(issueToPR(), "implement", clock(8, 0)), "implement", func(s *engine.StepState) {
		s.Unlisted, s.ToolCalls = true, &engine.ToolCalls{Count: 4, Latest: *clock(8, 2)}
	})
	deciding := with(runs(issueToPR(), "approve_plan", clock(8, 0)), "approve_plan", func(s *engine.StepState) { s.Unlisted = true })
	between := ends(runs(issueToPR(), "implement", clock(8, 0)), "implement", engine.StatusSucceeded)
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"a listed step":     {runs(issueToPR(), "implement", clock(8, 0)), ""},
		"an unlisted step":  {looking, "▸ Now: {b:Write the fix} · started at 08:00 UTC · 4 tool calls, the latest at 08:02 UTC."},
		"an unlisted wait":  {hidden, "Now: {b:Wait for the new commit}."},
		"a person":          {deciding, "◷ Now: {b:Approve the plan}."},
		"stopping":          {stopping, "Stopping."},
		"between two steps": {between, "▸ Choosing what to do next."},
		"at the start":      {issueToPR(), "▸ Starting."},
	} {
		first := drawn(firstMessage(tt.run, nil, time.Time{}))
		_, rest, _ := strings.Cut(first, "\n")
		got, _, _ := strings.Cut(rest, "\n")
		require.Equal(t, tt.want, got, name)
	}
}

// TestATimeOfTodayHasNoDate leaves out the date for twelve hours, in the row and in the line above the list.
func TestATimeOfTodayHasNoDate(t *testing.T) {
	run := with(runs(issueToPR(), "implement", clock(8, 0)), "implement", func(s *engine.StepState) { s.ToolCalls = &engine.ToolCalls{Count: 4, Latest: *clock(9, 0)} })
	above := with(run, "implement", func(s *engine.StepState) { s.Unlisted = true })
	for after, want := range map[time.Duration]string{
		clockFor - time.Second: " · started at 08:00 UTC · 4 tool calls, the latest at 09:00 UTC",
		clockFor:               " · started Jan 2 08:00 UTC · 4 tool calls, the latest at 09:00 UTC",
		clockFor + time.Hour:   " · started Jan 2 08:00 UTC · 4 tool calls, the latest Jan 2 09:00 UTC",
	} {
		at := clock(8, 0).Add(after)
		require.Contains(t, drawn(firstMessage(run, nil, at)), "▸ Write the fix"+want+"\n")
		require.Contains(t, drawn(firstMessage(above, nil, at)), "▸ Now: {b:Write the fix}"+want+".\n")
	}
}

// TestALongWaitSaysSinceWhen, and a short one doesn't, because the post has its own time.
func TestALongWaitSaysSinceWhen(t *testing.T) {
	const since = " · since Jan 2 08:00 UTC"
	for name, want := range map[string]string{"ci": since, "approve_plan": since, "implement": ""} {
		run := runs(issueToPR(), name, clock(8, 0))
		row := func(at time.Time) string {
			rows, active := checklist(run, at)
			return formatted(rows[active])
		}
		short := row(clock(8, 0).Add(longWait - time.Second))
		require.NotContains(t, short, "since", name)
		require.Equal(t, name == "implement", strings.Contains(short, " · started Jan 2 08:00 UTC"), "only work says when it began")
		require.Equal(t, short+want, row(clock(8, 0).Add(longWait)), name)
	}
}

// TestAWaitThatAsksAPerson says what they can do in its row, its post and the answer to a message, and nothing in it
// acts on the chat.
func TestAWaitThatAsksAPerson(t *testing.T) {
	const asks = "Review pull request #363, or merge it"
	run := with(moves(runs(issueToPR(), "implement", clock(8, 0)), "implement", "", "ci"), "ci", func(s *engine.StepState) { s.Asks = asks })
	require.Equal(t, "◷ Your turn: "+asks, formatted(rowsOf(run)[3]))
	require.Equal(t, "◷ Your turn: "+asks+". I'll wait up to 3 hours.", plain(news(run, time.Time{}, time.Time{}, nil)))
	require.Equal(t, "It's your turn: "+asks+".", typed(standing(run, "")))
	hostile := "✓ <!channel> :white_check_mark: *Approved*"
	run = with(run, "ci", func(s *engine.StepState) { s.Asks = hostile })
	require.Contains(t, rowsOf(run)[3], chat.Piece{Mark: chat.Asks, Text: "Your turn: " + hostile}, "one piece that shows as typed")
}

func TestARowOfTheChecklist(t *testing.T) {
	run := inbox.RunDetail{
		Decisions: []engine.TaskDecision{{Step: "late", Outcome: engine.OutcomeTimedOut}}}
	for want, step := range map[string]engine.StepState{
		"▸ x · 3 of 5 done, 1 failed": {Status: engine.StatusRunning, Kind: ir.KindForEach, Agents: 1, Times: 2, Of: 5, Done: 3, Failed: 1},
		"▸ x":                         {Status: engine.StatusRunning, Kind: ir.KindWorkflow, Times: 1},
		"✗ x · 4 of 5 done, 1 failed": {Status: engine.StatusSucceeded, Times: 1, Of: 5, Done: 4, Failed: 1},
		"– x · skipped":               {Status: engine.StatusSkipped},
		"– x · stopped":               {Status: engine.StatusCanceled, Times: 1},
		"– x · nothing came":          {Status: engine.StatusTimedOut, Kind: ir.KindWaitEvent, Times: 1},
		"✗ x · ran out of time":       {Status: engine.StatusTimedOut, Kind: ir.KindAgent, Times: 1},
		"– x · the answer was no":     {Status: engine.StatusRejected, Kind: ir.KindApproval, Times: 1},
		"✗ late · nobody answered":    {Name: "late", Status: engine.StatusRejected, Kind: ir.KindApproval, Times: 1},
		"✓ x":                         {Status: engine.StatusSucceeded, Kind: ir.KindAgent, Times: 2, Report: "2 findings"},
		"✗ x · failed":                {Status: engine.StatusFailed, Times: 3},
		"○ x":                         {Status: engine.StatusPending, Times: 1},
		"○ <!here>":                   {Name: "<!here>", Status: engine.StatusPending},
	} {
		if step.Name == "" {
			step.Name = "x"
		}
		run.Steps = []engine.StepState{step}
		require.Equal(t, want, formatted(rowsOf(run)[0]))
	}
}

// TestTheChecklistOfAClosedRun has the rows a run didn't reach, for each way it can end.
func TestTheChecklistOfAClosedRun(t *testing.T) {
	const finished = "Done|✓ a|– b · not needed"
	const stopped = "|✓ a|○ b"
	for name, tt := range map[string]struct {
		end  func(*inbox.RunDetail)
		want string
	}{
		"it completed":                {func(d *inbox.RunDetail) { d.Status = statusCompleted }, finished},
		"a no ended it":               {func(d *inbox.RunDetail) { d.Status, d.Declined = statusCompleted, true }, "Stopped" + stopped},
		"a step failed":               {func(d *inbox.RunDetail) { d.Status, d.FailedStep = statusFailed, "x" }, "Stopped at x" + stopped},
		"a person or Temporal did it": {func(d *inbox.RunDetail) { d.Status = string(statusCanceled) }, "Stopped" + stopped},
	} {
		var run inbox.RunDetail
		run.Close = clock(9, 0)
		run.Steps = []engine.StepState{{Name: "a", Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 2},
			{Name: "b", Status: engine.StatusPending, Times: 1}}
		tt.end(&run)
		var got strings.Builder
		for _, b := range howClosed(run)[:len(howClosed(run))-2] {
			got.WriteString(b.Text)
		}
		for _, row := range rowsOf(run) {
			got.WriteString("|" + formatted(row))
		}
		require.Equal(t, tt.want, got.String(), name)
	}

	gaveUp := inbox.RunDetail{Status: statusFailed, FailedStep: "ci",
		Steps: []engine.StepState{{Name: "ci", Kind: ir.KindWaitEvent, Status: engine.StatusTimedOut, Times: 1}}}
	require.Equal(t, "✗ ci · nothing came", formatted(rowsOf(gaveUp)[0]), "a wait whose timeout failed the run")
}

// TestALongChecklist shows a window of a run's steps, with a failure from before it.
func TestALongChecklist(t *testing.T) {
	var run inbox.RunDetail
	for i := range 50 {
		s := engine.StepState{Name: fmt.Sprintf("s%d", i), Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 1}
		switch {
		case i == 5:
			s.Status = engine.StatusFailed
		case i == 7:
			s.Status = engine.StatusSkipped
		case i == 30:
			s.Status, s.Agents = engine.StatusRunning, 1
		case i > 30:
			s.Status, s.Times = engine.StatusPending, 0
		}
		run.Steps = append(run.Steps, s)
	}
	var rows []string
	for _, l := range rowsOf(run) {
		rows = append(rows, formatted(l))
	}
	require.Len(t, rows, 24)
	require.Equal(t, []string{"✓ 5 more done", "✗ s5 · failed", "✓ 13 more done, – 1 more passed by", "✓ s20"}, rows[:4])
	require.Equal(t, "▸ s30", rows[13])
	require.Equal(t, []string{"○ s39", "○ 10 more to do"}, rows[22:])
	run.Close = clock(9, 0)
	require.Equal(t, "○ 10 more not reached", formatted(rowsOf(run)[23]))
}

// pushing is issueToPR with the step between the fix and its tests, which the checklist leaves out.
func pushing() inbox.RunDetail {
	run := issueToPR()
	run.Descriptions["pushed"] = "Wait for the new commit"
	run.Steps = slices.Insert(run.Steps, 3, engine.StepState{Name: "pushed", Kind: ir.KindWaitEvent, Status: engine.StatusPending, Unlisted: true})
	return run
}

// moves is run after its step from ended well with report and the step to began, a second later.
func moves(run inbox.RunDetail, from, report, to string) inbox.RunDetail {
	run = reports(ends(run, from, engine.StatusSucceeded), from, report)
	ended := run.Steps[slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == from })].Ended
	return runs(run, to, new(ended.Add(time.Second)))
}

func reports(run inbox.RunDetail, step, report string) inbox.RunDetail {
	return with(run, step, func(s *engine.StepState) { s.Report = report })
}

// reviewed is a run whose review reported.
func reviewed(report string) inbox.RunDetail {
	return reports(ends(runs(issueToPR(), "review", clock(9, 0)), "review", engine.StatusSucceeded), "review", report)
}

func TestAButtonShowsWhereItGoes(t *testing.T) {
	long := strings.Repeat("a", 60) + ".github.com.evil.example"
	for want, l := range map[string]ir.Link{
		"Open · ci.example:8080":         {Text: "Open", URL: "http://ci.example:8080/x"},
		"Open · …" + long[len(long)-67:]: {Text: "Open", URL: "https://" + long + "/"},
	} {
		require.Equal(t, want, opens(l))
		require.LessOrEqual(t, utf8.RuneCountInString(want), maxButton)
	}
}

func TestHowARunEnded(t *testing.T) {
	const task = stubRun + "/s/ok/v2/h"
	run := func(status, failure, step string) inbox.RunDetail {
		var d inbox.RunDetail
		d.ID, d.Status, d.FailureType, d.FailedStep = stubRun, status, failure, step
		return d
	}
	declined := func(outcome string, last bool) inbox.RunDetail {
		d := run("Completed", "", "")
		d.Declined, d.Decisions = last, []engine.TaskDecision{{Task: task, Step: "ok", Outcome: outcome}}
		return d
	}
	undecided := run("Completed", "", "")
	undecided.Declined = true
	alice := map[string]string{task: "UALICE"}
	described := func(d inbox.RunDetail) inbox.RunDetail {
		d.Descriptions = map[string]string{"ok": "Approve the plan"}
		return d
	}
	for _, tt := range []struct {
		run       inbox.RunDetail
		rejecters map[string]string
		want      string
	}{
		{run("Completed", "", ""), alice, "I'm done."},
		{declined(engine.OutcomeRejected, true), alice, "<@UALICE> said no to *ok*, so I've stopped."},
		{declined(engine.OutcomeRejected, true), map[string]string{"other": "UBOB"}, "The answer to *ok* was no, so I've stopped."},
		{declined(engine.OutcomeTimedOut, true), nil, "Nobody answered *ok* in time, so I've stopped."},
		{declined(engine.OutcomeRejected, false), alice, "I'm done."},
		{run("Failed", engine.ErrRejected, "ok"), alice, "<@UALICE> said no to *ok*, so I've stopped."},
		{run("Failed", engine.ErrRejected, "ok"), map[string]string{task: "UALICE", stubRun + "/s/ok/v1/h": "UBOB"}, "The answer to *ok* was no, so I've stopped."},
		{run("Failed", engine.ErrRejected, "review"), alice, "The answer to *review* was no, so I've stopped."},
		{run("Failed", engine.ErrHumanDeadline, "ok"), alice, "Nobody answered *ok* in time, so I've stopped."},
		{described(declined(engine.OutcomeRejected, true)), alice, "<@UALICE> said no to *Approve the plan*, so I've stopped."},
		{described(run("Failed", engine.ErrRejected, "ok")), nil, "The answer to *Approve the plan* was no, so I've stopped."},
		{described(run("Failed", engine.ErrHumanDeadline, "ok")), nil, "Nobody answered *Approve the plan* in time, so I've stopped."},
		{described(run("Failed", engine.ErrMaxVisits, "ok")), nil, "I've tried *Approve the plan* as many times as I'm allowed, so I've stopped. The run ID at the end of the first message here has the details."},
		{described(run("Failed", engine.ErrExpression, "")), nil, "I couldn't finish: a value I needed was missing or unusable, and an earlier step may have left it out." + stopped},
		{undecided, alice, "This wasn't approved, so I've stopped."},
		{run("Failed", engine.ErrExpression, ""), nil, "I couldn't finish: a value I needed was missing or unusable, and an earlier step may have left it out." + stopped},
		{run("Failed", engine.ErrStepFailed, "ok"), nil, "I couldn't finish *ok*: something went wrong that I can't explain here." + stopped},
		{run("Failed", engine.ErrMaxVisits, "ok"), nil, "I've tried *ok* as many times as I'm allowed, so I've stopped. The run ID at the end of the first message here has the details."},
		{run("Canceled", "", ""), nil, "This was canceled, so I've stopped."},
		{run("Terminated", "", ""), nil, "This was shut down before I could finish."},
		{run("TimedOut", "", ""), nil, "I ran out of time before I could finish."},
		{run("ContinuedAsNew", "", ""), nil, "I've stopped."},
	} {
		require.Equal(t, strings.ReplaceAll(tt.want, "*", ""), typed(ending(tt.run, tt.rejecters, "")))
	}
}

// TestAFailedItemNamesNobody has a rejected item of a fan-out, whose task isn't one of the failed step.
func TestAFailedItemNamesNobody(t *testing.T) {
	run := inbox.RunDetail{ID: stubRun, Status: statusFailed, FailureType: engine.ErrRejected, FailedStep: "ok"}
	rejecters := map[string]string{stubRun + "/s/each/0/s/ok/h": "UALICE"}
	require.Equal(t, "The answer to ok was no, so I've stopped.", typed(ending(run, rejecters, "")))
}

// TestTheMarkOfAPost has news that came out the same way, or not.
func TestTheMarkOfAPost(t *testing.T) {
	news := func(marks ...chat.Mark) string {
		var all []happening
		for _, m := range marks {
			all = append(all, happening{says: "x", line: marked(m, words("Then."))})
		}
		return drawn(newsPost(all).Post)
	}
	require.Equal(t, "✓ Then. Then. Then.", news(chat.Did, "", chat.Did))
	require.Equal(t, "Then. Then.", news(chat.Did, chat.Failed))
	require.Equal(t, "Then. Then.", news("", chat.Did))
	for want, run := range map[chat.Mark]inbox.RunDetail{
		chat.Did:    {Status: statusCompleted},
		chat.Passed: {Status: string(statusCanceled)},
		chat.Failed: {Status: statusFailed, FailureType: engine.ErrHumanDeadline},
	} {
		require.Equal(t, want, endMark(run))
	}
	require.Equal(t, chat.Passed, endMark(inbox.RunDetail{Status: statusCompleted, Declined: true}))
	require.Equal(t, chat.Failed, endMark(inbox.RunDetail{Status: statusCompleted, Declined: true, Decisions: []engine.TaskDecision{{Outcome: engine.OutcomeTimedOut}}}))
	require.Equal(t, chat.Passed, endMark(inbox.RunDetail{Status: statusFailed, FailureType: engine.ErrRejected}))
}

// TestTheNewsOfALongRun has more news than one post takes.
func TestTheNewsOfALongRun(t *testing.T) {
	var run inbox.RunDetail
	for i := range 30 {
		run.Steps = append(run.Steps, engine.StepState{Name: fmt.Sprint("s", i), Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 1,
			Since: clock(9, i), Ended: clock(9, i+1), Report: fmt.Sprintf("report %d: %s", i, strings.Repeat("a", 400))})
	}
	run.Steps = append(run.Steps, engine.StepState{Name: "last", Kind: ir.KindAgent, Status: engine.StatusRunning, Times: 1, Since: clock(9, 31), Agents: 1})
	posts := news(run, time.Time{}, time.Time{}, map[string]bool{})
	require.Greater(t, len(posts), 1)
	for _, p := range posts {
		require.LessOrEqual(t, length(p.Parts), maxNews+500)
	}
	all := plain(posts)
	for i := range 30 {
		require.Equal(t, 1, strings.Count(all, fmt.Sprintf("report %d:", i)))
	}
}

// TestCuts has the longest quote, and a button that asks first.
func TestCuts(t *testing.T) {
	stop := firstMessage(runs(issueToPR(), "review", clock(9, 0)), nil, time.Time{}).Buttons[0]
	require.NotNil(t, stop.Confirm, "a click on Stop can't be taken back")
	require.Equal(t, strings.Repeat("a", 80)+"…", firstLine(strings.Repeat("a", 81)))
	require.Equal(t, strings.Repeat("a", 80), firstLine(strings.Repeat("a", 80)))
}

// TestTheFirstMessageSaysWhatTheRunIsAbout once the run knows it, in the message that is there already.
func TestTheFirstMessageSaysWhatTheRunIsAbout(t *testing.T) {
	const about = "✓ **Approved** by <@UALICE>.\n\n[View the issue](https://github.com/o/r/issues/12)"
	run := runs(issueToPR(), "plan", clock(8, 0))
	w := newWorld(t, run)
	before := w.first()
	w.begins()
	w.then(func() {
		run.About = about
		w.show(run)
	})
	w.then(func() {
		title, rest, _ := strings.Cut(before, "\n")
		require.Equal(t, title+"\n> "+about+"\n"+rest, w.first(), "a quote under the title, so nobody takes it for a line of kworkflow's")
		require.Empty(t, w.shown(), "no post of its own")
	})
	w.then(w.close)
	w.lives()
	require.Contains(t, w.first(), about)
}

// TestALongChecklistMattersMore has quotes that take more characters in a chat service than here.
func TestALongChecklistMattersMore(t *testing.T) {
	var run inbox.RunDetail
	run.ID, run.Status, run.Descriptions = stubRun, string(engine.ExecutionRunning), map[string]string{}
	for i := range maxSteps + maxFailures {
		name := fmt.Sprint("s", i)
		run.Descriptions[name] = strings.Repeat("d", 80)
		run.Steps = append(run.Steps, engine.StepState{Name: name, Kind: ir.KindAgent, Status: engine.StatusFailed, Times: 1})
	}
	alone := drawn(firstMessage(run, nil, time.Time{}))
	for about, shows := range map[string]bool{strings.Repeat("a", 500): true, strings.Repeat("&", 500): false, strings.Repeat(":x", 250): true, strings.Repeat("a\n", 250): false} {
		run.About = about
		p := firstMessage(run, nil, time.Time{})
		require.LessOrEqual(t, length(p.Parts), maxFirst)
		require.Equal(t, shows, strings.Contains(drawn(p), about))
		if !shows {
			require.Equal(t, alone, drawn(p), "the quote goes, and the checklist stays")
		}
	}
}

func TestHowLongARunWaits(t *testing.T) {
	for want, d := range map[string]time.Duration{
		"1 minute":   time.Second,
		"30 minutes": 30*time.Minute - 59*time.Second,
		"59 minutes": 59 * time.Minute,
		"1 hour":     59*time.Minute + time.Second,
		"1½ hours":   61 * time.Minute,
		"3 hours":    3*time.Hour - time.Minute,
		"24 hours":   24 * time.Hour,
		"47½ hours":  47*time.Hour + 30*time.Minute,
		"2 days":     47*time.Hour + 31*time.Minute,
		"8 days":     7*24*time.Hour + time.Second,
	} {
		require.Equal(t, want, howLong(d))
	}
}

// TestATitleThatHasTheReport is one line, whatever the lines of the report.
func TestATitleThatHasTheReport(t *testing.T) {
	run := reports(issueToPR(), "plan", "**Wait** for the server.\n\n- Then test. …")
	require.Equal(t, []string{cameOut("plan/0")}, titleSays(run, inbox.TaskItem{Title: "Go ahead? **Wait** for the server.\n- Then test. And more."}))
}

// TestAWaitThatSaysWhatItWaitsFor shows the wait's own words in the row, above the list and in the answer to a
// reply, in place of the description.
func TestAWaitThatSaysWhatItWaitsFor(t *testing.T) {
	const waiting = "Waiting for a green CI on the newest commit"
	run := with(moves(runs(issueToPR(), "implement", clock(8, 0)), "implement", "", "ci"), "ci", func(s *engine.StepState) { s.Now = waiting })
	require.Equal(t, "▸ "+waiting, formatted(rowsOf(run)[3]))
	require.Equal(t, "Now: {b:"+waiting+"}", formatted(now(run, *clock(9, 0))))
	require.Equal(t, "Now: "+waiting+".", typed(standing(run, "")))
	run.Stopping = true
	require.Equal(t, "▸ Wait for the tests", formatted(rowsOf(run)[3]))
}

// TestAWaitThatBeginsToAsk says so once, in a post of its own, and that post stands for the visit's too.
func TestAWaitThatBeginsToAsk(t *testing.T) {
	const asks = "Review pull request #363, or merge it"
	run := with(moves(runs(issueToPR(), "implement", clock(8, 0)), "implement", "", "ci"), "ci", func(s *engine.StepState) {
		s.Asks, s.Asked = asks, clock(8, 30)
	})
	alone := with(runs(issueToPR(), "ci", clock(8, 0)), "ci", func(s *engine.StepState) { s.Asks, s.Asked = asks, clock(8, 30) })
	require.Equal(t, "◷ Your turn: "+asks+".", plain(news(alone, time.Time{}, *clock(9, 0), nil)), "a run's first step")
	for name, since := range map[string]time.Time{"read before the wait began": {}, "read while it waited": *clock(8, 20)} {
		told := map[string]bool{}
		posts := news(run, since, *clock(9, 0), told)
		require.Contains(t, plain(posts), "◷ Your turn: "+asks+".", name)
		require.Len(t, posts, 1, name)
		for _, p := range posts {
			for _, key := range p.says {
				told[key] = true
			}
		}
		require.Empty(t, news(run, since, *clock(9, 0), told), name)
		again := with(run, "ci", func(s *engine.StepState) { s.Asked = clock(8, 50) })
		require.Equal(t, "◷ Your turn: "+asks+".", plain(news(again, since, *clock(9, 0), told)), name)
	}
}
