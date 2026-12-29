package slackbridge

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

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

// opening is a first message as Slack shows it, with [Stop] for its button.
func opening(p fakeslack.Post) string {
	out := strings.TrimPrefix(drawn(p.Blocks.BlockSet[:1]), "text ")
	if stopOn(p) != nil {
		out += "\n[Stop]"
	}
	return out
}

// TestTheFirstMessageOfAnIssueToPRRun pins the whole first message at each point of a run whose
// tests fail once, and every post, with one bridge and with a new bridge at each point.
func TestTheFirstMessageOfAnIssueToPRRun(t *testing.T) {
	const head, foot = "{b:issue #12: Fix the flaky test}\n", "\n\nRun ID: {c:" + stubRun + "}"
	planning := runs(issueToPR(), "plan", clock(9, 0))
	approving := runs(ends(planning, "plan", engine.StatusSucceeded), "approve_plan", clock(9, 5))
	approving.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	fixing := runs(ends(approving, "approve_plan", engine.StatusSucceeded), "implement", clock(9, 30))
	fixing.Decisions = []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved}}
	tests := runs(ends(fixing, "implement", engine.StatusSucceeded), "ci", clock(10, 0))
	checking := runs(ends(tests, "ci", engine.StatusSucceeded), "newer", clock(10, 15))
	between := ends(checking, "newer", engine.StatusTimedOut)
	refixing := with(runs(between, "implement", clock(10, 16)), "ci", func(s *engine.StepState) { s.Status = engine.StatusPending })
	refixing = with(refixing, "newer", func(s *engine.StepState) { s.Status = engine.StatusPending })
	refixing = with(refixing, "implement", func(s *engine.StepState) { s.Back = &engine.Return{From: "ci", Status: engine.StatusSucceeded} })
	retesting := runs(ends(refixing, "implement", engine.StatusSucceeded), "ci", clock(10, 40))
	reviewing := runs(ends(retesting, "ci", engine.StatusSucceeded), "review", clock(11, 0))
	asking := with(reviewing, "review", func(s *engine.StepState) { s.Agents = 0 })
	asking.Tasks = []inbox.TaskItem{approval("task/ask", "Which style?")}
	asking.Tasks[0].DeadlineAt = clock(12, 0)
	finished := ends(reviewing, "review", engine.StatusSucceeded)
	finished.Status, finished.Close = string(completed), new(time.Now())

	points := []struct {
		name string
		run  inbox.RunDetail
		want string
	}{
		{"no step yet", issueToPR(), "Starting.\n\n○ Write a plan\n○ Approve the plan\n○ Write the fix\n○ Wait for the tests\n○ Review the fix"},
		{"the plan", planning, "Now: {b:Write a plan}, since <09:00, or Jan 2 09:00 UTC>.\n\n▸ Write a plan\n○ Approve the plan\n○ Write the fix\n○ Wait for the tests\n○ Review the fix"},
		{"the approval", approving, "Waiting for a decision: {b:Approve the plan}, until <12:05, or Jan 2 12:05 UTC>. <Answer here: LINK>\n\n✓ Write a plan\n◷ Approve the plan\n○ Write the fix\n○ Wait for the tests\n○ Review the fix"},
		{"the fix", fixing, "Now: {b:Write the fix}, since <09:30, or Jan 2 09:30 UTC>.\n\n✓ Write a plan\n✓ Approve the plan\n▸ Write the fix\n○ Wait for the tests\n○ Review the fix"},
		{"the tests", tests, "Now: {b:Wait for the tests}, until <13:00, or Jan 2 13:00 UTC>.\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix\n◷ Wait for the tests\n○ Review the fix"},
		{"an unlisted step", checking, "Now: {b:Check for a newer commit}, until <13:15, or Jan 2 13:15 UTC>.\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix\n✓ Wait for the tests\n○ Review the fix"},
		{"between two steps", between, "Now: choosing what to do next.\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix\n✓ Wait for the tests\n○ Review the fix"},
		{"the second fix", refixing, "Now: {b:Write the fix} (2nd time), since <10:16, or Jan 2 10:16 UTC>.\n\n✓ Write a plan\n✓ Approve the plan\n▸ Write the fix · 2nd time\n○ Wait for the tests · to do again\n○ Review the fix"},
		{"the second tests", retesting, "Now: {b:Wait for the tests} (2nd time), until <13:40, or Jan 2 13:40 UTC>.\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix · ran 2 times\n◷ Wait for the tests · 2nd time\n○ Review the fix"},
		{"the review", reviewing, "Now: {b:Review the fix}, since <11:00, or Jan 2 11:00 UTC>.\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix · ran 2 times\n✓ Wait for the tests\n▸ Review the fix"},
		{"a question", asking, "Waiting for an answer: {b:Review the fix}, until <12:00, or Jan 2 12:00 UTC>. <Answer here: LINK>\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix · ran 2 times\n✓ Wait for the tests\n◷ Review the fix"},
		{"the end", finished, fmt.Sprintf("Done, <%s, or %s>.", finished.Close.UTC().Format("15:04"), fallback(*finished.Close)) +
			"\n\n✓ Write a plan\n✓ Approve the plan\n✓ Write the fix · ran 2 times\n✓ Wait for the tests\n✓ Review the fix"},
	}
	for _, restarts := range []bool{false, true} {
		t.Run(fmt.Sprintf("restarts=%t", restarts), func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}} })
			for _, point := range points {
				s.update(func() { s.details[stubRun] = point.run })
				for range 2 {
					if restarts {
						b = restart(b)
					}
					b.pollOnce(t.Context())
					b.settleUpdates(t)
				}
				posts := fs.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" })
				link := fmt.Sprintf("https://team.slack.com/archives/C1/p%s?thread_ts=%s&cid=C1", strings.ReplaceAll(posts[len(posts)-1].TS, ".", ""), posts[0].TS)
				want := head + strings.ReplaceAll(point.want, "LINK", link) + foot
				if point.run.Close == nil {
					want += "\n[Stop]"
				}
				require.Equal(t, want, opening(bridgeThreads(fs)[0]), point.name)
			}
			require.Equal(t, []string{
				ended("Shall I go ahead?", "Approved in the inbox."),
				"Approved. I'm on to the next step: Write the fix.",
				"Write the fix is done. I'm on to the next step: Wait for the tests. I'll wait until Jan 2 13:00 UTC at the latest.",
				"Wait for the tests is done. I'm on to the next step: Check for a newer commit. I'll wait until Jan 2 13:15 UTC at the latest.",
				"After Wait for the tests, I've gone back to Write the fix (2nd time).",
				"Write the fix is done. I'm on to Wait for the tests (2nd time). I'll wait until Jan 2 13:40 UTC at the latest.",
				"Wait for the tests is done. I'm on to the next step: Review the fix.",
				ended("Which style?", endedWithRun),
				"I'm done.",
			}, threadTexts(fs))
			require.Equal(t, len(points)-1+2, fs.updated(), "one change for each point after the first, and one for each task")
		})
	}
}

// TestTheFirstMessageAsText has what a notification and a screen reader get.
func TestTheFirstMessageAsText(t *testing.T) {
	_, fs := threadFor(t, runs(issueToPR(), "plan", clock(9, 0)))
	require.Equal(t, "*issue #12: Fix the flaky test*\nNow: *Write a plan*, since <!date^1893574800^{date_short} at {time}|Jan 2 09:00 UTC>.\n\n"+
		"▸ Write a plan\n○ Approve the plan\n○ Write the fix\n○ Wait for the tests\n○ Review the fix\n\nRun ID: "+stubRun, bridgeThreads(fs)[0].Text)
}

func TestAStepSaysWhenItTriesAgain(t *testing.T) {
	const at = "<!date^1893576600^{date_short} at {time}|Jan 2 09:30 UTC>"
	retries := func(n int) *engine.Retries { return &engine.Retries{Count: n, Next: *clock(9, 30)} }
	since := clock(9, 0)
	agent := engine.StepState{Name: "x", Kind: ir.KindAgent, Status: engine.StatusRunning, Times: 1, Since: since, Retries: retries(1)}
	second, fanOut := agent, engine.StepState{Name: "x", Kind: ir.KindForEach, Status: engine.StatusRunning, Times: 1, Since: since, Agents: 1, Of: 5, Done: 2}
	second.Times = 2
	ending := agent
	ending.Retries, ending.Ending = nil, 1
	parts := fanOut
	parts.Ending = 2
	one, several := fanOut, fanOut
	one.Retries, several.Retries = retries(1), retries(2)
	for name, tt := range map[string]struct {
		step      engine.StepState
		now, line string
	}{
		"an agent step":               {agent, "Trying again after a failure: *x*, " + at, "◷ x · trying again"},
		"it ends its last agent":      {ending, "Wrapping up my last try: *x*, since <!date^1893574800^{date_short} at {time}|Jan 2 09:00 UTC>", "◷ x · wrapping up my last try"},
		"on its second time":          {second, "Trying again after a failure: *x* (2nd time), " + at, "◷ x · 2nd time, trying again"},
		"one part":                    {one, "Now: *x*, since <!date^1893574800^{date_short} at {time}|Jan 2 09:00 UTC>, trying 1 part again from " + at, "▸ x · 2 of 5 done"},
		"parts end their last agents": {parts, "Now: *x*, since <!date^1893574800^{date_short} at {time}|Jan 2 09:00 UTC>, making sure 2 agents stopped", "▸ x · 2 of 5 done"},
		"several parts":               {several, "Now: *x*, since <!date^1893574800^{date_short} at {time}|Jan 2 09:00 UTC>, trying 2 parts again from " + at, "▸ x · 2 of 5 done"},
	} {
		var run inbox.RunDetail
		run.Steps = []engine.StepState{tt.step}
		require.Equal(t, tt.now, now(run).mrkdwn(), name)
		require.Equal(t, tt.line, checklist(run)[0].mrkdwn(), name)
	}
}

// TestTheToolCallsOfTheAgentsAtWork has the line under what the run does now.
func TestTheToolCallsOfTheAgentsAtWork(t *testing.T) {
	const latest = ", the latest <!date^1893576600^{date_short} at {time}|Jan 2 09:30 UTC>."
	calls := func(n int) *engine.ToolCalls { return &engine.ToolCalls{Count: n, Latest: *clock(9, 30)} }
	agent := engine.StepState{Name: "x", Kind: ir.KindAgent, Status: engine.StatusRunning, Agents: 1}
	fanOut := engine.StepState{Name: "x", Kind: ir.KindForEach, Status: engine.StatusRunning, Agents: 3, Of: 5}
	for name, tt := range map[string]struct {
		change func(*inbox.RunDetail, *engine.StepState)
		want   string
	}{
		"one agent":             {func(_ *inbox.RunDetail, s *engine.StepState) { s.ToolCalls = calls(17) }, "17 tool calls" + latest},
		"one call":              {func(_ *inbox.RunDetail, s *engine.StepState) { s.ToolCalls = calls(1) }, "1 tool call" + latest},
		"no calls":              {func(_ *inbox.RunDetail, s *engine.StepState) { s.ToolCalls = &engine.ToolCalls{} }, ""},
		"unknown":               {func(*inbox.RunDetail, *engine.StepState) {}, ""},
		"several agents":        {func(_ *inbox.RunDetail, s *engine.StepState) { *s = fanOut; s.ToolCalls = calls(23) }, "3 agents at work, with 23 tool calls" + latest},
		"the last of several":   {func(_ *inbox.RunDetail, s *engine.StepState) { *s = fanOut; s.Agents, s.ToolCalls = 1, calls(9) }, "1 agent at work, with 9 tool calls" + latest},
		"it waits for a person": {func(_ *inbox.RunDetail, s *engine.StepState) { s.Agents, s.ToolCalls = 0, calls(17) }, ""},
		"the run is stopping":   {func(r *inbox.RunDetail, s *engine.StepState) { r.Stopping, s.ToolCalls = true, calls(17) }, ""},
	} {
		var run inbox.RunDetail
		step := agent
		tt.change(&run, &step)
		run.Steps = []engine.StepState{step}
		require.Equal(t, tt.want, toolCalls(run).mrkdwn(), name)
	}
}

// TestToolCallsChangeTheFirstMessageOnceAMinute polls an agent that makes a call every 5 seconds. Then
// a read fails, the agent gets a new turn and waits for a person, and its step starts again.
func TestToolCallsChangeTheFirstMessageOnceAMinute(t *testing.T) {
	run := runs(issueToPR(), "implement", clock(9, 30))
	s, b, fs, _ := newStub(t)
	now := time.Now()
	b.updates.now = func() time.Time { return now }
	const unknown = -1
	poll := func(run inbox.RunDetail, calls int) string {
		now = now.Add(5 * time.Second)
		s.open(with(run, "implement", func(s *engine.StepState) {
			if calls == 0 {
				s.ToolCalls = &engine.ToolCalls{}
			} else if calls != unknown {
				s.ToolCalls = &engine.ToolCalls{Count: calls, Latest: *clock(9, 31)}
			}
		}))
		b.pollOnce(t.Context())
		b.settleUpdates(t)
		line, _, _ := strings.Cut(strings.SplitN(bridgeThreads(fs)[0].Text, "\n", 4)[2], ",")
		return line
	}
	require.Empty(t, poll(run, 0))
	before := fs.updated()
	for i := range 120 {
		poll(run, i+1)
	}
	require.Equal(t, 10, fs.updated()-before, "ten minutes of work")

	require.Equal(t, "120 tool calls", poll(run, 120))
	for range 12 {
		require.Equal(t, "120 tool calls", poll(run, unknown), "a read failed")
	}
	require.Equal(t, "133 tool calls", poll(run, 133), "a good read")
	for range 23 {
		require.Equal(t, "133 tool calls", poll(run, unknown), "reads fail")
	}
	require.Empty(t, poll(run, unknown), "reads failed for two minutes")
	require.Equal(t, "160 tool calls", poll(run, 160), "the first good read")
	require.Empty(t, poll(run, 0), "a new turn")
	require.Equal(t, "3 tool calls", poll(run, 3), "its first calls")
	require.Equal(t, "1 tool call", poll(run, 1), "another turn")
	require.Empty(t, poll(with(run, "implement", func(s *engine.StepState) { s.Agents = 0 }), unknown), "a question")
	require.Equal(t, "2 tool calls", poll(run, 2), "the answer")
	require.Empty(t, poll(with(run, "implement", func(s *engine.StepState) { s.Times++ }), unknown), "a new visit")
}

// TestToolCallsGiveWay has 120 runs whose tool calls change every minute, while Slack takes the changes
// and while it refuses them. A step's end shows as fast as with one run.
func TestToolCallsGiveWay(t *testing.T) {
	for name, refusal := range map[string]error{"taken": nil, "refused": errors.New("internal_error")} {
		t.Run(name, func(t *testing.T) {
			now := time.Now()
			var ended time.Time
			changed := map[*thread]bool{}
			c := newUpdates(func(_ context.Context, th *thread, _ string, p threadPost) error {
				if p.shown == "end" {
					ended = now
					return nil
				}
				changed[th] = true
				return refusal
			})
			c.now = func() time.Time { return now }
			threads := make([]*thread, 120)
			for i := range threads {
				threads[i] = newThread(fmt.Sprint("run/team-a/w/", i), "C1", fmt.Sprint("1.", i))
				threads[i].first, threads[i].shown = threads[i].ts, "work"
			}
			for second := range 600 {
				if second%60 == 0 {
					for _, th := range threads {
						c.want(t.Context(), th, th.ts, threadPost{shown: fmt.Sprint("work", callsMark, second)})
					}
				}
				c.settle(t.Context())
				now = now.Add(time.Second)
			}
			require.Len(t, changed, 120, "each run gets its turn")
			for _, th := range threads {
				at := now
				ended = time.Time{}
				c.want(t.Context(), th, th.ts, threadPost{shown: "end"})
				for range 3 {
					c.settle(t.Context())
					now = now.Add(time.Second)
				}
				require.False(t, ended.IsZero())
				require.LessOrEqual(t, ended.Sub(at), updateSpacing)
			}
		})
	}
}

// TestARefusalHoldsBackOnlyWhatSlackRefused has Slack refuse a step's end in one thread, and tool calls in
// another whose step ends meanwhile.
func TestARefusalHoldsBackOnlyWhatSlackRefused(t *testing.T) {
	now := time.Now()
	begin := now
	one, two := newThread("run/team-a/w/1", "C1", "1.1"), newThread("run/team-a/w/2", "C1", "1.2")
	two.first, two.shown = two.ts, "work"
	taken := map[string]time.Duration{}
	var c *updates
	c = newUpdates(func(ctx context.Context, th *thread, _ string, p threadPost) error {
		switch {
		case th == one && now.Sub(begin) < updateRetry:
			return errors.New("internal_error")
		case strings.Contains(p.shown, callsMark):
			c.want(ctx, two, two.ts, threadPost{shown: "end"})
			return errors.New("internal_error")
		}
		taken[th.ts] = now.Sub(begin)
		return nil
	})
	c.now = func() time.Time { return now }
	c.want(t.Context(), one, one.ts, threadPost{shown: "end"})
	c.want(t.Context(), two, two.ts, threadPost{shown: "work" + callsMark + "1"})
	for range 15 {
		c.settle(t.Context())
		now = now.Add(time.Second)
	}
	require.Equal(t, map[string]time.Duration{one.ts: updateRetry, two.ts: 2 * updateSpacing}, taken)
}

// TestToolCallsAreMarked compares the first message before and after a tool call, and after a step.
func TestToolCallsAreMarked(t *testing.T) {
	shown := func(run inbox.RunDetail) string { return firstMessage(run, time.Time{}, "").shown }
	run := runs(issueToPR(), "implement", clock(9, 30))
	calls := with(run, "implement", func(s *engine.StepState) { s.ToolCalls = &engine.ToolCalls{Count: 1, Latest: *clock(9, 31)} })
	require.NotEqual(t, shown(run), shown(calls))
	require.True(t, onlyCalls(shown(run), shown(calls)))
	require.False(t, onlyCalls(shown(calls), shown(ends(run, "implement", engine.StatusSucceeded))))
}

// TestAStoppingRunAsksNothing has a decision that is still open while the run stops.
func TestAStoppingRunAsksNothing(t *testing.T) {
	run := runs(issueToPR(), "approve_plan", clock(9, 0))
	run.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	b, fs := threadFor(t, run)
	b.settleUpdates(t)
	require.Contains(t, bridgeThreads(fs)[0].Text, "|Answer here>")
	run.Stopping = true
	b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], run)
	b.settleUpdates(t)
	require.Contains(t, bridgeThreads(fs)[0].Text, "\nStopping.\n")
}

// TestTheLinkAsText has the link to a decision as a notification gets it.
func TestTheLinkAsText(t *testing.T) {
	text := bits{raw("x "), {Text: "Answer here", URL: "https://team.slack.com/archives/C1/p11?thread_ts=1.0&cid=C1"}}.mrkdwn()
	require.Equal(t, "x <https://team.slack.com/archives/C1/p11?thread_ts=1.0&amp;cid=C1|Answer here>", text)
}

// threadFor is a bridge that opened a thread for run.
func threadFor(t *testing.T, run inbox.RunDetail) (*Bridge, *fakeSlack) {
	s, b, fs, _ := newStub(t)
	s.open(run)
	b.pollOnce(t.Context())
	return b, fs
}

func TestARowOfTheChecklist(t *testing.T) {
	run := inbox.RunDetail{
		Decisions: []engine.TaskDecision{{Step: "late", Outcome: engine.OutcomeTimedOut}}}
	for want, step := range map[string]engine.StepState{
		"▸ x · 3 of 5 done, 1 failed": {Status: engine.StatusRunning, Kind: ir.KindForEach, Agents: 1, Times: 1, Of: 5, Done: 3, Failed: 1},
		"▸ x · 2nd time, 0 of 2 done": {Status: engine.StatusRunning, Kind: ir.KindParallel, Times: 2, Of: 2},
		"▸ x":                         {Status: engine.StatusRunning, Kind: ir.KindWorkflow, Times: 1},
		"✗ x · 4 of 5 done, 1 failed": {Status: engine.StatusSucceeded, Times: 1, Of: 5, Done: 4, Failed: 1},
		"– x · skipped":               {Status: engine.StatusSkipped},
		"– x · stopped":               {Status: engine.StatusCanceled, Times: 1},
		"– x · nothing came":          {Status: engine.StatusTimedOut, Kind: ir.KindWaitEvent, Times: 1},
		"✗ x · ran out of time":       {Status: engine.StatusTimedOut, Kind: ir.KindAgent, Times: 1},
		"✗ x · the answer was no":     {Status: engine.StatusRejected, Kind: ir.KindApproval, Times: 1},
		"✗ late · nobody answered":    {Name: "late", Status: engine.StatusRejected, Kind: ir.KindApproval, Times: 1},
		"✓ x · ran 2 times":           {Status: engine.StatusSucceeded, Kind: ir.KindAgent, Times: 2},
		"✓ x":                         {Status: engine.StatusSucceeded, Kind: ir.KindApproval, Times: 2},
		"✗ x · failed":                {Status: engine.StatusFailed, Times: 3},
		"○ x · to do again":           {Status: engine.StatusPending, Times: 1},
		"○ &lt;!here&gt;":             {Name: "<!here>", Status: engine.StatusPending},
	} {
		if step.Name == "" {
			step.Name = "x"
		}
		run.Steps = []engine.StepState{step}
		require.Equal(t, want, checklist(run)[0].mrkdwn())
	}
}

// TestTheChecklistOfAClosedRun has the rows a run didn't reach, for each way it can end.
func TestTheChecklistOfAClosedRun(t *testing.T) {
	const finished = "Done|✓ a · ran 2 times|– b · not needed again|– c · not needed"
	const stopped = "|✓ a · ran 2 times|○ b · not reached again|○ c"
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
			{Name: "b", Status: engine.StatusPending, Times: 1}, {Name: "c", Status: engine.StatusPending}}
		tt.end(&run)
		var got strings.Builder
		for _, b := range howClosed(run)[:len(howClosed(run))-2] {
			got.WriteString(b.Text)
		}
		for _, row := range checklist(run) {
			got.WriteString("|" + row.mrkdwn())
		}
		require.Equal(t, tt.want, got.String(), name)
	}

	gaveUp := inbox.RunDetail{Status: statusFailed, FailedStep: "ci",
		Steps: []engine.StepState{{Name: "ci", Kind: ir.KindWaitEvent, Status: engine.StatusTimedOut, Times: 1}}}
	require.Equal(t, "✗ ci · nothing came", checklist(gaveUp)[0].mrkdwn(), "a wait whose timeout failed the run")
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
	for _, l := range checklist(run) {
		rows = append(rows, l.mrkdwn())
	}
	require.Len(t, rows, 24)
	require.Equal(t, []string{"✓ 5 more done", "✗ s5 · failed", "✓ 13 more done, – 1 more passed by", "✓ s20"}, rows[:4])
	require.Equal(t, "▸ s30", rows[13])
	require.Equal(t, []string{"○ s39", "○ 10 more to do"}, rows[22:])
	run.Close = clock(9, 0)
	require.Equal(t, "○ 10 more not reached", checklist(run)[23].mrkdwn())
}

// TestSetbacks has the post for each way a run went back or went on after a failure.
func TestSetbacks(t *testing.T) {
	for want, back := range map[string]engine.Return{
		"After Review the fix, I've gone back to Write the fix.":                     {From: "review", Status: engine.StatusSucceeded},
		"Review the fix failed, so I've gone back to Write the fix.":                 {From: "review", Status: engine.StatusFailed},
		"Review the fix ran out of time, so I've gone back to Write the fix.":        {From: "review", Status: engine.StatusTimedOut},
		"1 of 2 failed in Review the fix, so I've gone back to Write the fix.":       {From: "review", Status: engine.StatusSucceeded, Failed: 1, Of: 2},
		"The answer to Approve the plan was no, so I've gone back to Write the fix.": {From: "approve_plan", Status: engine.StatusRejected},
		"": {From: "approve_plan", Status: engine.StatusReplied},
	} {
		run := with(runs(issueToPR(), "implement", clock(9, 0)), "implement", func(s *engine.StepState) { s.Back = &back })
		_, fs := threadFor(t, run)
		require.Equal(t, want, strings.Join(threadTexts(fs), "\n"))
	}

	failedAt := func(step string, current string) inbox.RunDetail {
		return runs(ends(runs(issueToPR(), step, clock(9, 0)), step, engine.StatusFailed), current, clock(9, 30))
	}
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want []string
	}{
		"a failure the run goes on from":  {failedAt("review", "newer"), []string{"Review the fix failed. I'm on to the next step: Check for a newer commit. I'll wait until Jan 2 12:30 UTC at the latest."}},
		"a failure of an unlisted step":   {failedAt("newer", "review"), []string{"Check for a newer commit failed. I'm on to the next step: Review the fix."}},
		"a failure the end tells":         {ends(runs(issueToPR(), "review", clock(9, 0)), "review", engine.StatusFailed), nil},
		"nothing came, which is no error": {runs(ends(runs(issueToPR(), "ci", clock(9, 0)), "ci", engine.StatusTimedOut), "review", clock(9, 30)), []string{"I'm on to the next step: Review the fix."}},
		"items that failed": {
			with(runs(issueToPR(), "review", clock(9, 30)), "ci", func(s *engine.StepState) {
				s.Kind, s.Status, s.Times, s.Ended, s.Of, s.Done, s.Failed = ir.KindForEach, engine.StatusSucceeded, 1, clock(9, 20), 5, 3, 2
			}),
			[]string{"2 of 5 failed in Wait for the tests. I'm on to the next step: Review the fix."},
		},
	} {
		b, fs := threadFor(t, tt.run)
		restart(b).pollOnce(t.Context())
		require.Equal(t, tt.want, threadTexts(fs), name)
	}
}

// TestTheEndWaitsForARefusedLine ends a run in the poll that shows a failure, and Slack refuses
// the line about the failure. The end comes after the line, or alone at the last try.
func TestTheEndWaitsForARefusedLine(t *testing.T) {
	end := ends(runs(ends(runs(issueToPR(), "plan", clock(9, 0)), "plan", engine.StatusFailed), "review", clock(9, 5)), "review", engine.StatusSucceeded)
	end.Status, end.Close = string(completed), new(time.Now())
	const line, last = "Write a plan failed, and I went on.", "I'm done."
	for polls, want := range map[int][]string{1: {line, last}, maxCloseTries: {last}} {
		s, b, fs, _ := newStub(t)
		s.open(end)
		fs.refuse(func(p fakeslack.Post) bool { return p.Text == line })
		for range polls {
			require.Empty(t, threadTexts(fs))
			b.pollOnce(t.Context())
		}
		fs.refuse(nil)
		b.pollOnce(t.Context())
		require.Equal(t, want, threadTexts(fs))
	}
}

// TestADecisionTheThreadCannotTake posts where the decision is, since the thread shows no task.
func TestADecisionTheThreadCannotTake(t *testing.T) {
	run := runs(issueToPR(), "approve_plan", clock(9, 0))
	run.Elsewhere = true
	b, fs := threadFor(t, run)
	restart(b).pollOnce(t.Context())
	line := "I'm waiting for a decision: *Approve the plan*. Nobody can give it in this channel, so give it in the inbox."
	require.Equal(t, []string{line}, threadTexts(fs))

	_, fs = threadFor(t, with(run, "approve_plan", func(s *engine.StepState) { s.MessagesTo = "plan" }))
	require.Equal(t, []string{line + "\n\nNot ready to decide? Reply here with a question or a change, and I'll go back to *Write a plan*."}, threadTexts(fs))
}

// TestNothingOldShowsUpAsNew has a run that went back and failed a step long before the bridge
// started, with no thread, and with a thread from 0.38.1, which posted no news. A step that
// fails while no bridge runs still gets its line.
func TestNothingOldShowsUpAsNew(t *testing.T) {
	long := func(hours int) *time.Time { return new(time.Now().Add(-time.Duration(hours) * time.Hour)) }
	run := runs(ends(runs(issueToPR(), "plan", long(9)), "plan", engine.StatusFailed), "implement", long(8))
	run = with(run, "implement", func(s *engine.StepState) {
		s.Times, s.Back = 2, &engine.Return{From: "ci", Status: engine.StatusSucceeded}
	})
	require.NotEqual(t, firstMessage(run, *long(1), "").shown, firstMessage(run, *long(2), "").shown, "an upgraded bridge writes down when its news began")
	for _, upgraded := range []bool{false, true} {
		s, b, fs, _ := newStub(t)
		s.open(run)
		b.pollOnce(t.Context())
		if upgraded {
			fs.Mu.Lock()
			delete(fs.Posts[0].Metadata.EventPayload, "shown")
			delete(fs.Posts[0].Metadata.EventPayload, "newsSince")
			fs.Posts[0].Metadata.EventPayload["since"] = float64(long(10).Unix())
			fs.Mu.Unlock()
		}
		for range 2 {
			b = restart(b)
			b.pollOnce(t.Context())
			b.settleUpdates(t)
		}
		require.Empty(t, threadTexts(fs))
		s.open(runs(with(run, "implement", func(s *engine.StepState) {
			s.Status, s.Agents, s.Ended = engine.StatusFailed, 0, new(time.Now().Add(time.Second))
		}), "review", new(time.Now().Add(time.Second))))
		b = restart(b)
		b.started = time.Now().Add(time.Hour)
		b.pollOnce(t.Context())
		require.Equal(t, []string{"Write the fix failed. I'm on to the next step: Review the fix."}, threadTexts(fs))
	}
}

// TestAStuckUpdateHoldsUpNothing holds Slack's answer to a change of the first message while the
// run fails a step and asks a person. Both posts come, and so does the latest state once Slack
// answers.
func TestAStuckUpdateHoldsUpNothing(t *testing.T) {
	b, fs := threadFor(t, runs(issueToPR(), "plan", clock(9, 0)))
	begun, release, over := make(chan struct{}), make(chan struct{}), make(chan struct{})
	update := b.updates.update
	calls := 0
	b.updates.update = func(ctx context.Context, th *thread, ts string, p threadPost) error {
		if calls++; calls == 1 {
			close(begun)
			<-release
		}
		return update(ctx, th, ts, p)
	}
	next := func(run inbox.RunDetail) {
		b.updates.mu.Lock()
		b.updates.wait = time.Time{}
		b.updates.mu.Unlock()
		b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], run)
	}
	next(runs(ends(runs(issueToPR(), "plan", clock(9, 0)), "plan", engine.StatusSucceeded), "implement", clock(9, 5)))
	go func() { defer close(over); b.updates.settle(t.Context()) }()
	<-begun
	asking := runs(ends(runs(issueToPR(), "plan", clock(9, 0)), "plan", engine.StatusFailed), "approve_plan", clock(9, 5))
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	next(asking)
	require.Equal(t, []string{"Write a plan is done. I'm on to the next step: Write the fix.", "Write a plan failed, and I went on.", "Shall I go ahead?"}, threadTexts(fs))
	close(release)
	<-over
	b.settleUpdates(t)
	require.Contains(t, bridgeThreads(fs)[0].Text, "Waiting for a decision: *Approve the plan*")
	require.Equal(t, 2, fs.updated())
}

// TestAChangeSlackRefuses is refused for ten minutes, while the run fails a step, asks and ends.
// The thread gets each post, the tries thin out, and the last state shows at the end.
func TestAChangeSlackRefuses(t *testing.T) {
	b, fs := threadFor(t, runs(issueToPR(), "plan", clock(9, 0)))
	now := time.Now()
	b.updates.now = func() time.Time { return now }
	tries := 0
	update := b.updates.update
	b.updates.update = func(context.Context, *thread, string, threadPost) error { tries++; return errors.New("internal_error") }
	see := func(run inbox.RunDetail) {
		b.sync(t.Context(), "C1", stubRun, b.threads[stubRun], run)
		b.updates.settle(t.Context())
	}
	after := runs(ends(runs(issueToPR(), "plan", clock(9, 0)), "plan", engine.StatusFailed), "implement", clock(9, 5))
	for range 600 {
		see(after)
		now = now.Add(time.Second)
	}
	require.Equal(t, 6, tries, "10, 20, 40, 80, 160 and 320 seconds apart")
	require.Equal(t, []string{"Write a plan failed. I'm on to the next step: Write the fix."}, threadTexts(fs))
	end := ends(after, "implement", engine.StatusSucceeded)
	end.Status, end.Close = string(completed), new(time.Now())
	see(end)
	require.Equal(t, "I'm done.", last(threadTexts(fs)))
	b.updates.update = update
	now = now.Add(time.Hour)
	b.updates.settle(t.Context())
	require.Contains(t, bridgeThreads(fs)[0].Text, "\nDone, ")
	require.Nil(t, stopOn(bridgeThreads(fs)[0]))
}

// TestALimitedChangeWaits gets 429 for a change. No other change goes out before Slack's second
// is over, and changes are two seconds apart.
func TestALimitedChangeWaits(t *testing.T) {
	var at []time.Duration
	var out error = &slack.RateLimitedError{RetryAfter: 5 * time.Second}
	c := newUpdates(nil)
	begin := time.Now()
	now := begin
	c.now = func() time.Time { return now }
	c.update = func(context.Context, *thread, string, threadPost) error {
		at = append(at, now.Sub(begin))
		err := out
		out = nil
		return err
	}
	one, two := newThread("run/team-a/w/1", "C1", "1.1"), newThread("run/team-a/w/2", "C1", "1.2")
	c.want(t.Context(), one, one.ts, threadPost{shown: "a"})
	c.want(t.Context(), two, two.ts, threadPost{shown: "a"})
	for range 20 {
		c.settle(t.Context())
		now = now.Add(time.Second)
	}
	require.Equal(t, []time.Duration{0, 5 * time.Second, 7 * time.Second}, at)
	c.want(t.Context(), one, one.ts, threadPost{shown: "a"})
	c.settle(t.Context())
	require.Len(t, at, 3, "the same message is no change")
	c.want(t.Context(), one, one.ts, threadPost{shown: "b"})
	require.True(t, c.forget(one))
	require.False(t, c.forget(two))
}

// TestALimitWithNoWait gets a 429 that asks for no wait. The change isn't tried again at once.
func TestALimitWithNoWait(t *testing.T) {
	tries := 0
	c := newUpdates(func(context.Context, *thread, string, threadPost) error {
		tries++
		return &slack.RateLimitedError{}
	})
	now := time.Now()
	c.now = func() time.Time { return now }
	c.want(t.Context(), newThread(stubRun, "C1", "1.1"), "1.1", threadPost{shown: "a"})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.Equal(t, updateSpacing, c.settle(ctx))
	require.Equal(t, 1, tries)
}

// TestTheFirstMessageOfAnOlderBridge has other words and no digest. The new bridge changes it
// once.
func TestTheFirstMessageOfAnOlderBridge(t *testing.T) {
	b, fs := threadFor(t, runs(issueToPR(), "plan", clock(9, 0)))
	fs.Mu.Lock()
	fs.Posts[0].Text = "I've started on issue #12."
	delete(fs.Posts[0].Metadata.EventPayload, "shown")
	fs.Mu.Unlock()
	for range 2 {
		b = restart(b)
		b.pollOnce(t.Context())
		b.settleUpdates(t)
	}
	require.Contains(t, bridgeThreads(fs)[0].Text, "Now: *Write a plan*")
	require.Equal(t, 1, fs.updated())
	require.Empty(t, threadTexts(fs))
}
