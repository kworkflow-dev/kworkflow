package engine_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// busy is a turn that works for some seconds and then ends with s.
func busy(s fakea2a.Stage) []fakea2a.Stage {
	return []fakea2a.Stage{{State: working, Polls: 3}, s}
}

func reply(text string) fakea2a.Stage { return fakea2a.Stage{State: completed, Text: text} }

// openings is what each agent task got: the session it continued, and the messages in its data.
func openings(t *testing.T, fake *fakea2a.Server) []string {
	t.Helper()
	var out []string
	for _, o := range fake.Opens() {
		out = append(out, strings.TrimSpace(fmt.Sprint(o["contextId"], " ", strings.Join(texts(t, o), ","))))
	}
	return out
}

func wantOpenings(t *testing.T, fake *fakea2a.Server, want ...string) {
	t.Helper()
	if got := openings(t, fake); !slices.Equal(got, want) {
		t.Errorf("the agents got %q, want %q", got, want)
	}
}

func tell(env *testsuite.TestWorkflowEnvironment, at time.Duration, text string) {
	send(env, at, engine.Message{From: "alice", Text: text})
}

func TestAMessageReachesTheAgentThatWorks(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.Harness = true
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "use the helper")
	tell(env, 4*time.Second, "skip the docs")
	var before, after engine.RunStatus
	env.RegisterDelayedCallback(func() { before = queryStatus(t, env) }, 5*time.Second)
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 1 {
			env.RegisterDelayedCallback(func() { after = queryStatus(t, env) }, time.Second)
		}
		return busy(reply(fmt.Sprintf(`{"n": %d}`, i)))
	}
	res, err := run(t, env, definition(agentStep("code", "Reply with JSON."), agentStep("review", "Review ${{ steps.code.output.data.n }}.")), nil)
	if err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper,skip the docs", "")
	if got := messages(fake); strings.Contains(got[1], "Reply with JSON.") || !strings.HasPrefix(got[2], "Review 1.") {
		t.Errorf("the agents were told %q, want the second turn without the task and the review of its reply", got)
	}
	if out := res.Steps["code"].Output; out["taskId"] != "task-1" || out["contextId"] != "ctx-0" {
		t.Errorf("output = %v, want the second turn's", out)
	}
	if now := before.Current(); len(before.Waiting) != 2 || now == nil || !now.TakesMessages || now.Agents != 1 {
		t.Errorf("in the first turn the run says %d unread and %+v, want 2 and a step that takes messages", len(before.Waiting), now)
	}
	if now := after.Current(); len(after.Waiting) != 0 || now == nil || now.Name != "code" || now.Times != 1 || now.Agents != 1 {
		t.Errorf("in the second turn the run says %d unread and %+v, want none and the same visit", len(after.Waiting), now)
	}
	if last := queryStatus(t, env); slices.ContainsFunc(last.Steps, func(s engine.StepState) bool { return s.TakesMessages }) {
		t.Errorf("after the run its steps are %+v, want none that takes messages", last.Steps)
	}
}

// Messages can't keep a step open for ever. Those past the last turn go to the next step.
func TestAnAgentGetsFiveTurnsForMessages(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	var takes []bool
	fake.Plan = func(i int) []fakea2a.Stage {
		if i < 6 {
			tell(env, 2*time.Second, fmt.Sprint(i))
			env.RegisterDelayedCallback(func() { now := queryStatus(t, env); takes = append(takes, now.Current().TakesMessages) }, 3*time.Second)
		}
		return busy(reply("ok"))
	}
	if _, err := run(t, env, definition(agentStep("a", "go"), agentStep("b", "go")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 0", "ctx-0 1", "ctx-0 2", "ctx-0 3", "ctx-0 4", "5")
	if want := []bool{true, true, true, true, true, false}; !slices.Equal(takes, want) {
		t.Errorf("a takes messages = %v, want %v", takes, want)
	}
}

func TestATurnForMessagesKeepsTheStepsTimeout(t *testing.T) {
	t.Run("too late for one", func(t *testing.T) {
		fake := fakea2a.New(func(i int) []fakea2a.Stage {
			if i == 0 {
				return []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Which?", "A", "B")}, reply("ok")}
			}
			return []fakea2a.Stage{reply("ok")}
		})
		env := newEnv(t, fake)
		env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(56*time.Minute).Return(&engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}}, nil)
		var takes []bool
		for _, at := range []time.Duration{54 * time.Minute, 55*time.Minute + time.Second} {
			env.RegisterDelayedCallback(func() { now := queryStatus(t, env); takes = append(takes, now.Current().TakesMessages) }, at)
		}
		tell(env, 55*time.Minute, "use the helper")
		if _, err := run(t, env, definition(agentStep("a", "go"), agentStep("b", "go")), nil); err != nil {
			t.Fatal(err)
		}
		wantOpenings(t, fake, "", "use the helper")
		if want := []bool{true, false}; !slices.Equal(takes, want) {
			t.Errorf("a takes messages = %v before its last five minutes and in them, want %v", takes, want)
		}
	})
	t.Run("its time counts from the first turn", func(t *testing.T) {
		var second engine.AgentStepInput
		env := newEnv(t, nil)
		env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).After(40 * time.Minute).Return(func(_ workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
			second = in
			return &engine.AgentStepResult{ContextID: "ctx-0", Text: "ok"}, nil
		})
		tell(env, time.Minute, "use the helper")
		began := env.Now()
		if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
			t.Fatal(err)
		}
		if got := second.DeadlineAt.Sub(began).Round(time.Minute); second.Turn != 2 || got != time.Hour {
			t.Errorf("turn %d ends %s after the step started, want turn 2 and 1h", second.Turn, got)
		}
	})
}

// The run's clock is that of its last event, which can be long before a reader asks.
func TestTakesMessagesGoesByTheReadersClock(t *testing.T) {
	fake := fakea2a.New(func(int) []fakea2a.Stage { return busy(reply("ok")) })
	env := newEnv(t, fake)
	env.SetStartTime(time.Now().Add(-time.Hour))
	env.RegisterDelayedCallback(func() {
		if status := queryStatus(t, env); status.Current().TakesMessages {
			t.Error("a step that began an hour ago with a timeout of 1h takes messages")
		}
	}, time.Second)
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Fatal(err)
	}
}

// A new session knows nothing, so a retry gets the task with every message the step took, and
// those that wait.
func TestARetryGetsEveryMessage(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 2 {
			return busy(reply("ok"))
		}
		tell(env, 2*time.Second, fmt.Sprint(i))
		return busy(fakea2a.Stage{State: failed})
	}
	step := agentStep("a", "go")
	step.MaxAttempts = 3
	if _, err := run(t, env, definition(step), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "0", "0,1")
	if got := messages(fake); !strings.HasPrefix(got[2], "go") {
		t.Errorf("the retry was told %q, want the task", got[2])
	}
}

func TestAReplyToAMessageAddsToTheResult(t *testing.T) {
	const review = `{"verdict": "approve", "findings": ["rename x"]}`
	object := func(verdict string) map[string]any {
		return map[string]any{"verdict": verdict, "findings": []any{"rename x"}}
	}
	said := func(text string, data map[string]any) map[string]any {
		return map[string]any{"text": text, "data": data}
	}
	first, none := said(review, object("approve")), map[string]any{}
	changes := map[string]any{"verdict": "changes"}
	const broken, mixed = `{"verdict": "changes", "findings": ["x is "broken""]}`, `X is broken. {"verdict": "changes"}`
	for name, tt := range map[string]struct {
		replies []string
		text    string
		data    map[string]any
		kept    []any
	}{
		"prose":               {[]string{review, "You're welcome!"}, review + "\n\nYou're welcome!", object("approve"), []any{first, said("You're welcome!", none)}},
		"broken JSON":         {[]string{review, broken}, review + "\n\n" + broken, object("approve"), []any{first, said(broken, none)}},
		"mixed JSON":          {[]string{review, mixed}, review + "\n\n" + mixed, object("approve"), []any{first, said(mixed, none)}},
		"a changed key":       {[]string{review, `{"verdict": "changes"}`}, review + "\n\n" + `{"verdict": "changes"}`, object("changes"), []any{first, said(`{"verdict": "changes"}`, changes)}},
		"a new key":           {[]string{`{"sha": "a"}`, `{"note": "b"}`}, "{\"sha\": \"a\"}\n\n{\"note\": \"b\"}", map[string]any{"sha": "a", "note": "b"}, []any{said(`{"sha": "a"}`, map[string]any{"sha": "a"}), said(`{"note": "b"}`, map[string]any{"note": "b"})}},
		"a null keeps a key":  {[]string{`{"sha": "a"}`, `{"sha": null}`}, "{\"sha\": \"a\"}\n\n{\"sha\": null}", map[string]any{"sha": "a"}, []any{said(`{"sha": "a"}`, map[string]any{"sha": "a"}), said(`{"sha": null}`, map[string]any{"sha": nil})}},
		"a blank keeps a key": {[]string{`{"sha": "a"}`, `{"sha": ""}`}, "{\"sha\": \"a\"}\n\n{\"sha\": \"\"}", map[string]any{"sha": "a"}, []any{said(`{"sha": "a"}`, map[string]any{"sha": "a"}), said(`{"sha": ""}`, map[string]any{"sha": ""})}},
		"the same reply":      {[]string{review, review + "\n"}, review, object("approve"), []any{first}},
		"fenced replies": {[]string{"Done:\n```json\n{\"sha\": \"a\"}\n```", "Now:\n```json\n{\"sha\": \"b\"}\n```"}, "Done:\n```json\n{\"sha\": \"a\"}\n```\n\nNow:\n```json\n{\"sha\": \"b\"}\n```", map[string]any{"sha": "b"},
			[]any{said("Done:\n```json\n{\"sha\": \"a\"}\n```", map[string]any{"sha": "a"}), said("Now:\n```json\n{\"sha\": \"b\"}\n```", map[string]any{"sha": "b"})}},
		"prose, then prose":  {[]string{"The plan.", "Use the helper."}, "The plan.\n\nUse the helper.", none, []any{said("The plan.", none), said("Use the helper.", none)}},
		"prose, then object": {[]string{"The plan.", `{"n": 1}`}, "The plan.\n\n{\"n\": 1}", map[string]any{"n": 1.0}, []any{said("The plan.", none), said(`{"n": 1}`, map[string]any{"n": 1.0})}},
		"two more turns":     {[]string{review, `{"verdict": "changes"}`, "Bye."}, review + "\n\n{\"verdict\": \"changes\"}\n\nBye.", object("changes"), []any{first, said(`{"verdict": "changes"}`, changes), said("Bye.", none)}},
		"a blank first":      {[]string{" ", "Hello."}, "Hello.", none, []any{said("", none), said("Hello.", none)}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			fake.Plan = func(i int) []fakea2a.Stage {
				if i < len(tt.replies)-1 {
					tell(env, 2*time.Second, fmt.Sprint("thanks ", i))
				}
				return busy(reply(tt.replies[i]))
			}
			def := definition(agentStep("a", "go"))
			def.Output = map[string]string{"text": "${{ steps.a.output.text }}", "data": "${{ steps.a.output.data }}", "replies": "${{ steps.a.output.replies }}"}
			res, err := run(t, env, def, nil)
			if err != nil {
				t.Fatal(err)
			}
			if want := map[string]any{"text": tt.text, "data": tt.data, "replies": tt.kept}; !reflect.DeepEqual(res.Output, want) {
				t.Errorf("the step's output reads %v, want %v", res.Output, want)
			}
			if got, want := res.Steps["a"].Output["taskId"], fmt.Sprintf("task-%d", len(tt.replies)-1); got != want {
				t.Errorf("taskId = %v, want %s", got, want)
			}
			if _, ok := res.Steps["a"].Output["replies"]; ok {
				t.Error("the run's result repeats the text as replies")
			}
		})
	}
}

// The step succeeds with the first turn's result. The next agent step gets the messages, before
// those that came later.
func TestAFailedTurnForMessagesKeepsTheResult(t *testing.T) {
	asks := []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Which helper?", "A", "B")}, reply("ok")}
	gone := func(fake *fakea2a.Server) {
		onSend(fake, func(n int32, _ http.ResponseWriter, _ *http.Request) bool {
			if n == 2 {
				fake.DeleteSession("ctx-0")
			}
			return false
		})
	}
	for name, tt := range map[string]struct {
		second  []fakea2a.Stage
		setup   func(*fakea2a.Server)
		failure string
	}{
		"the agent's runtime fails":  {busy(fakea2a.Stage{State: failed}), nil, engine.ErrAgentFailed},
		"it asks with no policy":     {append([]fakea2a.Stage{{State: working, Polls: 3}}, asks...), nil, engine.ErrNoPolicy},
		"it never ends":              {[]fakea2a.Stage{{State: working}}, nil, engine.ErrTimedOut},
		"its session is gone":        {nil, gone, engine.ErrConversationLost},
		"it says nothing":            {busy(reply(" \n")), nil, engine.ErrAgentFailed},
		"the replies pass the limit": {busy(reply(strings.Repeat("x", engine.MaxReplyBytes-5))), nil, engine.ErrOutputTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			var logs bytes.Buffer
			suite := newSuite()
			suite.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
			env := envOf(t, suite, fake, 0)
			fake.Plan = func(i int) []fakea2a.Stage {
				if i == 1 && tt.second != nil {
					tell(env, 2*time.Second, "skip the docs")
					return tt.second
				}
				return busy(reply(`{"sha": "abc"}`))
			}
			if tt.setup != nil {
				tt.setup(fake)
			}
			tell(env, 3*time.Second, "use the helper")
			code := agentStep("code", "go")
			code.Agent.Policy, code.MaxAttempts = nil, 3
			var before engine.RunStatus
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Run(func(mock.Arguments) { before = queryStatus(t, env) }).Return(&engine.Decision{Approved: true}, nil)
			res, err := run(t, env, definition(code, approvalStep(false), agentStep("review", "Review ${{ steps.code.output.data.sha }}.")), map[string]any{"v": "Merge?"})
			if err != nil {
				t.Fatal(err)
			}
			if got := res.Steps["code"].Output; got["text"] != `{"sha": "abc"}` || got["taskId"] != "task-0" {
				t.Errorf("code's output = %v, want the first turn's", got)
			}
			want, unread := []string{"", "ctx-0 use the helper", "use the helper,skip the docs"}, 2
			if tt.second == nil {
				want, unread = []string{"", "use the helper"}, 1
			}
			wantOpenings(t, fake, want...)
			if len(before.Waiting) != unread {
				t.Errorf("before the review %d messages are unread, want %d", len(before.Waiting), unread)
			}
			if got := logs.String(); !strings.Contains(got, "a turn for messages failed") || !strings.Contains(got, tt.failure) {
				t.Errorf("the log doesn't say that a turn for messages failed with %s:\n%s", tt.failure, got)
			}
		})
	}
}

// The guard that docs/stages.md gives a step that can't be undone sends the run back to the reviewer,
// which gets the message then.
func TestAnApprovalDoesNotOutliveAnUnansweredMessage(t *testing.T) {
	const approve = `{"verdict": "approve"}`
	for name, tt := range map[string]struct {
		sent    []time.Duration
		replies []string
		opens   []string
	}{
		"a blank reply": {[]time.Duration{3 * time.Second}, []string{approve, " ", `{"verdict": "changes"}`},
			[]string{"", "ctx-0 X is broken", "X is broken", ""}},
		"after the last turn for messages": {
			[]time.Duration{3 * time.Second, 18 * time.Second, 33 * time.Second, 48 * time.Second, 63 * time.Second, 78 * time.Second},
			[]string{approve, approve, approve, approve, approve, approve, `{"verdict": "changes"}`},
			[]string{"", "ctx-0 X is broken", "ctx-0 X is broken", "ctx-0 X is broken", "ctx-0 X is broken", "ctx-0 X is broken", "X is broken", ""}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i < len(tt.replies) {
					return busy(reply(tt.replies[i]))
				}
				return []fakea2a.Stage{reply("ok")}
			})
			env := newEnv(t, fake)
			for _, at := range tt.sent {
				tell(env, at, "X is broken")
			}
			res, err := run(t, env, graph("review",
				stage(agentStep("review", "Review."), 3,
					when("steps.review.output.data.?verdict.orValue('') == 'changes'", "fix"),
					when("steps.review.output.replies.last().?data.?verdict.orValue('') == 'approve'", "merge"),
					to("review")),
				stage(agentStep("merge", "Merge it."), 1, to(ir.End)),
				stage(agentStep("fix", "Fix it."), 1, to(ir.End)),
			), nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, merged := res.Steps["merge"]; merged {
				t.Error("the run merged with an approval from before the message")
			}
			wantOpenings(t, fake, tt.opens...)
			if got := len(queryStatus(t, env).Waiting); got != 0 {
				t.Errorf("%d messages are unread, want none", got)
			}
		})
	}
}

// A reviewer inside a parallel gets no turn for messages, so its approval waits for its next visit.
func TestAnApprovalInAParallelDoesNotOutliveAnUnreadMessage(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Review.") {
			return busy(reply(`{"verdict": "approve"}`))
		}
		return []fakea2a.Stage{reply("ok")}
	}
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "X is broken")
	checks := parallelStep(false, []ir.Step{agentStep("review", "Review.")}, []ir.Step{agentStep("lint", "Lint.")})
	if _, err := run(t, env, graph("checks",
		stage(checks, 2,
			when("steps.review.output.replies.last().?data.?verdict.orValue('') == 'approve'", "merge"),
			to("checks")),
		stage(agentStep("merge", "Merge it."), 1, to(ir.End)),
	), nil); err != nil {
		t.Fatal(err)
	}
	var told []string
	for _, o := range fake.Opens() {
		if len(texts(t, o)) > 0 {
			told = append(told, o["parts"].([]map[string]any)[0]["text"].(string))
		}
	}
	if len(told) != 1 || strings.HasPrefix(told[0], "Merge") {
		t.Errorf("the message went to %q, want one of the checks when they run again", told)
	}
}

// Six replies fill most of what a run keeps, and code's fits in the rest.
func TestAReplyToAMessageCantPassTheRunsLimit(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	var steps []ir.Step
	for i := range 6 {
		steps = append(steps, agentStep(fmt.Sprintf("big%d", i), "go"))
	}
	fake.Plan = func(i int) []fakea2a.Stage {
		switch i {
		case 6:
			tell(env, 2*time.Second, "thanks")
			return busy(reply("done"))
		case 7:
			return busy(reply(strings.Repeat("x", 40<<10)))
		}
		return []fakea2a.Stage{reply(strings.Repeat("x", 250<<10))}
	}
	res, err := run(t, env, definition(append(steps, agentStep("code", "go"))...), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps["code"].Output["text"]; got != "done" || len(fake.Opens()) != 8 {
		t.Errorf("code's text has %d bytes after %d turns, want the first turn's 4 after 8", len(got.(string)), len(fake.Opens()))
	}
}

// Nothing says which agent of a fan-out a message is for.
func TestAMessageDuringAFanOutWaitsForTheNextAgentStep(t *testing.T) {
	for name, fan := range map[string]ir.Step{
		"parallel": parallelStep(false, []ir.Step{agentStep("x", "go")}, []ir.Step{agentStep("y", "go")}),
		"forEach":  forEachStep(2, false, agentStep("x", "go")),
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(int) []fakea2a.Stage { return busy(reply("ok")) })
			env := newEnv(t, fake)
			tell(env, 3*time.Second, "use the helper")
			env.RegisterDelayedCallback(func() {
				status := queryStatus(t, env)
				if now := status.Current(); now == nil || now.TakesMessages {
					t.Errorf("the current step is %+v, want one that takes no messages", now)
				}
			}, 4*time.Second)
			input := map[string]any{"prs": []any{map[string]any{"number": 1}, map[string]any{"number": 2}}}
			if _, err := run(t, env, definition(fan, agentStep("b", "go")), input); err != nil {
				t.Fatal(err)
			}
			wantOpenings(t, fake, "", "", "use the helper")
		})
	}
}

// The next agent gets what a failed one had, also when the run goes on without its item or branch.
func TestAMessageOutlivesTheItemThatHadIt(t *testing.T) {
	fails := fakea2a.Stage{State: failed}
	each := func(concurrency int) ir.Step { return forEachStep(concurrency, true, agentStep("x", "go")) }
	short := each(1)
	short.Timeout = 30 * time.Minute
	gate := named("gate", approvalStep(false))
	for name, tt := range map[string]struct {
		fan   ir.Step
		prs   int
		plan  [][]fakea2a.Stage
		opens []string
	}{
		"the next item gets it": {each(1), 3, [][]fakea2a.Stage{busy(reply("ok")), busy(fails), {reply("ok")}, {reply("ok")}},
			[]string{"", "first", "first,second", ""}},
		"the step after a forEach gets it": {each(1), 2, [][]fakea2a.Stage{busy(reply("ok")), busy(fails), {reply("ok")}},
			[]string{"", "first", "first,second"}},
		"items that fail in the order they took theirs": {each(2), 4,
			[][]fakea2a.Stage{busy(reply("ok")), {{State: working, Polls: 6}, reply("ok")}, {{State: working, Polls: 5}, fails}, {{State: working, Polls: 8}, fails}, {reply("ok")}},
			[]string{"", "", "first", "second", "first,second"}},
		"an item whose agent says nothing": {each(1), 2, [][]fakea2a.Stage{busy(reply("ok")), busy(reply(" ")), {reply("ok")}},
			[]string{"", "first", "first,second"}},
		"the forEach runs out of time": {short, 2, [][]fakea2a.Stage{busy(reply("ok")), {{State: working}}, {reply("ok")}},
			[]string{"", "first", "first,second"}},
		"a branch": {parallelStep(true, []ir.Step{agentStep("x", "go"), agentStep("y", "go")}, []ir.Step{gate}), 0, [][]fakea2a.Stage{busy(reply("ok")), busy(fails), {reply("ok")}},
			[]string{"", "first", "first,second"}},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(&engine.Decision{Approved: true}, nil)
			tell(env, 3*time.Second, "first")
			fake.Plan = func(i int) []fakea2a.Stage {
				if slices.Index(tt.opens, "first") == i {
					tell(env, time.Millisecond, "second")
				}
				return tt.plan[i]
			}
			input := prs(tt.prs)
			input["v"] = "Go?"
			if _, err := run(t, env, definition(tt.fan, agentStep("b", "go")), input); err != nil {
				t.Fatal(err)
			}
			wantOpenings(t, fake, tt.opens...)
			if got := len(queryStatus(t, env).Waiting); got != 0 {
				t.Errorf("%d messages are unread, want none", got)
			}
		})
	}
}

// The second item's agent takes the first message, the third's takes the second message, and then the
// second item's agent fails. So the first message waits while an agent has the second.
func TestTheStatusNamesTheMessagesThatWait(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "first")
	var seen [][]int
	var during engine.RunStatus
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 2 {
			tell(env, time.Millisecond, "second")
		}
		if i == 3 {
			for d := time.Second; d < time.Minute; d += time.Second {
				env.RegisterDelayedCallback(func() {
					s := queryStatus(t, env)
					if len(seen) == 0 || !slices.Equal(seen[len(seen)-1], s.Waiting) {
						seen = append(seen, s.Waiting)
					}
					if len(s.Waiting) > 0 {
						during = s
					}
				}, d)
			}
		}
		return [][]fakea2a.Stage{
			busy(reply("ok")),
			{{State: working, Polls: 6}, reply("ok")},
			{{State: working, Polls: 5}, {State: failed}},
			{{State: working, Polls: 8}, reply("ok")},
			{reply("ok")},
		}[i]
	}
	if _, err := run(t, env, definition(forEachStep(2, true, agentStep("x", "go")), agentStep("b", "go")), prs(4)); err != nil {
		t.Fatal(err)
	}
	seen = append(seen, queryStatus(t, env).Waiting)
	wantOpenings(t, fake, "", "", "first", "second", "first")
	if want := [][]int{nil, {1}, nil}; !reflect.DeepEqual(seen, want) {
		t.Errorf("the messages that waited = %v, want %v", seen, want)
	}
	v := engine.RunView{RunStatus: during}
	if got, want := []engine.Fate{v.Fate(1), v.Fate(2)}, []engine.Fate{engine.FateNextAgent, engine.FateTaken}; !slices.Equal(got, want) {
		t.Errorf("the fates of the two messages = %v, want %v", got, want)
	}
}

// A run that fails with the agent that had the message says that the message still waits. A stopped run
// doesn't.
func TestAMessageToAnAgentThatDidNotFinish(t *testing.T) {
	for name, tt := range map[string]struct {
		last   fakea2a.Stage
		stop   bool
		unread int
	}{
		"failed":  {fakea2a.Stage{State: failed}, false, 1},
		"stopped": {fakea2a.Stage{State: working}, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			env := newEnv(t, fake)
			gate := approveAfter(env, time.Minute)
			tell(env, 3*time.Second, "use the helper")
			fake.Plan = func(int) []fakea2a.Stage {
				if tt.stop {
					env.RegisterDelayedCallback(env.CancelWorkflow, time.Second)
				}
				return []fakea2a.Stage{tt.last}
			}
			if _, err := run(t, env, definition(gate, agentStep("a", "go")), map[string]any{"v": "Go?"}); err == nil {
				t.Fatal("the run completed")
			}
			wantOpenings(t, fake, "use the helper")
			if got := len(queryStatus(t, env).Waiting); got != tt.unread {
				t.Errorf("%d messages are unread, want %d", got, tt.unread)
			}
		})
	}
}

// A question doesn't end a turn, so a message sent while a person answers it comes after.
func TestAMessageDuringAQuestionWaitsForTheTurnsEnd(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: paused, Request: fakea2a.AskUser("r1", "Which?", "A", "B")}, reply("A")}
		}
		return []fakea2a.Stage{reply("ok")}
	})
	env := newEnv(t, fake)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(10*time.Minute).Return(&engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}}, nil)
	tell(env, time.Minute, "use the helper")
	if _, err := run(t, env, definition(agentStep("a", "go")), nil); err != nil {
		t.Fatal(err)
	}
	wantOpenings(t, fake, "", "ctx-0 use the helper")
	if got := len(fake.Answers()); got != 1 {
		t.Errorf("the agent got %d answers, want 1", got)
	}
}

// A run that stops gives nobody its messages, and counts them.
func TestACanceledTurnForMessages(t *testing.T) {
	for name, tt := range map[string]struct {
		cancel time.Duration
		opens  []string
		unread int
		stops  string
	}{
		"in the first turn":  {4 * time.Second, []string{""}, 1, "task-0"},
		"in the second turn": {time.Minute, []string{"", "ctx-0 use the helper"}, 0, "task-1"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 0 {
					return busy(reply("ok"))
				}
				return []fakea2a.Stage{{State: working}}
			})
			env := newEnv(t, fake)
			tell(env, 3*time.Second, "use the helper")
			env.RegisterDelayedCallback(env.CancelWorkflow, tt.cancel)
			if _, err := run(t, env, definition(agentStep("a", "go")), nil); err == nil {
				t.Fatal("the run completed")
			}
			wantOpenings(t, fake, tt.opens...)
			if got := len(queryStatus(t, env).Waiting); got != tt.unread {
				t.Errorf("%d messages are unread, want %d", got, tt.unread)
			}
			if got := fake.Cancels(); !slices.Equal(got, []string{tt.stops}) {
				t.Errorf("canceled %q, want %s", got, tt.stops)
			}
		})
	}
}

// The run's result can still say what the agent did, and not that it approved after the message.
func TestAStopDuringATurnForMessagesKeepsTheReply(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return busy(reply(`{"verdict": "approve"}`))
		}
		return []fakea2a.Stage{{State: working}}
	})
	env := newEnv(t, fake)
	tell(env, 3*time.Second, "X is broken")
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
	def := definition(agentStep("review", "Review."))
	def.Result = &ir.Result{Text: "${{ steps.review.status }}: ${{ steps.review.output.data.verdict }}, then '${{ steps.review.output.replies.last().?data.?verdict.orValue('') }}'"}
	if _, err := run(t, env, def, nil); err == nil {
		t.Fatal("the run completed")
	}
	wantOpenings(t, fake, "", "ctx-0 X is broken")
	if got, want := queryStatus(t, env).Result.Text, "canceled: approve, then ''"; got != want {
		t.Errorf("the run's result says %q, want %q", got, want)
	}
}

// The worker stops while the agent works, so another one takes the message and starts the turn.
func TestAMessageWhileTheAgentWorksOnTheDevServer(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	var said atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, func(i int) []fakea2a.Stage {
		if i > 0 {
			return []fakea2a.Stage{reply("with the helper")}
		}
		return until(&said)(i)
	}
	stop := l.worker()
	run := l.start(definition(agentStep("a", "go")), nil)
	eventually(t, "the agent's task", func() bool { return len(l.fake.Opens()) == 1 })
	if err := l.message(run.GetID(), "m1", "use the helper"); err != nil {
		t.Fatal(err)
	}
	stop()
	said.Store(true)
	l.worker()
	if got := l.result(run).Steps["a"].Output["text"]; got != "ok\n\nwith the helper" {
		t.Errorf("text = %q, want both turns'", got)
	}
	wantOpenings(t, l.fake, "", "ctx-0 use the helper")
	turn := run.GetID() + "/s/a/a1/t2"
	if got := l.status(turn); got != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the second turn ended as %s", got)
	}
	l.replay(run.GetID())
	l.replay(turn)
	l.record(run.GetID(), "workflow_run_message_turn_v1")
	l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"kworkflow.step": "a", "kworkflow.attempt": "1", "kworkflow.turn": "2"})
}

func TestAFailedTurnForMessagesIsInTheTrace(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	var said atomic.Bool
	l.fake.PlanText, l.fake.Plan = nil, func(i int) []fakea2a.Stage {
		if i > 0 {
			return []fakea2a.Stage{{State: failed}}
		}
		return until(&said)(i)
	}
	l.worker()
	run := l.start(definition(agentStep("a", "go")), nil)
	eventually(t, "the agent's task", func() bool { return len(l.fake.Opens()) == 1 })
	if err := l.message(run.GetID(), "m1", "use the helper"); err != nil {
		t.Fatal(err)
	}
	said.Store(true)
	if got := l.result(run).Steps["a"].Output["text"]; got != "ok" {
		t.Errorf("text = %q, want the first turn's", got)
	}
	l.replay(run.GetID())
	l.ended("messages not handled", map[string]string{"kworkflow.step": "a", "kworkflow.failure.type": engine.ErrAgentFailed})
}
