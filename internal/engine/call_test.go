package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

func renamed(name string, d ir.Definition) ir.Definition {
	d.Name = name
	return d
}

// callable is d as the Workflow name, which callers may call.
func callable(name string, d ir.Definition, callers ...string) ir.Definition {
	d.Name, d.Starters = name, &ir.Senders{Workflows: callers}
	return d
}

func callStep(name, target string, keepGoing bool, input map[string]string) ir.Step {
	return ir.Step{Name: name, Kind: ir.KindWorkflow, MaxAttempts: 1, Timeout: time.Hour,
		Workflow: &ir.WorkflowStep{Workflow: target, Input: input, ContinueOnFailure: keepGoing}}
}

// Each case but the first breaks one rule of a call that is otherwise allowed.
func TestWhoMayCall(t *testing.T) {
	excluding := ir.Policy{Users: []string{"bob"}, ExcludeInitiator: true}
	gate := approvalStep(false)
	gate.Approval.Policy = excluding
	asks := agentStep("work", "go")
	asks.Agent.Policy = &excluding
	open := definition(agentStep("work", "go"), approvalStep(false))
	silent := agentStep("work", "go")
	silent.Agent.Policy = nil

	alice := func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "alice", engine.SystemInbox }
	nobody := map[string]func(*engine.LoadInput){
		"no initiator":                  func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "", "" },
		"a system but no initiator":     func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "", engine.SystemInbox },
		"an unmapped initiator":         func(in *engine.LoadInput) { alice(in); in.InitiatorUnmapped = true },
		"an initiator the sender chose": func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "alice", "" },
		"an agent":                      func(in *engine.LoadInput) { in.Initiator, in.InitiatorSystem = "coder", engine.SystemAgent },
	}
	type testCase struct {
		name    string
		target  ir.Definition
		edit    func(*engine.LoadInput)
		refusal string
	}
	same := func(*engine.LoadInput) {}
	callers := func(names ...string) func(*engine.LoadInput) {
		return func(in *engine.LoadInput) { in.Call.Ancestors = names }
	}
	agentWritten := callable("child", open, "wave")
	agentWritten.AgentWritten = true
	people := renamed("child", open)
	people.Starters = &ir.Senders{Users: []string{"wave"}, Groups: []string{"wave"}, Agents: []string{"wave"}}
	cases := []testCase{
		{"listed", callable("child", open, "other", "wave"), same, ""},
		{"three runs above", callable("child", open, "wave"), callers("a", "b", "wave"), ""},
		{"four runs above", callable("child", open, "wave"), callers("a", "b", "c", "wave"), "more than the 3 allowed"},
		{"no caller", callable("child", open, "wave"), callers(), "names no caller"},
		{"itself", callable("child", open, "child"), callers("child"), "already running above"},
		{"a cycle", callable("child", open, "wave"), callers("child", "wave"), "already running above"},
		{"no allowedStarters", renamed("child", open), same, "doesn't list"},
		{"allowedStarters without workflows", people, same, "doesn't list"},
		{"another workflow listed", callable("child", open, "other"), same, "doesn't list"},
		{"only the caller's caller listed", callable("child", open, "refactor"), callers("refactor", "wave"), "doesn't list"},
		{"an agent wrote the caller", callable("child", open, "wave"), func(in *engine.LoadInput) { in.Call.CallerAgentWritten = true }, `an agent wrote workflow "wave"`},
		{"an agent wrote the target", agentWritten, same, `an agent wrote workflow "child"`},
	}
	excludes := map[string]ir.Definition{
		"an approval":                 definition(gate),
		"an agent step":               definition(asks),
		"an approval in a parallel":   definition(parallelStep(false, []ir.Step{silent}, []ir.Step{gate})),
		"an agent step in a parallel": definition(parallelStep(false, []ir.Step{asks})),
		"an approval in a forEach":    definition(forEachStep(1, false, gate)),
		"an agent step in a forEach":  definition(forEachStep(1, false, asks)),
		"a stage":                     graph("work", stage(silent, 1, to("ok")), stage(gate, 1, to(ir.End))),
	}
	for where, def := range excludes {
		target := callable("child", def, "wave")
		cases = append(cases, testCase{"alice, with excludeInitiator on " + where, target, alice, ""})
		for who, edit := range nobody {
			cases = append(cases, testCase{who + ", with excludeInitiator on " + where, target, edit, "excludeInitiator"})
		}
	}
	for who, edit := range nobody {
		cases = append(cases, testCase{who + ", without excludeInitiator", callable("child", open, "wave"), edit, ""})
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			suite := newSuite()
			suite.SetLogger(sdklog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
			env := suite.NewTestActivityEnvironment()
			a := &engine.Activities{LoadWorkflow: func(_ context.Context, ns, name string, budget time.Duration) (*ir.Definition, error) {
				if ns != "ns" || name != "child" || budget != time.Hour {
					t.Errorf("loaded %s/%s with budget %s", ns, name, budget)
				}
				return &tt.target, nil
			}}
			env.RegisterActivity(a)
			in := engine.LoadInput{Namespace: "ns", Workflow: "child", SessionIdleBudget: time.Hour, Parent: "run/ns/wave/1",
				Initiator: "alice", InitiatorSystem: engine.SystemInbox, Call: engine.Call{Ancestors: []string{"wave"}}}
			tt.edit(&in)
			got, err := env.ExecuteActivity(a.LoadDefinition, in)
			want := map[string]any{"msg": "called run loaded", "parent": "run/ns/wave/1", "initiator": in.Initiator, "system": in.InitiatorSystem}
			if tt.refusal == "" {
				if err != nil {
					t.Fatal(err)
				}
				var def ir.Definition
				if err := got.Get(&def); err != nil || def.Name != "child" || len(def.AllSteps()) == 0 {
					t.Errorf("definition = %+v, %v", def, err)
				}
			} else {
				want["msg"] = "call refused"
				app, ok := errors.AsType[*temporal.ApplicationError](err)
				if !ok || app.Type() != engine.ErrCallRefused || !app.NonRetryable() || !strings.Contains(app.Message(), tt.refusal) {
					t.Errorf("error = %v, want a final CallRefused that says %q", err, tt.refusal)
				}
			}
			var line map[string]any
			for raw := range bytes.SplitSeq(logs.Bytes(), []byte("\n")) {
				var l map[string]any
				if json.Unmarshal(raw, &l) == nil && l["msg"] == want["msg"] {
					line = l
				}
			}
			for k, v := range want {
				if line[k] != v {
					t.Errorf("logged %s = %v, want %v", k, line[k], v)
				}
			}
			if run, _ := line["run"].(string); run == "" {
				t.Error("the log line names no run")
			}
		})
	}
}

// A target that doesn't compile is still refused at once when it may not be called.
func TestABrokenTargetIsRefusedFirst(t *testing.T) {
	const secret = "undeclared reference to 'token'"
	gated := callable("child", ir.Definition{}, "wave")
	gated.AgentWritten = true
	for name, tt := range map[string]struct {
		target ir.Definition
		want   string
	}{
		"unlisted": {callable("child", ir.Definition{}, "other"), engine.ErrCallRefused},
		"gated":    {gated, engine.ErrCallRefused},
		"listed":   {callable("child", ir.Definition{}, "wave"), engine.ErrWorkflowUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			a := &engine.Activities{LoadWorkflow: func(context.Context, string, string, time.Duration) (*ir.Definition, error) {
				return &tt.target, errors.New(secret)
			}}
			_, err := activityEnv(a).ExecuteActivity(a.LoadDefinition, engine.LoadInput{Namespace: "ns", Workflow: "child", Call: engine.Call{Ancestors: []string{"wave"}}})
			app, ok := errors.AsType[*temporal.ApplicationError](err)
			if !ok || app.Type() != tt.want || app.NonRetryable() != (tt.want == engine.ErrCallRefused) {
				t.Errorf("error = %v, want %s", err, tt.want)
			}
			if strings.Contains(fmt.Sprintf("%+v %v", err, errors.Unwrap(app)), secret) {
				t.Errorf("%v shows the compile error", err)
			}
		})
	}
}

func TestAWorkflowThatCantBeLoadedIsRetried(t *testing.T) {
	for name, load := range map[string]func(context.Context, string, string, time.Duration) (*ir.Definition, error){
		"no Kubernetes client": nil,
		"not found or broken": func(context.Context, string, string, time.Duration) (*ir.Definition, error) {
			return nil, errors.New("not found")
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := &engine.Activities{LoadWorkflow: load}
			_, err := activityEnv(a).ExecuteActivity(a.LoadDefinition, engine.LoadInput{Namespace: "ns", Workflow: "child", Call: engine.Call{Ancestors: []string{"wave"}}})
			app, ok := errors.AsType[*temporal.ApplicationError](err)
			if !ok || app.Type() != engine.ErrWorkflowUnavailable || app.NonRetryable() {
				t.Errorf("error = %v, want a retryable WorkflowUnavailable", err)
			}
		})
	}
}

// callEnv is a test environment where every called run returns its input, or fails or hangs
// when the input says so. started lists what each one got.
type callEnv struct {
	*testsuite.TestWorkflowEnvironment
	logs    bytes.Buffer
	mu      sync.Mutex
	started []engine.RunInput
}

func newCallEnv() *callEnv {
	env := &callEnv{}
	suite := newSuite()
	suite.SetLogger(slog.New(slog.NewTextHandler(&env.logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	env.TestWorkflowEnvironment = testutil.WorkflowEnv(suite)
	engine.Register(env, &engine.Activities{}, inboxkey.Keys)
	// The parent has its own type, because the mock would replace it too.
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, in engine.RunInput) (*engine.RunResult, error) {
		return engine.WorkflowRun(ctx, in, false, false, engine.ProductBounds())
	}, workflow.RegisterOptions{Name: "parent"})
	env.OnActivity("CountTree", mock.Anything, mock.Anything).Return(1, nil)
	env.OnWorkflow(engine.RunWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.RunInput) (*engine.RunResult, error) {
		// The environment runs each mock in a goroutine of its own.
		env.mu.Lock()
		env.started = append(env.started, in)
		env.mu.Unlock()
		switch in.Input["n"] {
		case "fails":
			// The clock moves once every other call has started.
			if err := workflow.Sleep(ctx, time.Minute); err != nil {
				return nil, err
			}
			return nil, temporal.NewNonRetryableApplicationError("no", engine.ErrStepFailed, nil)
		case "hangs":
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return nil, err
			}
		}
		return &engine.RunResult{Output: map[string]any{"n": in.Input["n"]}}, nil
	})
	return env
}

func (env *callEnv) run(def ir.Definition, input map[string]any) (res runResult, err error) {
	env.ExecuteWorkflow("parent", engine.RunInput{Definition: def, Input: input, Initiator: "bob", InitiatorSystem: engine.SystemInbox})
	if err := env.GetWorkflowError(); err != nil {
		return res, err
	}
	return res, env.GetWorkflowResult(&res)
}

// A called run with a wrong input fails before its first step, and the worker's log says why.
func TestACalledRunTakesTheDeclaredInputs(t *testing.T) {
	def := one("other", false)
	def.Inputs = []ir.Input{{Name: "brief", Type: "string"}, {Name: "n", Type: "string", Default: "five"}}
	def.Output = map[string]string{"got": "${{ input.brief + ' ' + input.n }}"}
	for name, tt := range map[string]struct {
		input      map[string]any
		kind, want string
	}{
		"right":                       {map[string]any{"brief": "x", "n": nil}, "", ""},
		"too large with the defaults": {map[string]any{"brief": strings.Repeat("x", 1536<<10-15)}, engine.ErrInputTooLarge, "the input with its defaults is"},
		"misspelled":                  {map[string]any{"breef": "x"}, engine.ErrCallRefused, `the input "brief" is missing; there is no input "breef", only brief, n`},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCallEnv()
			env.OnActivity("LoadDefinition", mock.Anything, mock.Anything).Return(&def, nil)
			env.ExecuteWorkflow("parent", engine.RunInput{Input: tt.input, Call: &engine.Call{Ancestors: []string{"wave"}, Timeout: time.Hour, MaxOutput: 1000}})
			err := env.GetWorkflowError()
			if tt.kind == "" {
				require.NoError(t, err)
				var res engine.RunResult
				require.NoError(t, env.GetWorkflowResult(&res))
				require.Equal(t, map[string]any{"got": "x five"}, res.Output)
				require.Len(t, env.started, 1)
				return
			}
			require.Equal(t, tt.kind, engine.ErrorType(err))
			require.ErrorContains(t, err, tt.want)
			require.Empty(t, env.started)
			require.Equal(t, tt.kind == engine.ErrCallRefused, strings.Contains(env.logs.String(), "call refused"))
		})
	}
}

func TestARunReadsItsHistoryBeforeAStep(t *testing.T) {
	const mib = 1 << 20
	for name, tt := range map[string]struct {
		size, events int
		// call is the failure type of the call, and run the run's.
		call, run string
	}{
		"room for a call":      {39 * mib, 39_000, "", ""},
		"too large for a call": {41 * mib, 0, engine.ErrRunTooLarge, ""},
		"too long for a call":  {0, 40_001, engine.ErrRunTooLarge, ""},
		"too large for a step": {45*mib + 1, 0, "", engine.ErrRunTooLarge},
		"too long for a step":  {0, 46_001, "", engine.ErrRunTooLarge},
		"the last step's room": {45 * mib, 46_000, engine.ErrRunTooLarge, ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newCallEnv()
			env.SetCurrentHistorySize(tt.size)
			env.SetCurrentHistoryLength(tt.events)
			res, err := env.run(showSteps(one("child", true)), nil)
			if engine.ErrorType(err) != tt.run {
				t.Fatalf("the run ended with %v, want %q", err, tt.run)
			}
			if err == nil {
				if got := failureType(any(res.Steps["change"].Output)); got != tt.call {
					t.Errorf("the call ended %q, want %q", got, tt.call)
				}
			}
			if want := tt.call == "" && tt.run == ""; (len(env.started) == 1) != want {
				t.Errorf("%d runs started", len(env.started))
			}
		})
	}
}

func TestARunWithoutCallsStopsBeforeItsHistoryIsFull(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	env.SetCurrentHistorySize(46 << 20)
	_, err := run(t, env, definition(agentStep("a", "go")), nil)
	if engine.ErrorType(err) != engine.ErrRunTooLarge || !strings.Contains(err.Error(), "start a new run for the work that is left") || len(fake.Opens()) != 0 {
		t.Errorf("the run ended with %v after %d agent tasks, want RunTooLarge after none", err, len(fake.Opens()))
	}
}

// agentsAtOnce runs an agent for each of in's pull requests, and returns how many ran at once.
func agentsAtOnce(t *testing.T, env *testsuite.TestWorkflowEnvironment, message string, in map[string]any) int {
	t.Helper()
	now, most := 0, 0
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, _ engine.AgentStepInput) (*engine.AgentStepResult, error) {
		now++
		most = max(most, now)
		defer func() { now-- }()
		return &engine.AgentStepResult{Text: "ok"}, workflow.Sleep(ctx, time.Minute)
	})
	res, err := run(t, env, definition(forEachStep(50, false, agentStep("review", message))), in)
	if err != nil {
		t.Fatal(err)
	}
	if n, want := len(items(t, res)), len(in["prs"].([]any)); n != want {
		t.Errorf("%d items ended, want %d", n, want)
	}
	return most
}

// 20 of the longest replies fit in 5 MiB, and 1 KiB more has room for a short message.
func TestAgentsWaitForRoomInTheHistory(t *testing.T) {
	env := newEnv(t, nil)
	env.SetCurrentHistorySize(40<<20 - 1<<10)
	if n := agentsAtOnce(t, env, "PR ${{ item.number }}", prs(50)); n != 20 {
		t.Errorf("at most %d agents ran at once, want 20", n)
	}
}

// The history has room for four of the longest replies and 128 KiB more. The messages are just long enough to be
// stored, so a message in the history itself wouldn't fit.
func TestStoredMessagesTakeNoRoomInTheHistory(t *testing.T) {
	env := testutil.WorkflowEnv(newSuite())
	engine.Register(env, &engine.Activities{ExternalStorage: true}, inboxkey.Keys)
	env.SetCurrentHistorySize(45<<20 - 4*engine.MaxReplyBytes - 128<<10)
	in := prs(4)
	in["pad"] = strings.Repeat("p", engine.MaxReplyBytes)
	if n := agentsAtOnce(t, env, "PR ${{ item.number }} ${{ input.pad }}", in); n != 4 {
		t.Errorf("at most %d agents ran at once, want 4", n)
	}
}

func TestAnAgentNeedsRoomForItsMessage(t *testing.T) {
	message := agentStep("a", "PR ${{ input.pad }}")
	for name, tt := range map[string]struct {
		left int
		step ir.Step
	}{
		"the message and the reply don't fit together": {400 << 10, message},
		"a long message in a fan-out doesn't fit":      {280 << 10, forEachStep(1, true, message)},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
			env := newEnv(t, fake)
			env.SetCurrentHistorySize(45<<20 - tt.left)
			in := prs(1)
			in["pad"] = strings.Repeat("p", 300<<10)
			_, err := run(t, env, definition(tt.step), in)
			if engine.ErrorType(err) != engine.ErrRunTooLarge || len(fake.Opens()) != 0 {
				t.Errorf("the run ended with %v after %d agent tasks, want RunTooLarge after none", err, len(fake.Opens()))
			}
		})
	}
}

// Each first attempt leaves a task, and the child that ends it takes the room of an agent.
func TestEndingALeftTaskGivesItsRoomBack(t *testing.T) {
	env := newEnv(t, nil)
	env.SetCurrentHistorySize(40<<20 - 1<<10)
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
		if in.Attempt == 1 && in.Left == nil {
			return nil, temporal.NewNonRetryableApplicationError("no", engine.ErrAgentFailed, nil, engine.Left{Opening: engine.SendOpeningInput{MessageID: "m"}})
		}
		return &engine.AgentStepResult{Text: "ok"}, nil
	})
	if _, err := run(t, env, definition(forEachStep(50, false, tried(2, agentStep("review", "PR ${{ item.number }}")))), prs(50)); err != nil {
		t.Fatal(err)
	}
}

func TestAFullHistoryStopsAFanOutThatKeepsGoing(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	env.SetCurrentHistorySize(45<<20 - engine.MaxReplyBytes + 1)
	_, err := run(t, env, definition(forEachStep(50, true, agentStep("review", "PR ${{ item.number }}"))), prs(50))
	if engine.ErrorType(err) != engine.ErrRunTooLarge || len(fake.Opens()) != 0 {
		t.Errorf("the run ended with %v after %d agent tasks, want RunTooLarge after none", err, len(fake.Opens()))
	}
}

// The history has no room for more calls, and still has room for steps.
func TestARefusedCallFailsOnlyItsItem(t *testing.T) {
	env := newCallEnv()
	env.SetCurrentHistorySize(41 << 20)
	env.OnWorkflow(engine.AgentStepWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.AgentStepInput) (*engine.AgentStepResult, error) {
		if strings.HasSuffix(in.Message, "PR 2") {
			if err := workflow.Sleep(ctx, time.Minute); err != nil {
				return nil, err
			}
		}
		return &engine.AgentStepResult{Text: "ok"}, nil
	})
	res, err := env.run(showSteps(definition(forEachStep(2, true, agentStep("review", "PR ${{ item.number }}"), callStep("change", "child", false, nil)))), prs(2))
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range items(t, &res) {
		if got := inner(it, "review")["status"]; it["status"] != "failed" || got != "succeeded" {
			t.Errorf("an item ended %v after a review that %v, want failed after one that succeeded", it["status"], got)
		}
	}
}

// A message over the limit fails its item alone, because it never gets to the history.
func TestAMessageOverTheLimitFailsOnlyItsItem(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	env.SetCurrentHistorySize(44 << 20)
	in := prs(2)
	in["pad"] = strings.Repeat("p", 2<<20)
	res, err := run(t, env, definition(forEachStep(2, true, agentStep("review", "PR ${{ item.number }} ${{ index == 0 ? input.pad : '' }}"))), in)
	if err != nil {
		t.Fatal(err)
	}
	if its := items(t, res); its[0]["status"] != "failed" || its[1]["status"] != "succeeded" {
		t.Errorf("the items ended %v and %v, want failed and succeeded", its[0]["status"], its[1]["status"])
	}
}

// The calls of a parallel share what the run has left.
func TestAParallelsCallsShareTheOutput(t *testing.T) {
	env := newCallEnv()
	var branches [][]ir.Step
	for i := range 8 {
		branches = append(branches, []ir.Step{callStep(fmt.Sprint("c", i), "child", true, nil)})
	}
	if _, err := env.run(definition(parallelStep(true, branches...)), nil); err != nil {
		t.Fatal(err)
	}
	for _, in := range env.started {
		if in.Call.MaxOutput != 1<<20/8 {
			t.Errorf("a call may return %d bytes, want an eighth of 1 MiB", in.Call.MaxOutput)
		}
	}
	if len(env.started) != 8 {
		t.Errorf("%d runs started, want 8", len(env.started))
	}
}

func TestADroppedOutputIsLogged(t *testing.T) {
	const secret = "hunter2"
	large := strings.Repeat(secret, 1<<20/len(secret))
	for name, tt := range map[string]struct {
		output map[string]string
		pad    string
		want   string
	}{
		"kept":             {map[string]string{"a": "${{ input.pad }}"}, secret, ""},
		"output too large": {map[string]string{"a": "${{ input.pad }}", "b": "${{ input.pad }}"}, large, "the run's output is 2097"},
		"no output":        {nil, large, ""},
	} {
		env := newCallEnv()
		call := callStep("change", "child", true, map[string]string{"n": "${{ input.pad }}"})
		again := call
		again.Name = "again"
		def := definition(call, again)
		def.Output = tt.output
		res, err := env.run(def, map[string]any{"pad": tt.pad})
		if err != nil {
			t.Fatal(err)
		}
		wantLines := 0
		if tt.want != "" {
			wantLines = 1
		}
		log := env.logs.String()
		if strings.Count(log, "\n") != wantLines || !strings.Contains(log, tt.want) || strings.Contains(log, secret) {
			t.Errorf("%s: the log is %.400q", name, log)
		}
		if res.OutputDropped != (tt.want != "") || len(res.Calls) != 2 {
			t.Errorf("%s: the output dropped: %v, with %d calls listed, want 2", name, res.OutputDropped, len(res.Calls))
		}
	}
}

// Only a size drops an output. An expression that fails must fail the run.
func TestAFailingOutputFailsARunWithCalls(t *testing.T) {
	env := newCallEnv()
	def := one("child", true)
	def.Output = map[string]string{"a": "${{ input.missing }}"}
	if _, err := env.run(def, map[string]any{}); engine.ErrorType(err) != engine.ErrExpression || len(env.started) != 1 {
		t.Errorf("the run ended with %v after %d calls, want %s after 1", err, len(env.started), engine.ErrExpression)
	}
}

// The list of ended calls must not make a run's result too large.
func TestTheListOfCallsIsBounded(t *testing.T) {
	def := one("child", true)
	def.Steps[0].Workflow.Input["n"] = "${{ input.pad }}"
	def.Output = map[string]string{"a": "${{ input.pad }}"}
	for room, want := range map[int]int{1000: 1, 100: 0} {
		res, err := newCallEnv().run(def, map[string]any{"pad": strings.Repeat("x", engine.MaxValueBytes-room)})
		if err != nil || res.OutputDropped || len(res.Calls) != want {
			t.Errorf("with %d bytes left, the result lists %d calls, output dropped %v, %v; want %d calls", room, len(res.Calls), res.OutputDropped, err, want)
		}
	}
}

// The failure lists the call that failed and the one that its failure cancelled.
func TestAFailedRunListsItsCalls(t *testing.T) {
	var branches [][]ir.Step
	for _, n := range []string{"works", "fails", "hangs"} {
		branches = append(branches, []ir.Step{callStep(n, "child", false, map[string]string{"n": n})})
	}
	_, err := newCallEnv().run(definition(parallelStep(false, branches...)), nil)
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	if !ok || app.Type() != engine.ErrCalledRunFailed {
		t.Fatalf("the run ended with %v, want CalledRunFailed", err)
	}
	var ended []engine.CallEnd
	if err := app.Details(&ended); err != nil {
		t.Fatal(err)
	}
	got := map[string]engine.StepStatus{}
	for _, c := range ended {
		got[c.Step] = c.Status
	}
	want := map[string]engine.StepStatus{"works": engine.StatusSucceeded, "fails": engine.StatusFailed, "hangs": engine.StatusCanceled}
	if !maps.Equal(got, want) {
		t.Errorf("the failure lists %v, want %v", got, want)
	}
}

// b fails after a renders a value over the caller's limit, or before it.
func TestAFailingOutputFailsACalledRun(t *testing.T) {
	def := one("child", true)
	def.Output = map[string]string{"a": "${{ input.pad }}", "b": "${{ input.missing }}"}
	// The failure lists its calls when its caller takes that many bytes.
	for limit, want := range map[int]int{1000: 1, 50: 0} {
		for range 10 {
			env := newCallEnv()
			env.OnActivity("LoadDefinition", mock.Anything, mock.Anything).Return(&def, nil)
			env.ExecuteWorkflow("parent", engine.RunInput{
				Input: map[string]any{"pad": strings.Repeat("x", 2000)},
				Call:  &engine.Call{Ancestors: []string{"above"}, Timeout: time.Hour, MaxOutput: limit},
			})
			app, ok := errors.AsType[*temporal.ApplicationError](env.GetWorkflowError())
			if !ok || app.Type() != engine.ErrExpression || !strings.Contains(app.Message(), "missing") {
				t.Fatalf("the called run ended with %v, want an ExpressionError that names missing", env.GetWorkflowError())
			}
			var ended []engine.CallEnd
			if app.HasDetails() {
				if err := app.Details(&ended); err != nil {
					t.Fatal(err)
				}
			}
			if len(ended) != want {
				t.Errorf("with a caller that takes %d bytes, the failure lists %d calls, want %d", limit, len(ended), want)
			}
		}
	}
}
