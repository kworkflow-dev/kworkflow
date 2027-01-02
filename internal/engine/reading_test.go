package engine_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// planDocument is the plan of planned(), whose plan stage has a document. So the approval says the same after the
// agent answers a question, and the coder reads the plan that people saw.
func planDocument() ir.Definition {
	def := planned(5)
	def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	def.Stages[1].Approval.Title = "Go ahead?"
	def.Stages[2].Agent.Message = "Code ${{ steps.plan.document.text }}"
	return def
}

func approvalIDs(visit ...int) []string {
	var ids []string
	for _, v := range visit {
		ids = append(ids, gateID(v))
	}
	return ids
}

// coderRead is what the coder's agent was told first, per run of the fake, in order.
func coderRead(fake *fakea2a.Server) (out []string) {
	for _, m := range messages(fake) {
		if text, ok := strings.CutPrefix(m, "Code "); ok {
			out = append(out, strings.SplitN(text, "\n", 2)[0])
		}
	}
	return out
}

// One task ID is one text. A message that leaves the approval's text as it was opens the same task again, and one that
// changes it opens a task with a new ID. Whatever the agent answers, the coder reads the plan that was approved
// (TestOneTaskIDIsOneText).
func TestAMessageAtAnApprovalOpensItAgainForTheSameText(t *testing.T) {
	const a, b = `{"plan": "Step one."}`, `{"plan": "Step two."}`
	for name, tt := range map[string]struct {
		replies []fakea2a.Stage
		// tasks are the tasks that start, in order, and plan the text that is approved.
		tasks []string
		plan  string
	}{
		"a question":             {[]fakea2a.Stage{reply(`{"answer": "Yes."}`)}, approvalIDs(1, 1), "Step one."},
		"the plan with spaces":   {[]fakea2a.Stage{reply(`{"plan": "Step one. \n\n"}`)}, approvalIDs(1, 1), "Step one."},
		"the plan with a gap":    {[]fakea2a.Stage{reply(`{"plan": "Step   one."}`)}, approvalIDs(1, 2), "Step   one."},
		"broken JSON":            {[]fakea2a.Stage{reply(`{"plan": "Step two`)}, approvalIDs(1, 1), "Step one."},
		"prose":                  {[]fakea2a.Stage{reply("It is safe.")}, approvalIDs(1, 1), "Step one."},
		"an empty text":          {[]fakea2a.Stage{reply(`{"plan": ""}`)}, approvalIDs(1, 1), "Step one."},
		"a blank reply":          {[]fakea2a.Stage{reply(" ")}, approvalIDs(1, 1), "Step one."},
		"an agent that fails":    {[]fakea2a.Stage{{State: failed}}, approvalIDs(1, 1), "Step one."},
		"a new plan":             {[]fakea2a.Stage{reply(b)}, approvalIDs(1, 2), "Step two."},
		"a new plan with a talk": {[]fakea2a.Stage{reply(`{"answer": "Better.", "plan": "Step two."}`)}, approvalIDs(1, 2), "Step two."},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 0 {
					return []fakea2a.Stage{reply(a)}
				}
				if i <= len(tt.replies) {
					return []fakea2a.Stage{tt.replies[i-1]}
				}
				return []fakea2a.Stage{reply("done")}
			})
			env := newEnv(t, fake)
			g := watchGates(env)
			tell(env, time.Hour, "is it safe?")
			g.answer(3*time.Hour, len(slices.Compact(slices.Clone(tt.tasks))), engine.Response{Responder: "alice", Approved: true})
			res, err := run(t, env, planDocument(), nil)
			require.NoError(t, err)
			require.Equal(t, tt.tasks, g.started)
			require.Equal(t, "Step one.", g.inputs[0].Body)
			require.Equal(t, tt.plan, g.inputs[1].Body)
			require.Equal(t, []string{"Code " + tt.plan}, prefixed(coderRead(fake), "Code "), "the coder reads the plan that was approved")
			require.Equal(t, len(slices.Compact(slices.Clone(tt.tasks))), res.Steps["ok"].Visits, "the visit that a message ended is the one that opens again")
		})
	}
}

func prefixed(in []string, p string) (out []string) {
	for _, s := range in {
		out = append(out, p+s)
	}
	return out
}

// An approval's title can come from the plan stage's data, which a reply changes without changing the document. The
// task then has another text, so it has another ID, and the old ID's title can't be approved
// (TestOneTaskIDIsOneText).
func TestAReplyThatChangesOnlyTheTitleOpensANewTask(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A", "target": "staging"}`, `{"answer": "ok", "target": "PRODUCTION"}`, "done"}[min(i, 2)])}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, time.Hour, "where?")
	g.answer(3*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
	def := planDocument()
	def.Stages[1].Approval.Title = "Deploy to ${{ steps.plan.output.data.?target.orValue('') }}?"
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	var titles []string
	for _, in := range g.inputs {
		titles = append(titles, in.Title)
	}
	require.Equal(t, []string{"Deploy to staging?", "Deploy to PRODUCTION?"}, titles)
	require.NotEqual(t, g.started[0], g.started[1])
}

// A message uses up no visit, whether the approval opens again or the plan changes, with maxVisits 1 on the approval
// and on a stage between the plan and the approval (TestMessagesUseUpNoVisits).
func TestAMessageAtAnApprovalUsesUpNoVisit(t *testing.T) {
	for name, between := range map[string]bool{"on the approval": false, "on a stage between": true} {
		for _, again := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, plan changed %v", name, !again), func(t *testing.T) {
				replies := []string{`{"plan": "A"}`, `{"plan": "B"}`, "review", "done"}
				if again {
					replies[1] = `{"answer": "ok"}`
				}
				fake := fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply(replies[min(i, 3)])} })
				env := newEnv(t, fake)
				g := watchGates(env)
				tell(env, time.Hour, "change it")
				g.answer(3*time.Hour, map[bool]int{true: 1, false: 2}[again], engine.Response{Responder: "alice", Approved: true})
				def := planDocument()
				def.Stages[1].MaxVisits = 1
				if between {
					def.Stages[0].Next = []ir.Transition{to("check")}
					def.Stages = append(def.Stages, stage(agentStep("check", "Check it, visit ${{ string(steps.check.visits) }}"), 1, to("ok")))
				}
				_, err := run(t, env, def, nil)
				require.NoError(t, err)
				require.Len(t, g.started, 2)
			})
		}
	}
}

// The plan stage's latest visit was skipped by its if, and a message comes at the approval after it. The agent answers,
// and the run goes on (TestAnAnswerAfterASkipKeepsTheResult).
func TestAMessageAtAnApprovalAfterASkippedPlan(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A"}`, `{"answer": "x"}`, "done"}[min(i, 2)])}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	g.answer(time.Hour, 1, engine.Response{Responder: "alice", Approved: false})
	tell(env, 2*time.Hour, "why?")
	g.answer(4*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
	def := planDocument()
	def.Stages[0].If = "steps.plan.visits <= 1"
	def.Stages[1].Approval.Title = "Go?"
	def.Stages[1].Next = []ir.Transition{when("steps.ok.output.approved", "code"), to("plan")}
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, approvalIDs(1, 2, 2), g.started)
	require.Equal(t, []string{"Code A"}, prefixed(coderRead(fake), "Code "))
}

// The receiver reads the approval as replied for as long as it answers (TestRepliedLastsForOneVisit).
func TestTheApprovalReadsRepliedWhileTheAgentAnswers(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A"}`, `{"answer": "x"}`, "done"}[min(i, 2)])}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, time.Hour, "why?")
	g.answer(3*time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	def := planDocument()
	def.Stages[0].Agent.Message = "ok is ${{ steps.ok.status }}"
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	var told []string
	for _, m := range messages(fake) {
		told = append(told, strings.SplitN(m, "\n", 2)[0])
	}
	require.Contains(t, told, "ok is replied")
}

// The run says which approval its agent answers a message for, from the message that ended its task until the approval
// asks again, and the stage that answers is the current one (TestATaskIsNotOverWhileTheAgentReads).
func TestTheRunSaysWhichApprovalItsAgentAnswersFor(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return busy(reply(`{"answer": "x"}`))
		}
		return []fakea2a.Stage{reply(`{"plan": "A"}`)}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, time.Hour, "why?")
	var reading, after engine.RunStatus
	env.RegisterDelayedCallback(func() { reading = queryStatus(t, env) }, time.Hour+time.Second)
	env.RegisterDelayedCallback(func() { after = queryStatus(t, env) }, 2*time.Hour)
	g.answer(3*time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	_, err := run(t, env, planDocument(), nil)
	require.NoError(t, err)
	require.Equal(t, "ok", reading.Reading)
	require.Equal(t, "plan", reading.Current().Name)
	require.Equal(t, "", after.Reading)
}

// Two messages come while the agent answers. It reads both in order, and the approval opens again once.
func TestTwoMessagesWhileTheAgentAnswersAreBothRead(t *testing.T) {
	fake := fakea2a.New(nil)
	env := newEnv(t, fake)
	fake.Plan = func(i int) []fakea2a.Stage {
		if i == 1 {
			tell(env, 2*time.Second, "second")
		}
		return busy(reply(fmt.Sprintf(`{"plan": "Step one.", "n": %d}`, i)))
	}
	g := watchGates(env)
	tell(env, time.Hour, "first")
	g.answer(3*time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	_, err := run(t, env, planDocument(), nil)
	require.NoError(t, err)
	var read []string
	for _, o := range fake.Opens()[1:] {
		read = append(read, texts(t, o)...)
	}
	require.Equal(t, []string{"first", "second"}, read[:2], "each message is read once, in order")
	require.Equal(t, approvalIDs(1, 1), g.started)
}

// A second message comes at each moment from the start of the first answer to past its end, even as the approval
// would open again. Each is read once and in order, and the plan that the coder reads is the one that ended up approved.
func TestASecondMessageAtTheEndOfTheAnswerIsNotLost(t *testing.T) {
	for _, second := range []string{`{"answer": "x"}`, `{"plan": "C"}`} {
		for d := range 6 {
			t.Run(fmt.Sprintf("%s %dms", second, d), func(t *testing.T) {
				fake := fakea2a.New(func(i int) []fakea2a.Stage {
					return []fakea2a.Stage{reply([]string{`{"plan": "A"}`, `{"plan": "B"}`, second}[min(i, 2)])}
				})
				env := newEnv(t, fake)
				g := watchGates(env)
				tell(env, time.Hour, "one")
				tell(env, time.Hour+time.Duration(d)*time.Millisecond, "two")
				g.answer(3*time.Hour, 3, engine.Response{Responder: "alice", Approved: true})
				g.answer(3*time.Hour, 4, engine.Response{Responder: "alice", Approved: true})
				_, err := run(t, env, planDocument(), nil)
				require.NoError(t, err)
				var told []string
				for _, o := range fake.Opens()[1:] {
					told = append(told, texts(t, o)...)
				}
				require.Subset(t, told, []string{"one", "two"})
				require.Less(t, slices.Index(told, "one"), slices.Index(told, "two"))
				require.Len(t, slices.DeleteFunc(slices.Clone(told), func(s string) bool { return s != "one" }), 1, "read once")
				require.Len(t, slices.DeleteFunc(slices.Clone(told), func(s string) bool { return s != "two" }), 1, "read once")
			})
		}
	}
}

// An agent that hangs, a stop and a nearly full history end the answer as they end any other: the approval opens
// again with its whole deadline, the run stops, and a full history keeps a message from closing the approval.
func TestAnAnswerThatEndsEarlyOrLateStillOpensTheApprovalAgain(t *testing.T) {
	for name, tt := range map[string]struct {
		second fakea2a.Stage
		// cancel stops the run while the agent answers. full says that the history is nearly full by then.
		cancel, full bool
	}{
		"an agent that hangs": {second: fakea2a.Stage{State: working, Polls: 100000}},
		"a stop":              {second: fakea2a.Stage{State: working, Polls: 3}, cancel: true},
		"a full history":      {second: reply(`{"answer": "Yes."}`), full: true},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i == 1 {
					return []fakea2a.Stage{tt.second}
				}
				return []fakea2a.Stage{reply(`{"plan": "Step one."}`)}
			})
			env := newEnv(t, fake)
			g := watchGates(env)
			tell(env, time.Hour, "is it safe?")
			var reading engine.RunStatus
			env.RegisterDelayedCallback(func() { reading = queryStatus(t, env) }, time.Hour+time.Second)
			if tt.cancel {
				env.RegisterDelayedCallback(env.CancelWorkflow, time.Hour+2*time.Second)
			}
			if tt.full {
				env.RegisterDelayedCallback(func() { env.SetCurrentHistoryLength(25_601) }, 30*time.Minute)
			}
			visit := 1
			if tt.full {
				visit = 2
			}
			g.answer(6*time.Hour, visit, engine.Response{Responder: "alice", Approved: true})
			_, err := run(t, env, planDocument(), nil)
			if tt.cancel {
				require.ErrorContains(t, err, "canceled")
				require.Equal(t, "ok", reading.Reading)
				return
			}
			require.NoError(t, err)
			if tt.full {
				require.Equal(t, approvalIDs(1, 2), g.started, "the approval no longer takes messages, so its text differs")
				require.Equal(t, "", g.inputs[1].DiscussWith, "a message no longer closes an approval that history has no room for")
				return
			}
			require.Equal(t, approvalIDs(1, 1), g.started)
			require.Equal(t, "plan", g.inputs[1].DiscussWith)
			require.True(t, g.inputs[1].DeadlineAt.After(g.inputs[0].DeadlineAt.Add(time.Hour)), "the approval has its whole deadline again")
		})
	}
}

// A message at an approval is no visit of it, whether the approval opens again or the plan changes: the coder reads
// steps.ok.visits as 1 (TestMessagesUseUpNoVisits).
func TestAMessageAtAnApprovalIsNoVisitOfIt(t *testing.T) {
	for name, tt := range map[string]struct {
		second string
		last   int
	}{"the same text": {`{"answer": "x"}`, 1}, "a new plan": {`{"plan": "B"}`, 2}} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				return []fakea2a.Stage{reply([]string{`{"plan": "A"}`, tt.second, "done"}[min(i, 2)])}
			})
			env := newEnv(t, fake)
			g := watchGates(env)
			tell(env, time.Hour, "why?")
			g.answer(3*time.Hour, tt.last, engine.Response{Responder: "alice", Approved: true})
			def := planDocument()
			def.Stages[2].Agent.Message = "Code after ${{ string(steps.ok.visits) }} visits"
			_, err := run(t, env, def, nil)
			require.NoError(t, err)
			require.Equal(t, []string{"after 1 visits"}, coderRead(fake))
		})
	}
}

// Without a document, an approval that a message ended opens a new task even when its text says the same, because the
// text can hide what changed: the merge approval's title stays while the coder pushes another commit
// (TestWithoutADocumentAMessageOpensANewTask).
func TestWithoutADocumentAMessageOpensANewTask(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		stage := reply([]string{`{"sha": "c1"}`, `{"sha": "c2"}`, "done"}[min(i, 2)])
		if i == 1 {
			return busy(stage)
		}
		return []fakea2a.Stage{stage}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, time.Hour, "also drop the table")
	var working engine.RunStatus
	env.RegisterDelayedCallback(func() { working = queryStatus(t, env) }, time.Hour+time.Second)
	g.answer(3*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
	ok := approvalStep(true)
	ok.Timeout = 24 * time.Hour
	ok.Approval.Title = "Merge the pull request?"
	def := graph("code", stage(agentStep("code", "Code it."), 5, to("ok")), stage(ok, 5, to("merge")),
		stage(agentStep("merge", "Merge ${{ steps.code.output.data.sha }}"), 1, to(ir.End)))
	def.MessagesTo = []string{"code"}
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, "code", working.Current().Name)
	require.Empty(t, working.Reading, "the old task can't open again")
	require.Equal(t, approvalIDs(1, 2), g.started)
}

// A rejection after a question is a round of its own, so the approval that it leads to is a new task and never the
// ID that was decided (TestARejectionAfterAQuestionOpensANewTask).
func TestARejectionAfterAQuestionOpensANewTask(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A"}`, `{"answer": "x"}`, `{"plan": "A"}`, "done"}[min(i, 3)])}
	})
	env := newEnv(t, fake)
	g := watchGates(env)
	tell(env, time.Hour, "why?")
	g.answer(2*time.Hour, 1, engine.Response{Responder: "alice", Approved: false})
	g.answer(4*time.Hour, 2, engine.Response{Responder: "alice", Approved: true})
	def := planDocument()
	def.Stages[1].Next = []ir.Transition{when("steps.ok.output.approved", "code"), to("plan")}
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, approvalIDs(1, 1, 2), g.started)
}

// The run stops reading when a stage starts that no message led back to, such as the coder and the approval after it
// (TestTheRunStopsReadingWhenAnotherStageStarts).
func TestTheRunStopsReadingWhenAnotherStageStarts(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{reply([]string{`{"plan": "A"}`, `{"answer": "x", "skip": true}`, "done"}[min(i, 2)])}
	})
	env := newEnv(t, fake)
	watchGates(env)
	tell(env, time.Hour, "just do it")
	var st engine.RunStatus
	env.RegisterDelayedCallback(func() { st = queryStatus(t, env) }, 20*time.Hour)
	def := planDocument()
	hold := approvalStep(true)
	hold.Name, hold.Timeout, hold.Approval.Title = "deploy", 24*time.Hour, "Deploy?"
	def.Stages[0].Next = []ir.Transition{when("steps.plan.output.data.?skip.orValue(false)", "code"), to("ok")}
	def.Stages[2].Next = []ir.Transition{to("deploy")}
	def.Stages[2].Timeout = 30 * time.Hour
	def.Stages = append(def.Stages, stage(hold, 1, to(ir.End)))
	_, _ = run(t, env, def, nil)
	require.Equal(t, "deploy", st.Current().Name)
	require.Empty(t, st.Reading)
}

// The text of a task is its title, its body, its document and where a message goes. A task that says the same keeps its
// ID only when all of them are the same (TestATasksTextIsAllThatItShows).
func TestATasksTextIsAllThatItShows(t *testing.T) {
	base := engine.TaskInput{Title: "Go?", Body: "Step one.", Document: &engine.TaskDocument{Step: "plan", Name: "Plan", Version: 1}, DiscussWith: "plan"}
	same := engine.TaskText(base)
	for name, change := range map[string]func(*engine.TaskInput){
		"title":        func(in *engine.TaskInput) { in.Title = "Go now?" },
		"body":         func(in *engine.TaskInput) { in.Body = "Step two." },
		"the document": func(in *engine.TaskInput) { in.Document = &engine.TaskDocument{Step: "plan", Name: "Plan", Version: 2} },
		"no document":  func(in *engine.TaskInput) { in.Document = nil },
		"discussWith":  func(in *engine.TaskInput) { in.DiscussWith = "" },
	} {
		t.Run(name, func(t *testing.T) {
			in := base
			change(&in)
			require.NotEqual(t, same, engine.TaskText(in))
		})
	}
	in := base
	in.Policy.Users = []string{"bob"}
	require.Equal(t, same, engine.TaskText(in), "who may answer is no part of what is shown")
}
