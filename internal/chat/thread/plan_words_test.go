package thread

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	yes      = "Yes, it changes only the login page."
	planText = "1. Add a cache.\n2. Test it."
	goAhead  = "{b:Go ahead?}\n> " + planText
	open     = "\n~ Or reply here with a question or a change.\n[Approve]\n[Reject]"
	sameNow  = "\nThe plan is the same. <You can decide here.: "
)

// planTalk is the thread of a run whose plan has a document, or none, while people write about it.
type planTalk struct {
	*world
	run  inbox.RunDetail
	task inbox.TaskItem
}

func newPlanTalk(t *testing.T, document bool) *planTalk {
	p := &planTalk{run: deciding("lead"), task: approval("t1", "Go ahead?")}
	p.task.Step, p.task.DiscussWith, p.task.Body = "approve_plan", "plan", planText
	if document {
		p.task.Document = &engine.TaskDocument{Step: "plan", Name: "Plan", Version: 1}
		p.run.Documents = []engine.RunDocument{{Step: "plan", Name: "Plan", Version: 1}}
	}
	p.run.Tasks = []inbox.TaskItem{p.task}
	p.world = newWorld(t, p.run)
	p.begins()
	return p
}

// shows has the inbox show the run after change, which keeps what the thread's messages did to it.
func (p *planTalk) shows(change func(run *inbox.RunDetail)) {
	p.run.Messages, p.run.Waiting = p.Run(stubRun).Messages, p.Run(stubRun).Waiting
	change(&p.run)
	p.show(p.run)
}

// reads has the planner read the messages, which ended the approval.
func (p *planTalk) reads() {
	p.shows(func(run *inbox.RunDetail) {
		now := p.env.Now()
		*run = runs(ends(*run, "approve_plan", engine.StatusReplied), "plan", &now)
		*run = with(*run, "plan", func(s *engine.StepState) {
			s.TakesMessages, s.Report, s.Back = true, "", &engine.Return{From: "approve_plan", Visit: "approve_plan/1", Status: engine.StatusReplied}
		})
		run.Decisions = append(run.Decisions, engine.TaskDecision{Task: p.task.ID, Step: "approve_plan", Outcome: engine.OutcomeReplied})
		run.Discussed, run.Waiting = run.Messages, nil
		if p.task.Document != nil {
			run.Reading = "approve_plan"
		}
	})
}

// says records the planner's answer to the messages up to number.
func (p *planTalk) says(number int, answer string) {
	p.shows(func(run *inbox.RunDetail) {
		run.MessageReports = append(slices.Clone(run.MessageReports), engine.MessageReport{Step: "plan", Number: number, At: p.env.Now(), Report: answer})
		*run = reports(*run, "plan", answer)
	})
}

// asks has the approval ask again, after change to its task.
func (p *planTalk) asks(change func(task *inbox.TaskItem)) {
	p.shows(func(run *inbox.RunDetail) {
		now := p.env.Now()
		change(&p.task)
		*run = runs(ends(*run, "plan", engine.StatusSucceeded), "approve_plan", &now)
		run.Reading, run.Tasks = "", []inbox.TaskItem{p.task}
		if p.task.Document != nil {
			run.Documents = []engine.RunDocument{{Step: "plan", Name: "Plan", Version: p.task.Document.Version}}
		}
	})
}

func (p *planTalk) question(answer string) {
	p.then(func() { p.say(alice, "is it safe?") })
	p.then(p.reads)
	p.then(func() { p.says(p.run.Messages, answer) })
	p.then(func() { p.asks(func(*inbox.TaskItem) {}) })
}

// approves has the run go on to the step called next after an approval in the inbox.
func (p *planTalk) approves(next string) {
	p.shows(func(run *inbox.RunDetail) {
		now := p.env.Now()
		*run = runs(ends(*run, "approve_plan", engine.StatusSucceeded), next, &now)
		*run = with(*run, "approve_plan", func(s *engine.StepState) { s.Ended = &now })
		run.Decisions = append(run.Decisions, engine.TaskDecision{Task: p.task.ID, Step: "approve_plan", Outcome: engine.OutcomeApproved})
	})
}

func same(*inbox.TaskItem) {}

func version(n int, text string) func(*inbox.TaskItem) {
	return func(task *inbox.TaskItem) {
		task.ID, task.Body, task.Document = "t"+string(rune('0'+n)), text, &engine.TaskDocument{Step: "plan", Name: "Plan", Version: n}
	}
}

// requires has the run close and compares the thread, less the last line.
func (p *planTalk) requires(want ...string) {
	p.t.Helper()
	p.then(p.close)
	p.lives()
	got := p.shown()
	require.Equal(p.t, want, got[:len(got)-1])
}

func (p *planTalk) link() string { return sameNow + p.post(taskKey+p.task.ID).ID + ">" }

// A message to a wait after a question about the plan: the old answer doesn't come again.
func TestAMessageToAWaitAfterAQuestion(t *testing.T) {
	p := newPlanTalk(t, true)
	p.question(yes)
	p.then(func() { p.approves("ci") })
	p.then(func() {
		p.shows(func(run *inbox.RunDetail) {
			*run = with(*run, "ci", func(s *engine.StepState) { s.MessagesTo = "implement" })
		})
	})
	p.then(func() { p.say(alice, "rename the flag") })
	p.then(func() {
		shown := p.shown()
		require.Equal(t, "Got your message. I'll go back to {b:Write the fix} with it.", shown[len(shown)-1])
		require.Equal(t, 1, strings.Count(strings.Join(shown, "\n"), yes), "%q", shown)
	})
	p.then(p.close)
	p.lives()
}

// The document stays the same and the approval's title changes.
func TestAnAnswerThatChangesOnlyTheTitle(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "is it safe?") })
	p.then(p.reads)
	p.then(func() { p.says(1, yes) })
	p.then(func() { p.asks(func(task *inbox.TaskItem) { task.ID, task.Title = "t2", "Go ahead on Friday?" }) })
	p.then(func() {
		require.Equal(t, []string{goAhead + "\n~ " + askingAgain, "> " + yes, "{b:Go ahead on Friday?}\n> " + planText + open}, p.shown())
	})
	p.then(p.close)
	p.lives()
}

// An old post names its version only when there is a later one.
func TestAVersionNeedsALaterOne(t *testing.T) {
	for name, tt := range map[string]struct {
		goesOn func(p *planTalk)
		want   string
	}{
		"somebody stops the run": {func(p *planTalk) { p.shows(func(run *inbox.RunDetail) { run.Stopping = true }) }, cameFirst},
		"the plan's stage goes on elsewhere": {func(p *planTalk) {
			p.shows(func(run *inbox.RunDetail) { *run = moves(*run, "plan", "", "implement"); run.Reading = "" })
		}, cameFirst},
		"with a new version": {func(p *planTalk) {
			p.shows(func(run *inbox.RunDetail) {
				*run = moves(*run, "plan", "", "implement")
				run.Reading, run.Documents = "", []engine.RunDocument{{Step: "plan", Name: "Plan", Version: 2}}
			})
		}, "This was version 1."},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlanTalk(t, true)
			p.then(func() { p.say(alice, "is it safe?") })
			p.then(p.reads)
			p.then(func() { tt.goesOn(p) })
			p.after(10*time.Minute, func() { require.Equal(t, goAhead+"\n~ "+tt.want, p.shown()[0]) })
			p.then(p.close)
			p.lives()
		})
	}
}

// Alice asks and bob wants a change in one reading, so alice's answer isn't what changed.
func TestWhatChangedIsTheLastAnswer(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "is it safe?") })
	p.then(p.reads)
	p.then(func() { p.say(bob, "test the size too") })
	p.then(func() { p.says(1, yes) })
	p.then(func() { p.says(2, "I added a test for the size.") })
	p.then(func() { p.shows(func(run *inbox.RunDetail) { run.Waiting = nil }) })
	p.then(func() { p.asks(version(2, "1. Test the size.")) })
	p.requires(goAhead+"\n~ This was version 1.", "~ <@UALICE>: \"is it safe?\"\n> "+yes,
		"I changed the plan. This is version 2.\n> I added a test for the size.\n{b:Go ahead?}\n> 1. Test the size.\n~ "+endedWithRun)
}

// The chat service refuses the edits of the held post, so it stays as it is, and the click is still told.
func TestAPostThatCannotBeHeld(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "is it safe?"); p.Always("Change", chattest.Refused) })
	p.then(p.reads)
	p.after(30*time.Minute, func() { require.Equal(t, []string{goAhead + open}, p.shown()) })
	p.then(func() { p.says(1, yes) })
	p.then(func() { p.asks(same) })
	p.after(30*time.Minute, func() {
		p.click(p.post(taskKey+"t1"), alice, "Approve")
		p.approves("implement")
	})
	p.after(30*time.Minute, func() { require.Contains(t, p.shown(), "Go ahead?\n<@UALICE> approved. I'm on it.") })
	p.then(p.close)
	p.lives()
}

// "I'm on it." is true only when an agent goes on at once after the last decision, and then no second line says that
// it was approved.
func TestWhenImOnIt(t *testing.T) {
	const done = "I fixed it."
	click := func(p *planTalk) { p.click(p.post(taskKey+"t1"), alice, "Approve") }
	later := func(run *inbox.RunDetail) { *run = moves(*run, "implement", done, "ci") }
	for name, tt := range map[string]struct {
		steps []func(p *planTalk)
		want  string
		posts int
	}{
		"a click":      {[]func(*planTalk){func(p *planTalk) { click(p); p.approves("implement") }, func(p *planTalk) { p.shows(later) }}, "<@UALICE> approved. I'm on it.", 2},
		"in the inbox": {[]func(*planTalk){func(p *planTalk) { p.approves("implement") }, func(p *planTalk) { p.shows(later) }}, "Approved in the inbox. I'm on it.", 2},
		"a stop": {[]func(*planTalk){func(p *planTalk) {
			click(p)
			p.approves("implement")
			p.shows(func(run *inbox.RunDetail) { run.Stopping = true })
		}}, "<@UALICE> approved.", 1},
		"an agent after a wait": {[]func(*planTalk){func(p *planTalk) { click(p); p.approves("ci") }, func(p *planTalk) {
			p.shows(func(run *inbox.RunDetail) { *run = moves(*run, "ci", "", "implement") })
		}}, "<@UALICE> approved.", 2},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlanTalk(t, true)
			for _, step := range tt.steps {
				p.after(20*time.Minute, func() { step(p) })
			}
			p.after(20*time.Minute, func() {
				shown := p.shown()
				require.Equal(t, goAhead+"\n~ "+tt.want, shown[0])
				require.Len(t, shown, tt.posts, "%q", shown)
				if strings.HasSuffix(tt.want, onIt) {
					require.NotContains(t, strings.Join(shown[1:], "\n"), "pproved")
				}
			})
			p.then(p.close)
			p.lives()
		})
	}
	t.Run("an old tool approval", func(t *testing.T) {
		p := newPlanTalk(t, true)
		tool := inbox.TaskItem{ID: "tool", Kind: engine.KindToolApproval, Title: "Push it?", Step: "plan"}
		p.then(func() { p.shows(func(run *inbox.RunDetail) { run.Tasks = append(run.Tasks, tool) }) })
		p.then(func() {
			p.click(p.post(taskKey+"tool"), alice, "Approve")
			p.shows(func(run *inbox.RunDetail) { run.Tasks = run.Tasks[:1] })
		})
		p.then(func() { p.approves("implement") })
		p.requires(goAhead+"\n~ Approved in the inbox. I'm on it.", "{b:Push it?}\n~ <@UALICE> approved.")
	})
}

// A question about version 2 leaves in its post what changed, and a long plan keeps its text while I read.
func TestAHeldPostKeepsItsText(t *testing.T) {
	long := strings.TrimSpace(strings.Repeat("Add a cache. ", 57))
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "test the size too") })
	p.then(p.reads)
	p.then(func() { p.says(1, "I added a test for the size.") })
	p.then(func() { p.asks(version(2, long)) })
	two := "I changed the plan. This is version 2.\n> I added a test for the size.\n{b:Go ahead?}\n> " + long
	p.then(func() { require.Equal(t, two+open, p.shown()[1]); p.say(alice, "is it safe?") })
	p.then(p.reads)
	p.then(func() { require.Equal(t, two+"\n~ "+readingFirst, p.shown()[1]); p.says(2, yes) })
	p.then(func() { p.asks(same) })
	p.then(func() {
		require.Equal(t, []string{goAhead + "\n~ This was version 1.", two + open, "> " + yes + p.link()}, p.shown())
	})
	p.then(p.close)
	p.lives()
}

// A message from the page or from kw gets its answer in the thread.
func TestAnAnswerToAMessageFromOutside(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.shows(func(run *inbox.RunDetail) { run.Messages = 1 }) })
	p.then(p.reads)
	p.then(func() { p.says(1, yes) })
	p.then(func() { p.asks(same) })
	p.requires(goAhead+"\n~ "+endedWithRun, "> "+yes)
}

// Without a document, no line speaks of a plan, and an answer that the approval has shows once.
func TestAnApprovalWithoutADocument(t *testing.T) {
	t.Run("the body has the answer", func(t *testing.T) {
		p := newPlanTalk(t, false)
		p.then(func() { p.say(alice, "is it safe?") })
		p.then(p.reads)
		p.then(func() { require.Equal(t, []string{goAhead + "\n~ " + readingFirst}, p.shown()); p.says(1, yes) })
		p.then(func() { p.asks(func(task *inbox.TaskItem) { task.ID, task.Body = "t2", "The coder says:\n"+yes }) })
		p.then(func() {
			require.Equal(t, []string{goAhead + "\n~ " + askingAgain, "{b:Go ahead?}\n> The coder says:\n" + yes + open}, p.shown())
		})
		p.then(p.close)
		p.lives()
	})
	t.Run("the answer fails", func(t *testing.T) {
		p := newPlanTalk(t, false)
		p.then(func() { p.say(alice, "is it safe?") })
		p.then(p.reads)
		p.then(func() { p.asks(func(task *inbox.TaskItem) { task.ID = "t2" }) })
		p.then(func() { p.shows(func(run *inbox.RunDetail) { run.Waiting = []int{1} }) })
		p.then(p.close)
		p.lives()
		require.NotContains(t, strings.Join(p.shown(), "\n"), "The plan stays")
	})
}

// Two messages that end one approval have one answer, which names both people.
func TestOneAnswerForTwoMessages(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "is it safe?"); p.say(bob, "is it quick?") })
	p.then(p.reads)
	p.then(func() { p.says(2, yes) })
	p.then(func() { p.asks(same) })
	p.then(func() {
		require.Equal(t, []string{goAhead + open, "~ <@UALICE>: \"is it safe?\"\n~ <@UBOB>: \"is it quick?\"\n> " + yes + p.link()}, p.shown())
	})
	p.then(p.close)
	p.lives()
}

// A writer who changes a message after its answer hears that this comes too late, also when a new version's post had
// the answer. The quote of the message goes, and with a deleted one its answer.
func TestAChangeAfterTheAnswer(t *testing.T) {
	for name, tt := range map[string]struct {
		asks func(*inbox.TaskItem)
		gone bool
		want string
	}{
		"edited":                {same, false, "> " + yes + "\nThe plan is the same. You can decide here.\n<@UALICE>" + editedLate},
		"deleted":               {same, true, "The plan is the same. You can decide here.\n<@UALICE>" + deletedLate},
		"edited, a new version": {version(2, "1. Test the size."), false, "Got your message.\n<@UALICE>" + editedLate},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlanTalk(t, true)
			var e chat.Event
			p.then(func() { e = p.say(alice, "is it safe?") })
			p.then(func() { p.say(bob, "@carol look") })
			p.then(p.reads)
			p.then(func() { p.says(1, yes) })
			p.then(func() { p.asks(tt.asks) })
			p.then(func() {
				if tt.gone {
					p.deliver(p.Delete(p.place, e.Message.ID))
				} else {
					p.deliver(p.Edit(e, "is it slow?"))
				}
			})
			p.then(func() {
				shown := p.shown()
				require.Equal(t, tt.want, strings.ReplaceAll(shown[len(shown)-1], "<You can decide here.: "+p.post(taskKey+"t1").ID+">", "You can decide here."))
			})
			p.then(p.close)
			p.lives()
		})
	}
}

// An agent that gives its whole reply again has no answer in it.
func TestAnAnswerThatSaysNothingNew(t *testing.T) {
	p := newPlanTalk(t, true)
	p.run.Earlier = []engine.StepState{{Name: "plan", Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 1, Report: planned}}
	p.question(planned)
	p.then(func() {
		require.Equal(t, "I read your message. The plan stays as it is. <You can decide here.: "+p.post(taskKey+"t1").ID+">", p.shown()[len(p.shown())-1])
	})
	p.then(p.close)
	p.lives()
}

// The run stops or ends without an answer to a question, and the thread says so once.
func TestAQuestionThatNobodyAnswers(t *testing.T) {
	const unanswered = "I didn't get to answer 1 message."
	stop := func(p *planTalk) { p.shows(func(run *inbox.RunDetail) { run.Stopping = true }) }
	for name, tt := range map[string]struct {
		steps []func(p *planTalk)
		want  string
	}{
		"a stop while I read":     {[]func(*planTalk){stop}, unanswered},
		"an end while I read":     {nil, unanswered},
		"a stop after the answer": {[]func(*planTalk){func(p *planTalk) { p.says(1, yes) }, stop}, ""},
		"an end after the answer": {[]func(*planTalk){func(p *planTalk) { p.says(1, yes) }}, ""},
		"an end after \"thanks\"": {[]func(*planTalk){func(p *planTalk) { p.asks(same) }}, ""},
		"an answer that failed": {[]func(*planTalk){func(p *planTalk) {
			p.asks(same)
			p.shows(func(run *inbox.RunDetail) { run.Waiting = []int{1} })
		}}, "1 message still waited for me, and I didn't get to answer it."},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPlanTalk(t, true)
			p.then(func() { p.say(alice, "is it safe?") })
			p.then(p.reads)
			for _, step := range tt.steps {
				p.then(func() { step(p) })
			}
			p.then(p.close)
			p.lives()
			shown := strings.Join(p.shown(), "\n")
			if tt.want != "" {
				require.Contains(t, shown, tt.want)
			}
			require.Equal(t, len(tt.want) > 0, strings.Contains(shown, "didn't get to answer"), shown)
			require.LessOrEqual(t, strings.Count(shown, "didn't get to answer"), 1, shown)
		})
	}
}

// After an answer that failed, the next message at the approval has one answer for both.
func TestANewMessageAfterAFailedAnswer(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "is it safe?") })
	p.then(p.reads)
	p.then(func() {
		p.asks(same)
		p.shows(func(run *inbox.RunDetail) { run.Waiting = []int{1} })
	})
	failed := "I couldn't answer your message yet. The plan stays as it is. Write to me and I'll try again."
	p.then(func() { require.Equal(t, []string{goAhead + open, failed}, p.shown()); p.say(alice, "hello?") })
	p.then(p.reads)
	p.then(func() { p.says(2, yes) })
	p.then(func() { p.asks(same) })
	p.then(func() { require.Equal(t, []string{goAhead + open, failed, "> " + yes + p.link()}, p.shown()) })
	p.then(p.close)
	p.lives()
}

// A second approval shows the version that the first one showed, so nothing changed.
func TestTwoApprovalsOfOneVersion(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "test the size too") })
	p.then(p.reads)
	p.then(func() { p.says(1, "I added a test for the size.") })
	p.then(func() { p.asks(version(2, "1. Test the size.")) })
	p.then(func() {
		p.shows(func(run *inbox.RunDetail) {
			now := p.env.Now()
			*run = ends(*run, "approve_plan", engine.StatusSucceeded)
			gate := run.Steps[slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == "approve_plan" })]
			gate.Name = "approve_cost"
			run.Steps = append(run.Steps, gate)
			*run = runs(*run, "approve_cost", &now)
			run.Decisions = append(run.Decisions, engine.TaskDecision{Task: "t2", Step: "approve_plan", Outcome: engine.OutcomeApproved})
			second := p.task
			second.ID, second.Step, second.Title = "t3", "approve_cost", "Is the cost fine?"
			run.Tasks = []inbox.TaskItem{second}
		})
	})
	p.then(func() {
		shown := strings.Join(p.shown(), "\n")
		require.Contains(t, shown, "{b:Is the cost fine?}")
		require.Equal(t, 1, strings.Count(shown, "I changed the plan."), shown)
	})
	p.then(p.close)
	p.lives()
}

// The thread grew too large to keep the text of a post that it holds. The post has the approval's text and working
// buttons again.
func TestAHeldPostThatTheThreadForgot(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.say(alice, "is it safe?") })
	p.then(p.reads)
	p.then(func() {
		require.Equal(t, []string{goAhead + "\n~ " + readingFirst}, p.shown())
		p.env.SetCurrentHistoryLength(continueAfter)
	})
	th := &thread{State: *p.continues()}
	th.shorten(0)
	require.Empty(t, th.Tasks[0].Open.Parts)
	p.again(th.State, time.Second)
	p.then(func() { p.says(1, yes) })
	p.then(func() { p.asks(same) })
	p.then(func() {
		require.Equal(t, []string{goAhead + open, "> " + yes + p.link()}, p.shown())
		p.click(p.post(taskKey+"t1"), alice, "Approve")
		p.approves("implement")
	})
	p.then(func() { require.Equal(t, goAhead+"\n~ <@UALICE> approved. I'm on it.", p.shown()[0]) })
	p.then(p.close)
	p.lives()
}

// An agent that goes back to its own step after the approval says why, as after any other step.
func TestAnAgentThatStartsAgainAfterAnApproval(t *testing.T) {
	p := newPlanTalk(t, true)
	p.then(func() { p.approves("implement") })
	p.then(func() {
		p.shows(func(run *inbox.RunDetail) {
			now := p.env.Now()
			*run = runs(ends(*run, "implement", engine.StatusFailed), "implement", &now)
			*run = with(*run, "implement", func(s *engine.StepState) {
				s.Back = &engine.Return{From: "implement", Visit: "implement/1", Status: engine.StatusFailed}
			})
		})
	})
	p.then(func() {
		require.Contains(t, strings.Join(p.shown(), "\n"), "failed, so I've gone back to {b:Write the fix}.")
	})
	p.then(p.close)
	p.lives()
}
