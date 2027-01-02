package slackbridge

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// The scenes are a plan that people talk about, played through the engine, the thread and the fake Slack. Each
// logs what a person reads.

const (
	sceneAsk    = "Is it safe to do this on a Friday?"
	sceneAnswer = "Yes. Nothing runs while the change goes out, so Friday is as safe as Monday."
	planOne     = "1. Add a cache in front of the file reader.\n2. Test it."
	planTwo     = "1. Add a cache in front of the file reader.\n2. Test it.\n3. Add a test for the cache's size."
)

// sceneWorkflow sets a Workflow with a plan that has a document, its approval, and a coder. Messages go to the planner.
func (p *wholePath) sceneWorkflow() {
	p.t.Helper()
	wf := &v1alpha1.Workflow{}
	require.NoError(p.t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice, erin, watcher]}
  conversation:
    title: 'Issue 14: cache file content'
    agent: {name: `+p.workflow+`}
    allowedSenders: {policies: [reviewers]}
    messagesTo: [plan, implement]
  start: plan
  stages:
    plan:
      description: Plan the fix
      agent: {agentRef: {name: planner}, message: Plan it.}
      document:
        name: Plan
        text: ${{ steps.plan.output.data.?plan.orValue('') }}
      report: ${{ steps.plan.output.data.?answer.orValue(steps.plan.output.data.?summary.orValue('')) }}
      maxVisits: 3
      next: [{to: approve}]
    approve:
      description: Approve the plan
      approval: {policy: reviewers, title: 'Go ahead with this plan?'}
      next: [{to: implement}]
    implement:
      description: Write the fix
      agent: {agentRef: {name: coder}, message: 'Implement the plan: ${{ steps.plan.document.text }}'}
      report: ${{ steps.implement.output.data.?summary.orValue('') }}
      next: [{to: end}]
`), wf))
	wf.Namespace, wf.Name = "team-a", p.working.Name
	def, err := compiler.Compile(wf, 0)
	require.NoError(p.t, err)
	p.working = *def
}

// planned makes the planner give the answer whose key is in what it is told. A reply to a person holds until its
// gate opens, and the coder works until built is set.
type planned struct {
	answer  map[string]string
	gate    atomic.Bool
	failing atomic.Bool
	built   atomic.Bool
}

func (p *wholePath) planner(r *planned) {
	done := string(kagent.StateCompleted)
	p.agent.PlanText = func(text string) []fakea2a.Stage {
		switch {
		case strings.Contains(text, "Implement the plan"):
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: r.built.Load}, {State: done, Text: `{"summary":"The pull request is open."}`}}
		case strings.Contains(text, `"text":"thanks"`) && !strings.Contains(text, "Friday"):
			return []fakea2a.Stage{{State: done, Text: engine.NothingToSay}}
		case strings.Contains(text, `"text"`):
			if r.failing.Load() {
				return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: r.gate.Load}, {State: "TASK_STATE_FAILED", Message: "The model is not there."}}
			}
			for ask, reply := range r.answer {
				if strings.Contains(text, ask) {
					return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: r.gate.Load}, {State: done, Text: reply}}
				}
			}
		}
		return []fakea2a.Stage{{State: done, Text: fmt.Sprintf(`{"summary":"Add a cache for file content.","plan":%q}`, planOne)}}
	}
}

var runID = regexp.MustCompile(`run/team-a/\S+`)

// screen is what a person reads in thread, oldest first: each message once, as it is now.
func (p *wholePath) screen(thread string) string {
	var out []string
	for _, q := range p.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postMessage" && (q.Thread == thread || q.TS == thread)
	}) {
		who, text := "kworkflow", ""
		if q.Bot == fakeslack.Human {
			who, text = q.User, q.Text
		} else {
			text = p.draw(q)
		}
		if q.TS == thread {
			text = "(first message) " + strings.SplitN(text, "\n", 2)[0]
		}
		out = append(out, who+":\n"+indent(runID.ReplaceAllString(text, "<run>")))
	}
	return strings.Join(out, "\n\n")
}

func indent(s string) string { return "    " + strings.ReplaceAll(s, "\n", "\n    ") }

// draw is a message's blocks, with its small lines and its buttons.
func (p *wholePath) draw(q fakeslack.Post) string {
	var out []string
	for _, block := range q.Blocks.BlockSet {
		switch b := block.(type) {
		case *slack.ContextBlock:
			var small []string
			for _, e := range b.ContextElements.Elements {
				if t, ok := e.(*slack.TextBlockObject); ok {
					small = append(small, t.Text)
				}
			}
			out = append(out, "small "+strings.Join(small, " "))
		case *slack.ActionBlock:
			var buttons []string
			for _, e := range b.Elements.ElementSet {
				if button, ok := e.(*slack.ButtonBlockElement); ok {
					buttons = append(buttons, "["+button.Text.Text+"]")
				}
			}
			out = append(out, strings.Join(buttons, " "))
		default:
			out = append(out, drawn([]slack.Block{block}))
		}
	}
	return strings.Join(out, "\n")
}

// settle waits until the thread has said all that it is going to say for a while.
func (p *wholePath) settle() {
	p.t.Helper()
	count := func() int {
		p.fs.Mu.Lock()
		defer p.fs.Mu.Unlock()
		return len(p.fs.Posts)*1000 + p.fs.Updates
	}
	last, since := count(), time.Now()
	require.Eventually(p.t, func() bool {
		if now := count(); now != last {
			last, since = now, time.Now()
		}
		return time.Since(since) > 4*time.Second
	}, 90*time.Second, 200*time.Millisecond, "a quiet thread")
}

// withButton is the latest message in thread that has the button.
func (p *wholePath) withButton(thread, label string) (fakeslack.Post, bool) {
	posts := p.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postMessage" && q.Thread == thread && slices.ContainsFunc(q.Blocks.BlockSet, func(b slack.Block) bool {
			actions, ok := b.(*slack.ActionBlock)
			return ok && slices.ContainsFunc(actions.Elements.ElementSet, func(e slack.BlockElement) bool {
				button, ok := e.(*slack.ButtonBlockElement)
				return ok && button.Text.Text == label
			})
		})
	})
	if len(posts) == 0 {
		return fakeslack.Post{}, false
	}
	return posts[len(posts)-1], true
}

func (p *wholePath) snapshot(scene, when, thread string, want []string) {
	p.t.Helper()
	p.settle()
	p.t.Logf("%s: %s\n%s", scene, when, p.screen(thread))
	require.Equal(p.t, want, p.said(thread), "%s: %s", scene, when)
}

// snapshotWithLine is snapshot with the line of the work in the messages.
func (p *wholePath) snapshotWithLine(scene, when, thread string, want []string) {
	p.t.Helper()
	p.settle()
	p.t.Logf("%s: %s\n%s", scene, when, p.screen(thread))
	require.Equal(p.t, want, p.saidWithLine(thread), "%s: %s", scene, when)
}

var (
	decideLink = regexp.MustCompile(`<You can decide here\.: [^>]+>`)
	aTime      = regexp.MustCompile(`<!date\^\d+\^\{time\}\|[^>]*>`)
)

// withoutLine is q without the line of the work that my newest message has, which comes after the note and before the
// buttons. The scenes leave it out, because which message has it depends on when the test looks.
func withoutLine(q fakeslack.Post) fakeslack.Post {
	if m := marksOf(slack.Message{Metadata: q.Metadata}); m != nil && m.below > 0 {
		blocks := slices.Clone(q.Blocks.BlockSet)
		i := len(blocks) - 1
		if _, ok := blocks[i].(*slack.ActionBlock); ok {
			i--
		}
		q.Blocks.BlockSet = slices.Delete(blocks, i, i+1)
	}
	return q
}

// said is what the bot says in thread, after the first message, as a person reads it now, without the line of the work.
func (p *wholePath) said(thread string) []string { return p.says(thread, false) }

// saidWithLine is said with the line, and the time in it as "<time>".
func (p *wholePath) saidWithLine(thread string) []string { return p.says(thread, true) }

func (p *wholePath) says(thread string, line bool) (out []string) {
	for _, q := range p.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postMessage" && q.Thread == thread && q.Bot != fakeslack.Human
	}) {
		if !line {
			q = withoutLine(q)
		}
		text := decideLink.ReplaceAllString(p.draw(q), "<You can decide here.>")
		out = append(out, aTime.ReplaceAllString(text, "<time>"))
	}
	return out
}

// The messages of the scenes, as they read.
const (
	summary    = "quote Add a cache for file content."
	askPlan    = "text {b:Go ahead with this plan?}\nordered0.1 Add a cache in front of the file reader.\nordered0.2 Test it.\n"
	buttons    = "small Or reply here with a question or a change.\n[Approve] [Reject]"
	reading    = "small I'm reading a message about this first."
	done       = "text :white_check_mark: I'm done."
	built      = "quote The pull request is open."
	onIt       = "small <@UALICE> approved. I'm on it."
	versionTwo = "text I changed the plan. This is version 2.\nquote I added a test for the size.\ntext {b:Go ahead with this plan?}\n" +
		"ordered0.1 Add a cache in front of the file reader.\nordered0.2 Test it.\nordered0.3 Add a test for the cache's size.\n"
	sameText = "quote " + sceneAnswer + "\ntext The plan is the same. <You can decide here.>"
)

// startPlan begins a run and waits for its approval of a plan.
func (p *wholePath) startPlan(r *planned) (thread string, finished func() error) {
	p.t.Helper()
	p.sceneWorkflow()
	p.planner(r)
	p.ready.Store(true)
	run := p.begins("scene", map[string]any{})
	first := p.threadOf(run.GetID())
	p.soon("the approval", func() bool { _, ok := p.withButton(first.TS, "Approve"); return ok })
	return first.TS, func() error { return run.Get(p.t.Context(), nil) }
}

// approves clicks Approve, and lets the coder finish once the thread says that it started.
func (p *wholePath) approves(thread string, r *planned) {
	p.t.Helper()
	post, ok := p.withButton(thread, "Approve")
	require.True(p.t, ok)
	p.press(post, "Approve")
	p.soon("the coder starts", func() bool { return strings.Contains(strings.Join(p.said(thread), "\n"), onIt) })
	r.built.Store(true)
}

func (p *wholePath) scenePath() (stop func()) {
	p.t.Helper()
	stopServer := p.serve()
	bridge, stopBridge := p.connect()
	stopWorker := p.work(bridge)
	return func() { stopWorker(); stopBridge(); stopServer() }
}

// Scene a: a plan, a question, the answer, the approval.
func TestSceneAQuestionAboutAPlan(t *testing.T) {
	p := newWholePath(t)
	defer p.scenePath()()
	r := &planned{answer: map[string]string{"Friday": sceneAnswer}}
	thread, finished := p.startPlan(r)
	p.snapshot("a", "the plan", thread, []string{summary, askPlan + buttons})
	p.untilAcked(p.say(thread, "UALICE", sceneAsk))
	p.soon("the agent reads", func() bool { return len(p.agent.Opens()) == 2 })
	p.snapshotWithLine("a", "while I read", thread, []string{summary, askPlan + reading + "\nsmall Plan the fix · started at <time>"})
	r.gate.Store(true)
	p.soon("the answer", func() bool { return len(p.in(thread, sceneAnswer)) > 0 })
	p.snapshot("a", "the answer", thread, []string{summary, askPlan + buttons, sameText})
	p.approves(thread, r)
	require.NoError(t, finished())
	p.soon("the end", func() bool { return len(p.in(thread, "I'm done.")) > 0 })
	p.snapshot("a", "after the click", thread, []string{summary, askPlan + onIt, sameText, built, done})
}

// Scene b: a plan, a change, version 2, the approval.
func TestSceneAChangeToAPlan(t *testing.T) {
	p := newWholePath(t)
	defer p.scenePath()()
	const change = "Please also test the cache's size."
	r := &planned{answer: map[string]string{"size": fmt.Sprintf(`{"answer":"I added a test for the size.","summary":"Add a cache, and test its size.","plan":%q}`, planTwo)}}
	thread, finished := p.startPlan(r)
	p.untilAcked(p.say(thread, "UALICE", change))
	p.soon("the agent reads", func() bool { return len(p.agent.Opens()) == 2 })
	p.snapshot("b", "while I read", thread, []string{summary, askPlan + reading})
	r.gate.Store(true)
	p.soon("the new plan", func() bool { return len(p.in(thread, "3. Add a test")) > 0 })
	p.snapshot("b", "version 2", thread, []string{summary, askPlan + "small This was version 1.", versionTwo + buttons})
	p.approves(thread, r)
	require.NoError(t, finished())
	p.soon("the end", func() bool { return len(p.in(thread, "I'm done.")) > 0 })
	p.snapshot("b", "after the click", thread, []string{summary, askPlan + "small This was version 1.", versionTwo + onIt, built, done})
}

// Scene c: two people write while I read, and one writes only "thanks".
func TestSceneTwoPeopleWriteWhileIRead(t *testing.T) {
	p := newWholePath(t)
	p.accounts.Store(&map[v1alpha1.Account]people.Answer{erinsAccount: record("erin", erinsAccount)})
	defer p.scenePath()()
	r := &planned{answer: map[string]string{"Friday": sceneAnswer}}
	thread, finished := p.startPlan(r)
	p.untilAcked(p.say(thread, "UALICE", sceneAsk))
	p.soon("the agent reads", func() bool { return len(p.agent.Opens()) == 2 })
	p.untilAcked(p.sayIn("CREVIEW", thread, "UERIN", "thanks"))
	p.snapshot("c", "while I read", thread, []string{summary, askPlan + reading})
	r.gate.Store(true)
	p.soon("the answer", func() bool { return len(p.in(thread, sceneAnswer)) > 0 })
	p.snapshot("c", "the answer", thread, []string{summary, askPlan + buttons, "small <@UALICE>: \"" + sceneAsk + "\"\n" + sameText})
	p.approves(thread, r)
	require.NoError(t, finished())
	p.soon("the end", func() bool { return len(p.in(thread, "I'm done.")) > 0 })
	p.snapshot("c", "after the click", thread, []string{summary, askPlan + onIt, "small <@UALICE>: \"" + sceneAsk + "\"\n" + sameText, built, done})
}

// Scene d: the answer fails.
func TestSceneTheAnswerFails(t *testing.T) {
	p := newWholePath(t)
	defer p.scenePath()()
	r := &planned{answer: map[string]string{"Friday": sceneAnswer}}
	r.failing.Store(true)
	thread, finished := p.startPlan(r)
	p.untilAcked(p.say(thread, "UALICE", sceneAsk))
	p.soon("the agent reads", func() bool { return len(p.agent.Opens()) == 2 })
	r.gate.Store(true)
	p.snapshot("d", "the answer fails", thread, []string{summary, askPlan + buttons, "text I couldn't answer your message yet. The plan stays as it is. Write to me and I'll try again."})
	p.approves(thread, r)
	require.NoError(t, finished())
	p.soon("the end", func() bool { return len(p.in(thread, "I'm done.")) > 0 })
	p.snapshot("d", "after the click", thread, []string{summary, askPlan + onIt, "text I couldn't answer your message yet. The plan stays as it is. Write to me and I'll try again.", built, done})
}
