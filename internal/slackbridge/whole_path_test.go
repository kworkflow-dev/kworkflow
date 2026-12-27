package slackbridge

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// begins starts a run that nobody asked for in Slack.
func (p *wholePath) begins(id string, input map[string]any) client.WorkflowRun {
	p.t.Helper()
	run, err := p.client.ExecuteWorkflow(p.t.Context(), client.StartWorkflowOptions{ID: "run/team-a/" + p.working.Name + "/" + id, TaskQueue: p.queue},
		engine.RunWorkflowName, engine.RunInput{Definition: p.working, Input: input})
	require.NoError(p.t, err)
	return run
}

// threadOf waits for the first message of run's thread.
func (p *wholePath) threadOf(run string) post {
	p.t.Helper()
	var first []post
	p.eventually("the thread of "+run, func() bool {
		first = p.fs.sent(func(q post) bool { return q.method == "chat.postMessage" && strings.Contains(q.text, "Run ID: "+run) })
		return len(first) > 0
	})
	require.Len(p.t, first, 1)
	return first[0]
}

func (p *wholePath) in(thread, says string) []post {
	return p.fs.sent(func(q post) bool {
		return q.method == "chat.postMessage" && q.thread == thread && strings.Contains(q.text, says)
	})
}

func (p *wholePath) press(on post, label string) {
	p.t.Helper()
	raw, err := json.Marshal(pressed(p.t, on, "UALICE", label))
	require.NoError(p.t, err)
	click := p.fs.send("interactive", json.RawMessage(raw))
	p.eventually("an acknowledged click", func() bool { return p.fs.acked(click) })
}

// TestABridgeThatRestartsBeforeItAcknowledges an event that the server has. Slack sends it to the next bridge.
func TestABridgeThatRestartsBeforeItAcknowledges(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	stored, stopped := make(chan struct{}, 1), make(chan struct{})
	inbox := p.server
	p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != intake.EventsPath {
			return false
		}
		p.broken.Store(nil)
		inbox.ServeHTTP(httptest.NewRecorder(), r)
		stored <- struct{}{}
		<-stopped
		return true
	}))
	_, stop := p.connect()
	m := p.ask()
	<-stored
	stop()
	close(stopped)
	require.False(t, p.fs.acked(m.envelope))
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.again(m, m.envelope)
	p.untilAcked(m)
	p.handled(m, 2, "the event from both bridges")
	p.shown(m)
}

// TestARunThatIsCanceledBeforeItsOpenerStarts gets a thread that says so.
func TestARunThatIsCanceledBeforeItsOpenerStarts(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	run := p.begins("early", map[string]any{})
	require.NoError(t, p.client.CancelWorkflow(t.Context(), run.GetID(), ""))
	defer p.work(bridge)()
	require.Error(t, run.Get(t.Context(), nil))
	first := p.threadOf(run.GetID())
	p.soon("the end", func() bool { return len(p.in(first.ts, "canceled")) > 0 })
	require.Len(t, p.in(first.ts, "canceled"), 1)
}

// TestAHundredAgentsThatAskAtOnce has a thread that shows each question once.
func TestAHundredAgentsThatAskAtOnce(t *testing.T) {
	const agents = 100
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.agent.Plan = func(i int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("q", fmt.Sprintf("Which, %d?", i), "A", "B")},
			{State: string(kagent.StateCompleted), Text: "ok"}}
	}
	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice, watcher]}
  steps:
    - name: each
      forEach:
        items: ${{ input.items }}
        concurrency: 50
        steps: [{name: work, agent: {agentRef: {name: coder}, message: Work., policy: reviewers}}]
`), wf))
	wf.Namespace, wf.Name = "team-a", p.working.Name
	def, err := compiler.Compile(wf, 0)
	require.NoError(t, err)
	def.Steps[0].ForEach.Concurrency = agents // twice what a Workflow may ask for
	p.working = *def
	run := p.begins("many", map[string]any{"items": make([]int, agents)})
	first := p.threadOf(run.GetID())
	answered := map[string]bool{}
	began := time.Now()
	for len(answered) < agents {
		p.eventually(fmt.Sprintf("another question after %d", len(answered)), func() bool {
			for _, q := range p.in(first.ts, "Which, ") {
				if !answered[q.ts] {
					return true
				}
			}
			return false
		})
		for _, q := range p.in(first.ts, "Which, ") {
			if !answered[q.ts] {
				answered[q.ts] = true
				p.press(q, "A")
			}
		}
	}
	require.NoError(t, run.Get(t.Context(), nil))
	p.soon("the end", func() bool { return len(p.in(first.ts, "I'm done.")) > 0 })
	require.Len(t, p.in(first.ts, "Which, "), agents)
	signals := 0
	history := p.client.GetWorkflowHistory(t.Context(), engine.OpenerID(run.GetID()), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		require.NoError(t, err)
		if e.GetWorkflowExecutionSignaledEventAttributes() != nil {
			signals++
		}
	}
	require.LessOrEqual(t, signals, 2*agents+20, "one for each question and one for each answer, and those of the run")
	t.Logf("%d questions were asked and answered with %d signals in %s", agents, signals, time.Since(began).Round(time.Second))
}

// TestARequestWhileARunWaits has a long report in Markdown, an agent that refuses what a person asks of the run, and one that says nothing.
func TestARequestWhileARunWaits(t *testing.T) {
	const refusal = "I can't change that here. Open a new request."
	const reply = "Done. Here's what I did.\n\n**Read the plan first** (comment 12). It asks for one row in `docs/operations.md` and drops the earlier " +
		"change to `docs/runtime.md`. The `afterPlan` field was empty, so I followed the plan as written.\n\n**The change** is one edit in the `reason` table:\n\n" +
		"```\n| `unknown_source` | No `EventSource` has this name, or the server doesn't watch its namespace. |\n```\n\nI ran the link check, and it found nothing. " +
		"I also read the rows around the new one, so that the wording matches, and left everything else in the file as it was."
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.agent.PlanText = func(text string) []fakea2a.Stage {
		says := reply
		switch {
		case strings.Contains(text, `"text":"please change the row","run"`):
			says = refusal
		case strings.Contains(text, `"text":"thanks","run"`):
			says = engine.NothingToSay
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: says}}
	}
	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice, watcher]}
  allowedStarters: {policies: [reviewers]}
  conversation:
    agent: {name: `+p.workflow+`}
    allowedSenders: {policies: [reviewers]}
  steps:
    - name: fix
      description: Write the fix
      agent: {agentRef: {name: coder}, message: Work.}
      report: ${{ steps.fix.output.text }}
    - name: ci
      description: Wait for the tests
      timeout: 3h
      waitEvent: {source: github, correlation: {key: sha, value: abc}}
`), wf))
	wf.Namespace, wf.Name = "team-a", p.working.Name
	def, err := compiler.Compile(wf, 0)
	require.NoError(t, err)
	p.working = *def
	run := p.begins("waits", map[string]any{})
	first := p.threadOf(run.GetID())
	p.soon("the wait", func() bool { return len(p.in(first.ts, "Wait for the tests")) > 0 })
	p.untilAcked(p.say(first.ts, "UALICE", "please change the row"))
	p.soon("the first answer", func() bool { return len(p.in(first.ts, refusal)) > 0 })
	p.untilAcked(p.say(first.ts, "UALICE", "thanks"))
	p.soon("the second answer", func() bool { return len(p.in(first.ts, "I'll pass your message")) > 1 })
	const passedOn = "I'll pass your message to the next agent that starts."
	require.Equal(t, []string{
		"text {b:Write the fix} is done:\n/\nquote Done. Here's what I did.\n\n{b:Read the plan first} (comment 12). It asks for one row in {c:docs/operations.md} and drops the earlier " +
			"change to {c:docs/runtime.md}. The {c:afterPlan} field was empty, so I followed the plan as written. …\n/\ntext I'm on to the next step: {b:Wait for the tests}. I'll wait at most 3 hours.",
		"text " + passedOn + "\n/\nquote " + refusal,
		"text " + passedOn,
	}, p.blocksIn(first.ts))
	require.NoError(t, p.client.CancelWorkflow(t.Context(), run.GetID(), ""))
	require.Error(t, run.Get(t.Context(), nil))
}

// TestAnInterruptWhileAnAgentAnswers has a person press the button while the agent that answers people still writes
// about the time before that. Its words are gone, and a question to it still gets an answer.
func TestAnInterruptWhileAnAgentAnswers(t *testing.T) {
	const stale = "alice's instruction is for another agent, which gets it when it finishes what it's doing. I can't act on it."
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	var wrote atomic.Bool
	p.agent.PlanText = func(text string) []fakea2a.Stage {
		done := string(kagent.StateCompleted)
		switch {
		case strings.Contains(text, `"text":"don't change any code","run"`):
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: wrote.Load}, {State: done, Text: stale}}
		case strings.Contains(text, `"text":"is CI green?","run"`):
			return []fakea2a.Stage{{State: done, Text: "No, it still runs."}}
		}
		return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: func() bool { return false }}}
	}
	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice, watcher]}
  allowedStarters: {policies: [reviewers]}
  conversation:
    agent: {name: `+p.workflow+`}
    allowedSenders: {policies: [reviewers]}
  steps:
    - name: fix
      description: Write the fix
      agent: {agentRef: {name: coder}, message: Work.}
`), wf))
	wf.Namespace, wf.Name = "team-a", p.working.Name
	def, err := compiler.Compile(wf, 0)
	require.NoError(t, err)
	p.working = *def
	run := p.begins("interrupted", map[string]any{})
	first := p.threadOf(run.GetID())
	p.soon("the agent to work", func() bool { return len(p.agent.Opens()) == 1 })
	p.untilAcked(p.say(first.ts, "UALICE", "don't change any code"))
	private := func(says string) []post {
		return p.fs.sent(func(q post) bool { return q.user == "UALICE" && q.thread == first.ts && strings.Contains(q.text, says) })
	}
	p.soon("the button", func() bool { return len(private("If you interrupt it")) == 1 })
	p.soon("the answer to begin", func() bool { return len(p.agent.Opens()) == 2 })
	raw, err := json.Marshal(pressed(t, private("If you interrupt it")[0], "UALICE", "Interrupt now"))
	require.NoError(t, err)
	p.fs.send("interactive", json.RawMessage(raw))
	const has, waits = "The agent has your message.", "The agent gets your message when it finishes what it's doing, if there's time."
	p.soon("what became of the message", func() bool { return len(p.in(first.ts, has)) == 1 })
	require.Len(t, private("I'm interrupting the agent."), 1)
	wrote.Store(true)
	p.untilAcked(p.say(first.ts, "UALICE", "is CI green?"))
	p.soon("the answer to the question", func() bool { return len(p.in(first.ts, "No, it still runs.")) == 1 })
	require.Equal(t, []string{"text " + has, "text " + waits + "\n/\nquote No, it still runs."}, p.blocksIn(first.ts))
	require.NoError(t, p.client.CancelWorkflow(t.Context(), run.GetID(), ""))
	require.Error(t, run.Get(t.Context(), nil))
}

// blocksIn is what the bot's posts in thread show, without the line that says whom an answer is for.
func (p *wholePath) blocksIn(thread string) []string {
	var out []string
	for _, q := range p.fs.sent(func(q post) bool { return q.method == "chat.postMessage" && q.thread == thread && q.bot == "" }) {
		out = append(out, strings.TrimPrefix(drawn(q.blocks.BlockSet), "hint\n/\n"))
	}
	return out
}
