package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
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
func (p *wholePath) threadOf(run string) fakeslack.Post {
	p.t.Helper()
	var first []fakeslack.Post
	p.eventually("the thread of "+run, func() bool {
		first = p.fs.Sent(func(q fakeslack.Post) bool {
			return q.Method == "chat.postMessage" && strings.Contains(q.Text, "Run ID: "+run)
		})
		return len(first) > 0
	})
	require.Len(p.t, first, 1)
	return first[0]
}

func (p *wholePath) in(thread, says string) []fakeslack.Post {
	return p.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postMessage" && q.Thread == thread && strings.Contains(q.Text, says)
	})
}

func (p *wholePath) press(on fakeslack.Post, label string) {
	p.t.Helper()
	p.pressAs("UALICE", on, label)
}

func (p *wholePath) pressAs(user string, on fakeslack.Post, label string) {
	p.t.Helper()
	raw, err := json.Marshal(pressed(p.t, on, user, label))
	require.NoError(p.t, err)
	click := p.fs.Send("interactive", json.RawMessage(raw))
	p.eventually("an acknowledged click", func() bool { return p.fs.Acked(click) })
}

// TestABridgeThatRestartsBeforeItAcknowledges an event that the server has. Slack sends it to the next bridge.
func TestABridgeThatRestartsBeforeItAcknowledges(t *testing.T) {
	onBothTransports(t, aBridgeThatRestartsBeforeItAcknowledges)
}

func aBridgeThatRestartsBeforeItAcknowledges(t *testing.T, p *wholePath) {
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
	require.False(t, p.fs.Acked(m.envelope))
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.again(m, m.envelope, 1)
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
	// The thread first waits 10 seconds for the name of who stopped the run.
	p.eventually("the end", func() bool { return len(p.in(first.TS, "canceled")) > 0 })
	require.Len(t, p.in(first.TS, "canceled"), 1)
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
			for _, q := range p.in(first.TS, "Which, ") {
				if !answered[q.TS] {
					return true
				}
			}
			return false
		})
		for _, q := range p.in(first.TS, "Which, ") {
			if !answered[q.TS] {
				answered[q.TS] = true
				p.press(q, "A")
			}
		}
	}
	require.NoError(t, run.Get(t.Context(), nil))
	p.soon("the end", func() bool { return len(p.in(first.TS, "I'm done.")) > 0 })
	require.Len(t, p.in(first.TS, "Which, "), agents)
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

// TestACommandForAnOpenRun gets a link to the run's thread, which only the server knows.
func TestACommandForAnOpenRun(t *testing.T) { onBothTransports(t, aCommandForAnOpenRun) }

func aCommandForAnOpenRun(t *testing.T, p *wholePath) {
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	run := p.begins("open", map[string]any{})
	first := p.threadOf(run.GetID())
	p.soon("the opener's memo", func() bool {
		at, err := p.threads().ThreadOf(t.Context(), run.GetID())
		return err == nil && at.Thread != ""
	})
	lost := false
	p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
		switch {
		case strings.HasPrefix(r.URL.Path, "/v1/runs/"):
			writeJSON(w, inbox.Started{ID: run.GetID(), AlreadyOpen: true})
		case r.URL.Path == intake.ThreadPath && lost:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			return false
		}
		return true
	}))
	command := func() string {
		before := len(p.fs.CommandReplies())
		p.fs.Send("slash_commands", map[string]any{"command": "/kw", "text": "start team-a/" + p.workflow, "team_id": "T1",
			"user_id": "UALICE", "trigger_id": "t1", "response_url": p.fs.URL + "/response"})
		p.eventually("an answer to the command", func() bool { return len(p.fs.CommandReplies()) == before+1 })
		return p.fs.CommandReplies()[before]
	}
	require.Regexp(t, `^This is <\S+/archives/CREVIEW/p`+strings.ReplaceAll(first.TS, ".", "")+`\?thread_ts=`+first.TS+`&cid=CREVIEW\|already under way>, so I started nothing new\.$`, command())
	lost = true
	require.Equal(t, "This is already under way in the run `"+run.GetID()+"`, so I started nothing new.", command(), "a failed lookup costs the link alone")
}

// TestAReplyThatNoEventBrings is one that Slack sends no event for, because no bridge had a connection. A bridge
// finds it once it connects and the server is there again.
func TestAReplyThatNoEventBrings(t *testing.T) { onBothTransports(t, aReplyThatNoEventBrings) }

func aReplyThatNoEventBrings(t *testing.T, p *wholePath) {
	stopServer := p.serve()
	bridge, stopBridge := p.connect()
	stopWorker := p.work(bridge)
	opens := len(p.agent.Opens())
	p.ready.Store(true)
	m := p.sayIn("CTALK", "", "UALICE", "<@"+fakeslack.BotUser+"> why is it red?")
	p.untilAcked(m)
	p.soon("the answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
	place := p.place(m.ts)
	place.Channel = "CTALK"
	p.eventually("the end of the thread", func() bool {
		d, err := p.client.DescribeWorkflow(t.Context(), place.ThreadID(), "")
		return err == nil && d.WorkflowCloseTime != nil
	})
	stopWorker()
	stopBridge()
	stopServer()
	p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: m.ts, User: "UALICE", Text: "And now?", Bot: fakeslack.Human})
	calls := func(outcome string) float64 {
		return metricstest.Value(t, "kw_slack_inbox_calls_total", map[string]string{"acting_for": "bridge", "outcome": outcome})
	}
	before := calls(failed)
	bridge, stopBridge = p.connect()
	defer stopBridge()
	p.soon("a failed try", func() bool { return calls(failed) > before })
	defer p.serve()()
	defer p.work(bridge)()
	p.soon("the agent's next turn", func() bool { return len(p.agent.Opens()) == opens+2 })
	require.Contains(t, fmt.Sprint(p.agent.Opens()[opens+1]), "And now?")
	p.soon("the second answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 2 })
}

// TestTheBridgeAsksAgainForWhatIsLeft names only the threads that the server couldn't ask, until a new connection has
// it ask for all.
func TestTheBridgeAsksAgainForWhatIsLeft(t *testing.T) {
	e := newTraced(t)
	var asked []intake.Missed
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m intake.Missed
		_ = json.NewDecoder(r.Body).Decode(&m)
		switch asked = append(asked, m); len(asked) {
		case 1:
			_, _ = w.Write([]byte(`{"threads":["a","b"]}`))
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			e.gaps.now()
			_, _ = w.Write([]byte(`{"threads":["b"]}`))
		default:
			cancel()
		}
	}))
	e.inbox.URL = srv.URL
	e.config.Agents = map[string]Agent{DirectMessages: {}, "C3": {}}
	e.config.Channels = []Channel{{Channel: "C1"}, {Channel: "C1"}}
	e.gaps.now()
	require.ErrorIs(t, e.findMissed(ctx), context.Canceled)
	srv.Close()
	var threads [][]string
	for _, m := range asked {
		threads = append(threads, m.Threads)
		require.Equal(t, []string{"C1", "C3", "direct"}, m.Channels)
	}
	require.Equal(t, [][]string{nil, {"a", "b"}, {"a", "b"}, nil}, threads)
}

// TestAConversationFromAnOlderBridge goes on. Its posts name the thread where a run's posts name the run.
func TestAConversationFromAnOlderBridge(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.ready.Store(true)
	for channel, mention := range map[string]string{"CTALK": "<@" + fakeslack.BotUser + "> ", "D1": ""} {
		root := p.fs.Add(fakeslack.Post{Channel: channel, User: "UALICE", Text: mention + "why is it red?", Bot: fakeslack.Human})
		p.fs.Add(fakeslack.Post{Channel: channel, Thread: root, Text: "Old answer.", Metadata: slack.SlackMetadata{EventType: metaType,
			EventPayload: map[string]any{"run": channel + ":" + root, "key": "reply/20300102T101600.000000000/000001/00"}}})
		p.untilAcked(p.sayIn(channel, root, "UALICE", mention+"and now?"))
		p.soon("the answer in "+channel, func() bool { return len(p.in(root, "The budget test fails.")) == 1 })
	}
}

// TestAReplyWhileTheServerIsDown is one that no try of Slack's gets to the server. The bridge, whose connection stays,
// finds it once the server is there again, so its writer hears nothing and it doesn't count as lost.
func TestAReplyWhileTheServerIsDown(t *testing.T) { onBothTransports(t, aReplyWhileTheServerIsDown) }

func aReplyWhileTheServerIsDown(t *testing.T, p *wholePath) {
	stopServer := p.serve()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.ready.Store(true)
	m := p.sayIn("CTALK", "", "UALICE", "<@"+fakeslack.BotUser+"> why is it red?")
	p.untilAcked(m)
	p.soon("the answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
	stopServer()
	before := series(t, "kw_slack_gave_up_total", "kind", lostEvent)
	reply := p.sayIn("CTALK", m.ts, "UALICE", "<@"+fakeslack.BotUser+"> and now?")
	p.unstored(reply)
	p.again(reply, "the-last", lastRetry)
	p.soon("the last try", func() bool {
		tries := 0
		for _, s := range p.spans.Ended() {
			if s.Name() == "slack event" && attrsOf(s)["slack.message"] == reply.ts {
				tries++
			}
		}
		return tries == 2
	})
	defer p.serve()()
	p.soon("the second answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 2 })
	require.Empty(t, toldTo(p.fs, "UALICE"))
	require.Equal(t, before, series(t, "kw_slack_gave_up_total", "kind", lostEvent))
}

// TestAMentionWhileTheServerIsDown tells the writer once, and counts as lost when Slack won't send it again. A mention
// in a thread of people is the same, because the server doesn't know the thread. Nobody can say whether a stranger has
// a record, so they get the note too, and their message counts.
func TestAMentionWhileTheServerIsDown(t *testing.T) {
	onBothTransports(t, aMentionWhileTheServerIsDown)
}

func aMentionWhileTheServerIsDown(t *testing.T, p *wholePath) {
	stopServer := p.serve()
	_, stopBridge := p.connect()
	defer stopBridge()
	stopServer()
	lost := func() float64 { return series(t, "kw_slack_gave_up_total", "kind", lostEvent) }
	before := lost()
	stranger := p.say("", "UMALLORY", "<@"+fakeslack.BotUser+"> ship it")
	p.unstored(stranger)
	p.soon("the note for a stranger", func() bool { return len(toldTo(p.fs, "UMALLORY")) == 1 })
	require.Equal(t, notNow, toldTo(p.fs, "UMALLORY")[0].Text)
	require.Empty(t, toldTo(p.fs, "UMALLORY")[0].Thread, "a note about a first message goes to the channel")
	p.again(stranger, "a-strangers-last", lastRetry)
	p.soon("the count of the stranger's", func() bool { return lost() == before+1 })
	m := p.ask()
	p.soon("the note", func() bool { return len(toldTo(p.fs, "UALICE")) == 1 })
	require.Equal(t, notNow, toldTo(p.fs, "UALICE")[0].Text)
	p.again(m, m.envelope, 1)
	require.Equal(t, before+1, lost())
	p.again(m, "the-last", lastRetry)
	p.soon("the count", func() bool { return lost() == before+2 })
	require.Len(t, toldTo(p.fs, "UALICE"), 1)
	require.False(t, p.fs.Acked(m.envelope))
	people := p.fs.Add(fakeslack.Post{Channel: "CREVIEW", User: "UBOB", Text: "It's red.", Bot: fakeslack.Human})
	p.say(people, "UALICE", "<@"+fakeslack.BotUser+"> ship it")
	p.soon("the second note", func() bool { return len(toldTo(p.fs, "UALICE")) == 2 })
	require.Len(t, toldTo(p.fs, "UMALLORY"), 1)
}

// TestSlackSaysThatAnAgentWorks while one works on a run, and no longer once the run waits for a person.
func TestSlackSaysThatAnAgentWorks(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.working.Steps[0].Description = "Fix <!channel> " + strings.Repeat("x", 50)
	run := p.begins("status", map[string]any{})
	p.soon("the status", func() bool {
		return slices.Equal(p.fs.ShownStatuses(), []string{"is working: Fix ‹!channel› " + strings.Repeat("x", 22) + "…"})
	})
	p.ready.Store(true)
	first := p.threadOf(run.GetID())
	p.soon("the task", func() bool { return len(p.in(first.TS, "Ship it?")) > 0 })
	p.soon("no status", func() bool { return len(p.fs.ShownStatuses()) == 0 })
	p.press(p.in(first.TS, "Ship it?")[0], "Approve")
	require.NoError(t, run.Get(t.Context(), nil))
	p.soon("the end", func() bool { return len(p.in(first.TS, "I'm done.")) > 0 })
	require.Empty(t, p.fs.ShownStatuses())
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
	p.soon("the wait", func() bool { return len(p.in(first.TS, "Wait for the tests")) > 0 })
	p.untilAcked(p.say(first.TS, "UALICE", "please change the row"))
	const passedOn = "I'll read your message later, if I get to it."
	p.soon("the first answer", func() bool { return len(p.in(first.TS, refusal)) > 0 })
	p.untilAcked(p.say(first.TS, "UALICE", "thanks"))
	p.soon("the second answer", func() bool { return len(p.in(first.TS, passedOn)) > 1 })
	require.Equal(t, []string{
		"quote Done. Here's what I did.\n\n{b:Read the plan first} (comment 12). It asks for one row in {c:docs/operations.md} and drops the earlier " +
			"change to {c:docs/runtime.md}. The {c:afterPlan} field was empty, so I followed the plan as written. …\n/\ntext I'm on to the next step: {b:Wait for the tests}. I'll wait up to 3 hours.",
		"text " + passedOn + "\n/\nquote " + refusal,
		"text " + passedOn,
	}, p.blocksIn(first.TS))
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
	p.untilAcked(p.say(first.TS, "UALICE", "don't change any code"))
	private := func(says string) []fakeslack.Post {
		return p.fs.Sent(func(q fakeslack.Post) bool {
			return q.User == "UALICE" && q.Thread == first.TS && strings.Contains(q.Text, says)
		})
	}
	p.soon("the button", func() bool { return len(private("If you interrupt me")) == 1 })
	p.soon("the answer to begin", func() bool { return len(p.agent.Opens()) == 2 })
	raw, err := json.Marshal(pressed(t, private("If you interrupt me")[0], "UALICE", "Interrupt now"))
	require.NoError(t, err)
	p.fs.Send("interactive", json.RawMessage(raw))
	const has, waits = "Got your message.", "I'll read your message when I finish what I'm doing, if there's time."
	p.soon("what became of the message", func() bool { return len(p.in(first.TS, has)) == 1 })
	require.Len(t, private("OK, I'll read your message next"), 1)
	wrote.Store(true)
	p.untilAcked(p.say(first.TS, "UALICE", "is CI green?"))
	p.soon("the answer to the question", func() bool { return len(p.in(first.TS, "No, it still runs.")) == 1 })
	require.Equal(t, []string{"text " + has, "text " + waits + "\n/\nquote No, it still runs."}, p.blocksIn(first.TS))
	require.NoError(t, p.client.CancelWorkflow(t.Context(), run.GetID(), ""))
	require.Error(t, run.Get(t.Context(), nil))
}

// blocksIn is what the bot's posts in thread show, without the line that says whom an answer is for.
func (p *wholePath) blocksIn(thread string) []string {
	var out []string
	for _, q := range p.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postMessage" && q.Thread == thread && q.Bot == ""
	}) {
		out = append(out, strings.TrimPrefix(drawn(withoutLine(q).Blocks.BlockSet), "hint\n/\n"))
	}
	return out
}
