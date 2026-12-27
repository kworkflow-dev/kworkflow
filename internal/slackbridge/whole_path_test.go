package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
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

// TestACommandForAnOpenRun gets a link to the run's thread, which only the server knows.
func TestACommandForAnOpenRun(t *testing.T) {
	p := newWholePath(t)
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
		before := len(p.fs.commandReplies())
		p.fs.send("slash_commands", map[string]any{"command": "/kw", "text": "start team-a/" + p.workflow, "team_id": "T1",
			"user_id": "UALICE", "trigger_id": "t1", "response_url": p.fs.server.URL + "/response"})
		p.eventually("an answer to the command", func() bool { return len(p.fs.commandReplies()) == before+1 })
		return p.fs.commandReplies()[before]
	}
	require.Regexp(t, `^This is <\S+/archives/CREVIEW/p`+strings.ReplaceAll(first.ts, ".", "")+`\?thread_ts=`+first.ts+`&cid=CREVIEW\|already under way>, so I started nothing new\.$`, command())
	lost = true
	require.Equal(t, "This is already under way in the run `"+run.GetID()+"`, so I started nothing new.", command(), "a failed lookup costs the link alone")
}

// TestAReplyThatNoEventBrings is one that Slack sends no event for, because no bridge had a connection. A bridge
// finds it once it connects and the server is there again.
func TestAReplyThatNoEventBrings(t *testing.T) {
	p := newWholePath(t)
	stopServer := p.serve()
	bridge, stopBridge := p.connect()
	stopWorker := p.work(bridge)
	opens := len(p.agent.Opens())
	p.ready.Store(true)
	m := p.sayIn("CTALK", "", "UALICE", "<@"+fakeBotUser+"> why is it red?")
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
	p.fs.add(post{channel: "CTALK", thread: m.ts, user: "UALICE", text: "And now?", bot: human})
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

// TestAReplyWhileTheServerIsDown is one that Slack doesn't send again. The bridge, whose connection stays, finds it once
// the server is there again.
func TestAReplyWhileTheServerIsDown(t *testing.T) {
	p := newWholePath(t)
	stopServer := p.serve()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.ready.Store(true)
	m := p.sayIn("CTALK", "", "UALICE", "<@"+fakeBotUser+"> why is it red?")
	p.untilAcked(m)
	p.soon("the answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
	stopServer()
	p.unstored(p.sayIn("CTALK", m.ts, "UALICE", "And now?"))
	defer p.serve()()
	p.soon("the second answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 2 })
	require.Empty(t, toldTo(p.fs, "UALICE"))
}

// TestAMentionWhileTheServerIsDown tells the writer once, and counts as lost when Slack won't send it again. Only what
// a person from the config wrote counts.
func TestAMentionWhileTheServerIsDown(t *testing.T) {
	p := newWholePath(t)
	stopServer := p.serve()
	_, stopBridge := p.connect()
	defer stopBridge()
	stopServer()
	lost := func() float64 { return series(t, "kw_slack_gave_up_total", "kind", lostEvent) }
	before := lost()
	stranger := p.say("", "UMALLORY", "<@"+fakeBotUser+"> ship it")
	p.unstored(stranger)
	p.again(stranger, "a-strangers-last", lastRetry)
	m := p.ask()
	p.soon("the note", func() bool { return len(toldTo(p.fs, "UALICE")) == 1 })
	require.Equal(t, notNow, toldTo(p.fs, "UALICE")[0].text)
	p.again(m, m.envelope, 1)
	require.Equal(t, before, lost(), "the stranger's message counts")
	p.again(m, "the-last", lastRetry)
	p.soon("the count", func() bool { return lost() > before })
	require.Equal(t, before+1, lost())
	require.Len(t, toldTo(p.fs, "UALICE"), 1)
	require.False(t, p.fs.acked(m.envelope))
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
		return slices.Equal(p.fs.shownStatuses(), []string{"is working: Fix ‹!channel› " + strings.Repeat("x", 22) + "…"})
	})
	p.ready.Store(true)
	first := p.threadOf(run.GetID())
	p.soon("the task", func() bool { return len(p.in(first.ts, "Ship it?")) > 0 })
	p.soon("no status", func() bool { return len(p.fs.shownStatuses()) == 0 })
	p.press(p.in(first.ts, "Ship it?")[0], "Approve")
	require.NoError(t, run.Get(t.Context(), nil))
	p.soon("the end", func() bool { return len(p.in(first.ts, "I'm done.")) > 0 })
	require.Empty(t, p.fs.shownStatuses())
}
