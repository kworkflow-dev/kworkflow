package slackbridge

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// runs is how many runs of the Workflow started.
func (p *wholePath) runs() int {
	p.t.Helper()
	list, err := p.client.ListWorkflow(p.t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: "WorkflowType = '" + engine.RunWorkflowName + "' AND WorkflowId STARTS_WITH 'run/team-a/" + p.workflow + "/'"})
	require.NoError(p.t, err)
	return len(list.Executions)
}

// private is what the bot told user alone in thread.
func (p *wholePath) private(user, thread, says string) []fakeslack.Post {
	return p.fs.Sent(func(q fakeslack.Post) bool {
		return q.User == user && q.Thread == thread && strings.Contains(q.Text, says)
	})
}

// TestAButtonStartsARunOnTheWholePath has a person talk with the bot until a reply shows "Build this", and two people
// press it. Only the one whom the server lets start it does, in that thread, and a second press gets a private answer.
// The agent never reads the button.
func TestAButtonStartsARunOnTheWholePath(t *testing.T) {
	p := newWholePath(t)
	p.talksInReview = true
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	var wf v1alpha1.Workflow
	require.NoError(t, p.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: p.workflow}, &wf))
	wf.Spec.AllowedStarters.Requests = append(wf.Spec.AllowedStarters.Requests, v1alpha1.StartRequest{Text: "build this", Input: map[string]string{"issue": "7"}, Button: "Build this"})
	require.NoError(t, p.kube.Update(t.Context(), &wf))

	p.ready.Store(true)
	m := p.sayIn("CREVIEW", "", "UALICE", "<@"+fakeslack.BotUser+"> the login page needs a dark mode")
	p.untilAcked(m)
	p.soon("the reply", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
	reply := p.in(m.ts, "The budget test fails.")[0]

	p.pressAs("UERIN", reply, "Build this")
	p.soon("a private answer for someone who can't start it", func() bool { return len(p.private("UERIN", m.ts, "")) > 0 })
	require.Zero(t, p.runs(), "the check is the one of the person who pressed")

	p.pressAs("UALICE", reply, "Build this")
	p.soon("the run in the thread", func() bool { return len(p.in(m.ts, "Run ID: ")) == 1 })
	require.Equal(t, 1, p.runs())

	again := pressed(t, reply, "UALICE", "Build this")
	again.ActionCallback.BlockActions[0].ActionTs = "1700000010.000001"
	raw, err := json.Marshal(again)
	require.NoError(t, err)
	p.fs.Send("interactive", json.RawMessage(raw))
	p.soon("the private answer", func() bool {
		return len(p.private("UALICE", m.ts, "A run works here already")) == 1
	})
	require.Equal(t, 1, p.runs(), "a second press starts nothing")
	for _, opened := range p.agent.Opens() {
		require.NotContains(t, fmt.Sprint(opened), "Build this", "the agent doesn't read the button as something that the bot said")
	}
}

// TestWhereTheButtonShows has a reply of one message show the button, one of several none, and a direct message no
// request to start, so that nothing there could have a button.
func TestWhereTheButtonShows(t *testing.T) {
	e, c, place := chatting(t)
	e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w", Version: "v1", Text: "build this", Button: "Build this"}}}
	got := c.Requests(t.Context(), chat.RequestsCall{Place: place, Person: "UALICE"})
	require.Equal(t, "Build this", got.Requests[0].Button)
	direct := place
	direct.Channel = "D1"
	c.config.Agents[DirectMessages] = Agent{Namespace: "team-a", Name: "coder"}
	require.Empty(t, c.Requests(t.Context(), chat.RequestsCall{Place: direct, Person: "UALICE"}).Requests)

	button := []chat.Button{{Action: chat.Begin, Label: "Build this", Value: "build this"}}
	short := chat.Post{Key: "reply/1", Kind: engine.KindAgent, Parts: []chat.Part{{Markdown: "Sounds clear."}}, Buttons: button}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: short}, nil).Outcome)
	long := chat.Post{Key: "reply/2", Kind: engine.KindAgent, Parts: []chat.Part{{Markdown: strings.Repeat("A line of an answer that goes on.\n\n", 400)}}, Buttons: button}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: long}, nil).Outcome)
	var labels [][]string
	for _, p := range e.posted() {
		labels = append(labels, buttonLabels(p))
	}
	require.Greater(t, len(labels), 2, "the long reply takes several messages")
	require.Equal(t, []string{"Build this"}, labels[0])
	for _, l := range labels[1:] {
		require.Empty(t, l)
	}
}

func buttonsFor(n int) (out []chat.Button) {
	for i := range n {
		out = append(out, chat.Button{Action: chat.Begin, Label: fmt.Sprint("Do ", i), Value: fmt.Sprint("do ", i)})
	}
	return out
}

// TestEachButtonHasItsOwnActionID gives the buttons of one block ids that differ, as Slack wants, and reads each as a press of
// its own phrase. The fake Slack fails a test that posts two with one id.
func TestEachButtonHasItsOwnActionID(t *testing.T) {
	e, c, place := chatting(t)
	p := chat.Post{Key: "reply/1", Kind: engine.KindAgent, Parts: []chat.Part{{Markdown: "Sounds clear."}}, Buttons: buttonsFor(3)}
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil).Outcome)
	for i := range 3 {
		var got told
		require.NoError(t, c.TakeClick(t.Context(), pressed(t, e.posted()[0], "UALICE", fmt.Sprint("Do ", i)), &got))
		click := only(t, got.events).Click
		require.Equal(t, chat.Begin, click.Action)
		require.Equal(t, fmt.Sprint("do ", i), click.Value)
	}
}

// TestAnAnswerStillGoesOutWhenSlackTakesNoBlocks posts the agent's words as text, with a button and without one.
func TestAnAnswerStillGoesOutWhenSlackTakesNoBlocks(t *testing.T) {
	for n := range 2 {
		t.Run(fmt.Sprint(n, " buttons"), func(t *testing.T) {
			e, c, place := chatting(t)
			e.slack.Refusal = func(p fakeslack.Post) string {
				if len(p.Blocks.BlockSet) > 0 {
					return "invalid_blocks"
				}
				return ""
			}
			p := chat.Post{Key: "reply/1", Kind: engine.KindAgent, Parts: []chat.Part{{Markdown: "Sounds clear."}}, Buttons: buttonsFor(n)}
			out := c.Post(t.Context(), chat.PostCall{Place: place, Post: p}, nil)
			require.Equal(t, chat.Done, out.Outcome, out.Reason)
			require.Len(t, e.posted(), 1)
			require.Contains(t, e.posted()[0].Text, "Sounds clear.")
		})
	}
}

// TestARunStartedByAPressReadsTheThreadUpToThePress needs no message that the reply answered: the reply is the message of the
// start, and what people wrote after it and before the press counts.
func TestARunStartedByAPressReadsTheThreadUpToThePress(t *testing.T) {
	e, c, place, call := talkAsked(t)
	reply := e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UKWORKFLOW", Text: "Sounds clear.", Bot: fakeslack.Human})
	e.slack.Remove(call.Message)
	between := e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "also in blue", Bot: fakeslack.Human})
	call.Message, call.Until = reply, when(between)
	e.slack.Add(fakeslack.Post{Channel: "C1", Thread: place.Thread, User: "UBOB", Text: "after the press", Bot: fakeslack.Human})
	out := c.StartRun(t.Context(), call)
	require.Equal(t, chat.Done, out.Outcome, "%s: %s", out.Reason, out.Why)
	messages, _ := talkOfRun(t, e, out.Run.ID)
	require.Contains(t, fmt.Sprint(messages), "also in blue")
	require.NotContains(t, fmt.Sprint(messages), "after the press")
}

// TestAPressOfSomeoneWhoMayNotStartIsNotTalk has Alice press after the Workflow stopped letting her start it. She gets
// the private answer, the agent isn't asked, and the button stays for anyone who still may.
func TestAPressOfSomeoneWhoMayNotStartIsNotTalk(t *testing.T) {
	p := newWholePath(t)
	p.talksInReview = true
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	var wf v1alpha1.Workflow
	key := ctrlclient.ObjectKey{Namespace: "team-a", Name: p.workflow}
	require.NoError(t, p.kube.Get(t.Context(), key, &wf))
	wf.Spec.AllowedStarters.Requests = append(wf.Spec.AllowedStarters.Requests, v1alpha1.StartRequest{Text: "build this", Input: map[string]string{"issue": "7"}, Button: "Build this"})
	require.NoError(t, p.kube.Update(t.Context(), &wf))
	p.ready.Store(true)
	m := p.sayIn("CREVIEW", "", "UALICE", "<@"+fakeslack.BotUser+"> the login page needs a dark mode")
	p.untilAcked(m)
	p.soon("the reply", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
	reply := p.in(m.ts, "The budget test fails.")[0]
	opens := len(p.agent.Opens())

	require.NoError(t, p.kube.Get(t.Context(), key, &wf))
	wf.Spec.AllowedStarters.Requests = nil
	require.NoError(t, p.kube.Update(t.Context(), &wf))
	p.pressAs("UALICE", reply, "Build this")
	p.soon("the private answer", func() bool { return len(p.private("UALICE", m.ts, "no longer offered")) == 1 })
	require.Len(t, p.agent.Opens(), opens, "a press is never a message to the agent")
	require.Len(t, p.in(m.ts, "The budget test fails."), 1)
	require.Zero(t, p.runs())
}
