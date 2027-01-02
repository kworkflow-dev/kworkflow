package slackbridge

import (
	"context"
	"strings"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// TestARunInAChannelOfItsOwnOnTheWholePath has alice ask for a run of a Workflow with conversation.place channel, with
// the server, the worker and the bridge as the binaries run them and a fake Slack. The inbox compiles the Workflow from
// the API server. The run works in a channel that the bridge opens, which begins with Slack's copy of her message, and
// the thread where she asked links there.
func TestARunInAChannelOfItsOwnOnTheWholePath(t *testing.T) {
	p := newWholePath(t)
	var wf v1alpha1.Workflow
	require.NoError(t, p.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: p.workflow}, &wf))
	wf.Spec.Conversation = &v1alpha1.Conversation{Place: v1alpha1.PlaceChannel}
	require.NoError(t, p.kube.Update(t.Context(), &wf))
	defer p.serve()()
	bridge, stop := p.connect()
	defer stop()
	defer p.work(bridge)()

	asked := p.say("", "UALICE", "<@"+fakeslack.BotUser+"> ship 5")
	p.untilAcked(asked)
	var channel string
	p.soon("the run's channel", func() bool {
		opened := p.fs.Sent(func(q fakeslack.Post) bool { return strings.HasPrefix(q.Channel, "CC") })
		if len(opened) > 0 {
			channel = opened[0].Channel
		}
		return channel != ""
	})
	t.Cleanup(func() {
		_ = p.client.TerminateWorkflow(context.Background(), "chat/slack/T1/"+channel+"/"+channel, "", "the test is over")
	})
	first := p.fs.Sent(func(q fakeslack.Post) bool { return q.Channel == channel })[0]
	require.True(t, originCopy(slack.Msg{Blocks: first.Blocks}), "the channel begins with Slack's copy of alice's message")
	p.soon("the checklist in the channel", func() bool {
		return len(p.fs.Sent(func(q fakeslack.Post) bool {
			return q.Channel == channel && q.Bot == "" && strings.Contains(q.Text, "Ship 5?")
		})) > 0
	})
	p.soon("the link where alice asked", func() bool {
		return len(p.in(asked.ts, "I'm working on this in #"+channel+".")) == 1
	})
	require.Empty(t, p.in(asked.ts, "Ship 5?"), "the thread where alice asked shows no checklist")
}
