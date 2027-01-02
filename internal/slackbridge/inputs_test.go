package slackbridge

import (
	"testing"

	"github.com/stretchr/testify/require"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// TestAWrongInputFromSlackStartsNothing asks the server for a run with a wrong input, with the command and as a
// thread does for a phrase. The thread puts "I can't start that:" before the reason and a period after it
// (TestWhatAnAskGets).
func TestAWrongInputFromSlackStartsNothing(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	var wf v1alpha1.Workflow
	require.NoError(t, p.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: p.workflow}, &wf))
	wf.Spec.Inputs = []v1alpha1.WorkflowInput{{Name: "issue", Type: v1alpha1.InputNumber}}
	require.NoError(t, p.kube.Update(t.Context(), &wf))
	bridge, stop := p.connect()
	defer stop()

	require.Equal(t, `The inbox didn't start the run: the input "issue" is of type string, not number.`,
		p.command("UALICE", `start team-a/`+p.workflow+` {"issue": "7"}`))
	require.Equal(t, `The inbox didn't start the run: the input "issue" is missing; there is no input "isue", only issue.`,
		p.command("UALICE", `start team-a/`+p.workflow+` {"isue": 7}`))

	started := bridge.StartRun(t.Context(), chat.StartCall{Place: p.place("17.1"), Person: "UALICE", Message: "17.1", Namespace: "team-a", Workflow: p.workflow, Input: map[string]any{"issue": "7"}})
	require.Equal(t, chat.Refused, started.Outcome)
	require.Equal(t, `the input "issue" is of type string, not number`, started.Why)
	require.Equal(t, inbox.Started{}, started.Run)
}
