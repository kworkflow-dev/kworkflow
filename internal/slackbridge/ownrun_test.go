package slackbridge

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

var runIDIn = regexp.MustCompile(`Run ID: \W*(run/[^\s\x60*]+)`)

// TestTheStartersAccountMayNotApprove has alice ask for a run in Slack whose reviewers exclude the starter. An
// operator then gives her Slack account another name, in each of the ways that docs/auth.md lists: a new name in
// slack.people with no record, a record replaced by one with another user, and a record deleted with an entry added. The run
// remembers the account that started it, so her click is refused under the new name too. A Workflow whose
// reviewers don't exclude the starter still takes her click.
func TestTheStartersAccountMayNotApprove(t *testing.T) {
	alices := v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/UALICE"}
	record := func(user string) *map[v1alpha1.Account]people.Answer {
		return &map[v1alpha1.Account]people.Answer{alices: {Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: []v1alpha1.Account{alices}}}}}
	}
	entry := func(user string) map[string]Person { return map[string]Person{"slack:T1/UALICE": {User: user}} }
	type state struct {
		entries map[string]Person
		records *map[v1alpha1.Account]people.Answer
	}
	for name, c := range map[string]struct {
		before, after state
		excludes      v1alpha1.SeparationOfDuties
	}{
		"entry-renamed":              {state{entry("alice"), nil}, state{entry("alice2"), nil}, v1alpha1.SeparationExcludeInitiator},
		"record-replaced":            {state{map[string]Person{}, record("alice")}, state{map[string]Person{}, record("alice2")}, v1alpha1.SeparationExcludeInitiator},
		"record-deleted-entry-added": {state{map[string]Person{}, record("alice")}, state{entry("alice2"), nil}, v1alpha1.SeparationExcludeInitiator},
		"starter-may-approve":        {state{entry("alice"), nil}, state{entry("alice"), nil}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			p := newWholePath(t)
			wf := &v1alpha1.Workflow{}
			require.NoError(t, p.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: p.workflow}, wf))
			policy := wf.Spec.HumanPolicies["reviewers"]
			policy.SeparationOfDuties = c.excludes
			policy.Users = append(policy.Users, "alice2")
			wf.Spec.HumanPolicies["reviewers"] = policy
			require.NoError(t, p.kube.Update(t.Context(), wf))
			defer p.serve()()

			p.entries = c.before.entries
			p.accounts.Store(c.before.records)
			bridge, stopBridge := p.connect()
			stopWork := p.work(bridge)
			asked := p.ask()
			p.untilAcked(asked)
			card := p.shown(asked)
			var id string
			for _, q := range p.fs.Sent(func(q fakeslack.Post) bool { return q.Thread == asked.ts && strings.Contains(q.Text, "Run ID: ") }) {
				id = runIDIn.FindStringSubmatch(q.Text)[1]
			}
			require.Empty(t, p.fs.Sent(func(q fakeslack.Post) bool { return strings.Contains(q.Text, alices.ID) }), "no post shows the starter's account")
			stopWork()
			stopBridge()

			p.entries = c.after.entries
			p.accounts.Store(c.after.records)
			bridge, stopBridge = p.connect()
			defer stopBridge()
			defer p.work(bridge)()
			told := func(text string) int {
				return len(p.fs.Sent(func(q fakeslack.Post) bool {
					return q.Method == "chat.postEphemeral" && q.User == "UALICE" && strings.Contains(q.Text, text)
				}))
			}
			status := func() enumspb.WorkflowExecutionStatus {
				d, err := p.client.DescribeWorkflow(t.Context(), id, "")
				if err != nil {
					return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
				}
				return d.Status
			}
			decided := func() bool {
				if c.excludes == "" {
					return status() == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
				}
				return told(engine.StartedThis) > 0
			}
			defer func() {
				if !t.Failed() {
					return
				}
				for _, q := range p.fs.Sent(func(q fakeslack.Post) bool { return q.User == "UALICE" }) {
					t.Logf("UALICE got %s: %s", q.Method, q.Text)
				}
				for line := range strings.SplitSeq(p.logs.String(), "\n") {
					if strings.Contains(line, `"level":"ERROR"`) {
						t.Log(line)
					}
				}
			}()
			// The worker has only just started again. When the inbox doesn't answer the bridge in time, the bridge
			// says that it doesn't know, and she answers again, as docs/slack.md tells her to.
			for presses := 1; !decided(); presses++ {
				require.LessOrEqual(t, presses, 5, "the inbox answers one of five clicks")
				p.pressAs("UALICE", card, "Approve")
				p.soon("an answer to the click", func() bool { return decided() || told(answerUnconfirmed) >= presses })
			}
			if c.excludes == "" {
				return
			}
			require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, status())
		})
	}
}
