package slackbridge

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	enumspb "go.temporal.io/api/enums/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

var runIDIn = regexp.MustCompile(`Run ID: \W*(run/[^\s\x60*]+)`)

// runOf is the ID of the run that asked started, from its thread.
func (p *wholePath) runOf(asked humanSaid) (id string) {
	p.t.Helper()
	for _, q := range p.in(asked.ts, "Run ID: ") {
		id = runIDIn.FindStringSubmatch(q.Text)[1]
	}
	require.NotEmpty(p.t, id)
	return id
}

// TestTheStartersAccountMayNotApprove has alice ask for a run in Slack whose reviewers exclude the starter. An
// operator then gives her Slack account another name, in each of the ways that docs/auth.md lists: a new name in
// slack.people with no record, a record replaced by one with another user, and a record deleted with an entry
// added. The run remembers the account that started it, so her click is refused under the new name too. A Workflow
// whose reviewers don't exclude the starter still takes her click.
func TestTheStartersAccountMayNotApprove(t *testing.T) {
	listed := func(user string) *map[v1alpha1.Account]people.Answer {
		return &map[v1alpha1.Account]people.Answer{alicesAccount: record(user, alicesAccount)}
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
		"record-replaced":            {state{map[string]Person{}, listed("alice")}, state{map[string]Person{}, listed("alice2")}, v1alpha1.SeparationExcludeInitiator},
		"record-deleted-entry-added": {state{map[string]Person{}, listed("alice")}, state{entry("alice2"), nil}, v1alpha1.SeparationExcludeInitiator},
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
			id := p.runOf(asked)
			require.Empty(t, p.fs.Sent(func(q fakeslack.Post) bool { return strings.Contains(q.Text, alicesAccount.ID) }), "no post shows the starter's account")
			stopWork()
			stopBridge()

			p.entries = c.after.entries
			p.accounts.Store(c.after.records)
			bridge, stopBridge = p.connect()
			defer stopBridge()
			defer p.work(bridge)()
			decided := func() bool {
				if c.excludes != "" {
					return p.told("UALICE", engine.StartedThis) > 0
				}
				d, err := p.client.DescribeWorkflow(t.Context(), id, "")
				return err == nil && d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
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
				p.press(card, "Approve")
				p.soon("an answer to the click", func() bool { return decided() || p.told("UALICE", answerUnconfirmed) >= presses })
			}
			if c.excludes != "" {
				p.stillOpen(id)
			}
		})
	}
}

// TestAClickReachesItsTask follows a click on a task's card. The click and the inbox's answer are one trace. The
// task's own span is in the run's trace and has the click's kworkflow.task as its workflow ID.
func TestAClickReachesItsTask(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	asked := p.ask()
	p.untilAcked(asked)
	p.press(p.shown(asked), "Approve")
	p.soon("the task's span in the trace of the click's task", func() bool {
		var click, took, task sdktrace.ReadOnlySpan
		for _, s := range p.spans.Ended() {
			switch {
			case s.Name() == "slack interaction" && attrsOf(s)["kworkflow.task"] != "":
				click = s
			case s.Name() == "HandleUpdate:"+engine.RespondUpdate:
				took = s
			case s.Name() == "RunWorkflow:"+engine.HumanTaskWorkflowName:
				task = s
			}
		}
		if click == nil || took == nil || task == nil {
			return false
		}
		require.Equal(t, click.SpanContext().TraceID(), took.SpanContext().TraceID())
		require.NotEqual(t, click.SpanContext().TraceID(), task.SpanContext().TraceID())
		require.Equal(t, attrsOf(click)["kworkflow.task"], attrsOf(task)["temporalWorkflowID"])
		return true
	})
}
