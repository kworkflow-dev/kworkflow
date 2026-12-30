package engine_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// send sends m to the run at d after it starts.
func send(env *testsuite.TestWorkflowEnvironment, at time.Duration, m engine.Message) *outcome {
	out := &outcome{}
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(engine.MessageUpdate, fmt.Sprint(at, m), capture{out}, m)
	}, at)
	return out
}

// openingData is the data an agent's opening carried, or nil when it carried none.
func openingData(t *testing.T, opening map[string]any) map[string]any {
	t.Helper()
	text := opening["parts"].([]map[string]any)[0]["text"].(string)
	_, body, ok := strings.Cut(text, "```json\n")
	if !ok {
		return nil
	}
	body, _, _ = strings.Cut(body, "\n```")
	var data map[string]any
	if err := json.Unmarshal([]byte(body), &data); err != nil {
		t.Fatal(err)
	}
	return data
}

// gated runs an approval that a person decides an hour in, then agent steps a and b.
func gated(t *testing.T, def func(ir.Definition) ir.Definition, messages ...engine.Message) (*fakea2a.Server, []*outcome) {
	t.Helper()
	fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
	env := newEnv(t, fake)
	gate := approveAfter(env, time.Hour)
	var outs []*outcome
	for i, m := range messages {
		outs = append(outs, send(env, time.Minute+time.Duration(i)*time.Second, m))
	}
	d := definition(gate, agentStep("a", "go"), agentStep("b", "go"))
	if def != nil {
		d = def(d)
	}
	if _, err := run(t, env, d, map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	return fake, outs
}

func TestTheNextAgentStepReceivesTheMessagesOnce(t *testing.T) {
	fake, outs := gated(t, nil,
		engine.Message{From: "alice", Text: "use pkg/foo"},
		engine.Message{From: "bob", Via: "slack-bridge", Text: "skip the docs"},
	)
	for _, o := range outs {
		if o.rejected != nil {
			t.Fatalf("a message was refused: %v", o.rejected)
		}
	}
	opens := fake.Opens()
	data := openingData(t, opens[0])
	messages, _ := json.Marshal(data["messages"])
	var got []engine.QueuedMessage
	if err := json.Unmarshal(messages, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].From != "alice" || got[0].Text != "use pkg/foo" || got[0].Via != "" ||
		got[1].From != "bob" || got[1].Via != "slack-bridge" || got[1].Text != "skip the docs" || got[0].At.IsZero() {
		t.Errorf("a received %+v, want alice's message, then bob's through slack-bridge", got)
	}
	if data := openingData(t, opens[1]); data != nil {
		t.Errorf("b received %v, want no data", data)
	}
}

// A run refuses a message that doesn't fit beside those that wait, so every message it took
// reaches the next agent step. After that step starts, there is room again.
func TestAFullQueueRefusesAMessage(t *testing.T) {
	for name, tt := range map[string]struct{ fit, size int }{
		"50 messages": {50, 1},
		"32 KiB":      {8, engine.MaxMessageSize - 100},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
			env := newEnv(t, fake)
			gate := approveAfter(env, time.Hour)
			m := engine.Message{From: "alice", Text: strings.Repeat("x", tt.size)}
			for i := range tt.fit {
				send(env, time.Minute+time.Duration(i)*time.Second, m)
			}
			full, later := send(env, 30*time.Minute, m), send(env, 90*time.Minute, m)
			if _, err := run(t, env, definition(gate, agentStep("a", "go"), named("last", gate)), map[string]any{"v": "1"}); err != nil {
				t.Fatal(err)
			}
			if got := rejectionType(t, full); got != engine.ErrQueueFull {
				t.Errorf("message %d: rejection = %s, want %s", tt.fit+1, got, engine.ErrQueueFull)
			}
			if got := len(openingData(t, fake.Opens()[0])["messages"].([]any)); got != tt.fit {
				t.Errorf("a received %d messages, want %d", got, tt.fit)
			}
			if unread := len(queryStatus(t, env).Waiting); later.rejected != nil || unread != 1 {
				t.Errorf("after a started, a message got %v and %d are unread, want it taken and 1", later.rejected, unread)
			}
		})
	}
}

// TestAClosedRunCountsItsUnreadMessages sends one message before an agent step and one while a
// last approval waits. TestCancelRun in internal/inbox has a canceled run.
func TestAClosedRunCountsItsUnreadMessages(t *testing.T) {
	for name, approved := range map[string]bool{"completed": true, "failed": false} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
				if err := workflow.Sleep(ctx, time.Hour); err != nil {
					return nil, err
				}
				return &engine.Decision{Responder: "alice", Approved: in.Step == "first" || approved}, nil
			})
			send(env, time.Minute, engine.Message{From: "alice", Text: "use pkg/foo"})
			send(env, 90*time.Minute, engine.Message{From: "alice", Text: "too late"})
			before, after, end := statusAt(t, env, 2*time.Minute), statusAt(t, env, 80*time.Minute), statusAt(t, env, 100*time.Minute)
			def := definition(named("first", approvalStep(false)), agentStep("a", "go"), named("last", approvalStep(false)))
			if _, err := run(t, env, def, map[string]any{"v": "1"}); (err == nil) != approved {
				t.Errorf("the run ended with %v", err)
			}
			if got := queryStatus(t, env); len(got.Waiting) != 1 {
				t.Errorf("the run ended with %d unread messages, want 1", len(got.Waiting))
			}
			seen := [][2]int{{before.Messages, len(before.Waiting)}, {after.Messages, len(after.Waiting)}, {end.Messages, len(end.Waiting)}}
			if want := [][2]int{{1, 1}, {1, 0}, {2, 1}}; !slices.Equal(seen, want) {
				t.Errorf("messages and unread ones = %v, want %v", seen, want)
			}
		})
	}
}

// allowed asks the run in, waiting on an approval, whether s may send it messages.
func allowed(t *testing.T, in engine.RunInput, s engine.Sender) bool {
	t.Helper()
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	var may bool
	var err error
	env.RegisterDelayedCallback(func() {
		var v converter.EncodedValue
		if v, err = env.QueryWorkflow(engine.MaySendQuery, s); err == nil {
			err = v.Get(&may)
		}
	}, time.Minute)
	in.Input = map[string]any{"v": "1"}
	env.ExecuteWorkflow(engine.RunWorkflowName, in)
	if err != nil {
		t.Fatal(err)
	}
	return may
}

// compiled is the definition of a Workflow whose approval uses the policy steps, and
// whose policy unused no step uses.
func compiled(t *testing.T) ir.Definition {
	t.Helper()
	var wf v1alpha1.Workflow
	if err := yaml.UnmarshalStrict([]byte(`
metadata: {name: wf, namespace: ns}
spec:
  humanPolicies:
    steps: {users: [alice]}
    unused: {users: [zed], groups: [zeds]}
  steps:
    - name: ok
      approval: {policy: steps, title: "Ship?"}
`), &wf); err != nil {
		t.Fatal(err)
	}
	def, err := compiler.Compile(&wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *def
}

// A run checks senders against the definition it started with.
func TestAllowedSendersFollowTheRunsDefinition(t *testing.T) {
	gate := approvalStep(false)
	byDefault := definition(gate, agentStep("a", "go"))
	withAgentPolicy := byDefault
	withAgentPolicy.Steps = []ir.Step{gate, agentStep("a", "go")}
	withAgentPolicy.Steps[1].Agent.Policy = &ir.Policy{Users: []string{"erin"}, Groups: []string{"eng"}}
	only := func(s ir.Senders) ir.Definition { d := byDefault; d.Senders = &s; return d }
	for _, tt := range []struct {
		name              string
		def               ir.Definition
		initiator, system string
		s                 engine.Sender
		want              bool
	}{
		{"by default, an approval policy's user", byDefault, "", "", engine.Sender{User: "alice"}, true},
		{"by default, an agent step's policy's user", withAgentPolicy, "", "", engine.Sender{User: "erin"}, true},
		{"by default, an agent step's policy's group", withAgentPolicy, "", "", engine.Sender{User: "frank", Groups: []string{"eng"}}, true},
		{"by default, someone no policy names", byDefault, "", "", engine.Sender{User: "carol", Groups: []string{"reviewers"}}, false},
		{"by default, a policy no step uses", compiled(t), "", "", engine.Sender{User: "zed", Groups: []string{"zeds"}}, false},
		{"a listed user", only(ir.Senders{Users: []string{"carol"}}), "", "", engine.Sender{User: "carol"}, true},
		{"a listed group", only(ir.Senders{Groups: []string{"sre"}}), "", "", engine.Sender{User: "carol", Groups: []string{"sre"}}, true},
		{"a policy's user left out of the list", only(ir.Senders{Users: []string{"carol"}}), "", "", engine.Sender{User: "alice"}, false},
		{"no sender", byDefault, "", "", engine.Sender{}, false},
		// An initiator with no system is a name from the event's body, so starter never matches it.
		{"an unverified starter by name", only(ir.Senders{Starter: true}), "bob", "", engine.Sender{User: "bob"}, false},
		{"an unverified starter in another case", byDefault, "bob", "", engine.Sender{User: "BOB"}, false},
		{"an unverified starter by another system's account", byDefault, "bob", "", engine.Sender{User: "mallory", Accounts: map[string]string{engine.SystemGitHub: "Bob"}}, false},
		{"a verified starter", only(ir.Senders{Starter: true}), "dave", engine.SystemKubernetes, engine.Sender{User: "x", Accounts: map[string]string{engine.SystemKubernetes: "dave"}}, true},
		{"a verified starter by default", byDefault, "dave", engine.SystemKubernetes, engine.Sender{User: "x", Accounts: map[string]string{engine.SystemKubernetes: "dave"}}, true},
		{"the starter's name in another system", byDefault, "dave", engine.SystemKubernetes, engine.Sender{User: "dave", Accounts: map[string]string{engine.SystemGitHub: "dave"}}, false},
		{"the starter's Kubernetes name in another case", byDefault, "dave", engine.SystemKubernetes, engine.Sender{User: "x", Accounts: map[string]string{engine.SystemKubernetes: "DAVE"}}, false},
		{"the starter's GitHub login in another case", byDefault, "Dave", engine.SystemGitHub, engine.Sender{User: "x", Accounts: map[string]string{engine.SystemGitHub: "dave"}}, true},
		{"a starter through the inbox, by user name", only(ir.Senders{Starter: true}), "alice", engine.SystemInbox, engine.Sender{User: "alice"}, true},
		{"someone else on a run started through the inbox", only(ir.Senders{Starter: true}), "alice", engine.SystemInbox, engine.Sender{User: "bob", Accounts: map[string]string{engine.SystemInbox: "alice"}}, false},
		{"a starter through the inbox, in another case", only(ir.Senders{Starter: true}), "alice", engine.SystemInbox, engine.Sender{User: "Alice"}, false},
		{"the agent that started the run", byDefault, "factory", engine.SystemAgent, engine.Sender{Agent: "factory"}, true},
		{"another agent", byDefault, "factory", engine.SystemAgent, engine.Sender{Agent: "helper"}, false},
		{"the starting agent when the list leaves the starter out", only(ir.Senders{Users: []string{"carol"}}), "factory", engine.SystemAgent, engine.Sender{Agent: "factory"}, false},
		{"an agent named as a person who started the run", byDefault, "factory", engine.SystemInbox, engine.Sender{Agent: "factory"}, false},
		{"an agent named in the list's users", only(ir.Senders{Users: []string{"factory"}}), "", "", engine.Sender{Agent: "factory"}, false},
		{"a person named as the agent that started the run", byDefault, "factory", engine.SystemAgent, engine.Sender{User: "factory"}, false},
		{"a person with the agent's name as an agent account", byDefault, "factory", engine.SystemAgent, engine.Sender{User: "bob", Accounts: map[string]string{engine.SystemAgent: "factory"}}, false},
		{"a verified starter when the list leaves them out", only(ir.Senders{Users: []string{"carol"}}), "dave", engine.SystemKubernetes, engine.Sender{User: "x", Accounts: map[string]string{engine.SystemKubernetes: "dave"}}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := allowed(t, engine.RunInput{Definition: tt.def, Initiator: tt.initiator, InitiatorSystem: tt.system}, tt.s); got != tt.want {
				t.Errorf("may send = %v, want %v", got, tt.want)
			}
		})
	}
}

// zed shares a Kubernetes account with alice, who started the run. Only alice is its starter.
func TestASharedKubernetesAccountMakesNoStarter(t *testing.T) {
	shared := map[string]string{"kubernetes": "system:serviceaccount:ci:shared"}
	in := engine.RunInput{Definition: definition(approvalStep(false)), Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: engine.AccountIDs(shared, "slack:T1/U1")}
	if allowed(t, in, engine.Sender{User: "zed", Accounts: shared}) {
		t.Error("zed may send to alice's run as its starter")
	}
	if !allowed(t, in, engine.Sender{User: "alice2", CheckedAccounts: []string{"slack:T1/U1"}}) {
		t.Error("alice under another name, from her Slack account, may not send to her run")
	}
}

func TestAStarterIsKnownByTheirGitHubID(t *testing.T) {
	for _, tt := range []struct {
		name, login, id string
		accounts        map[string]string
		want            bool
	}{
		{"a login they renamed", "dave-2", "583231", map[string]string{"github": "dave", "githubID": "583231"}, true},
		{"a login that someone else took", "dave", "42", map[string]string{"github": "dave", "githubID": "583231"}, false},
		{"a login equal to the starter's ID", "octocat", "583231", map[string]string{"github": "583231"}, false},
		{"an ID equal to the starter's login", "583231", "999", map[string]string{"githubID": "583231"}, false},
		{"an ID on a run that has only the same login", "583231", "", map[string]string{"githubID": "583231"}, false},
		{"their login on a run without an ID", "dave", "", map[string]string{"github": "dave", "githubID": "583231"}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in := engine.RunInput{Definition: definition(approvalStep(false)), Initiator: tt.login, InitiatorAccounts: engine.AccountIDs(map[string]string{"githubID": tt.id}), InitiatorSystem: engine.SystemGitHub}
			if got := allowed(t, in, engine.Sender{User: "x", Accounts: tt.accounts}); got != tt.want {
				t.Errorf("may send = %v, want %v", got, tt.want)
			}
		})
	}
}

// The run refuses a message too large as JSON, and every message past MaxMessages, which
// keeps a flood from growing its history.
func TestTheRunRefusesMessagesItCantTake(t *testing.T) {
	for _, tt := range []struct {
		name string
		m    engine.Message
		want string
	}{
		{"no sender", engine.Message{Text: "hi"}, engine.ErrIneligible},
		{"no text", engine.Message{From: "alice"}, engine.ErrInvalidResponse},
		{"text over the limit", engine.Message{From: "alice", Text: strings.Repeat("x", engine.MaxMessageSize)}, engine.ErrInvalidResponse},
		{"control characters over the limit as JSON", engine.Message{From: "alice", Text: strings.Repeat("\x01", engine.MaxMessageSize/6)}, engine.ErrInvalidResponse},
		{"quotes over the limit as JSON", engine.Message{From: "alice", Text: strings.Repeat(`"`, engine.MaxMessageSize/2)}, engine.ErrInvalidResponse},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, outs := gated(t, nil, tt.m)
			if got := rejectionType(t, outs[0]); got != tt.want {
				t.Errorf("rejection = %s, want %s", got, tt.want)
			}
		})
	}
	t.Run("past MaxMessages", func(t *testing.T) {
		env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
		gate := approveAfter(env, time.Hour)
		// Each hour, 50 messages wait for the agent step that starts at its end.
		var steps []ir.Step
		var outs []*outcome
		for hour := range engine.MaxMessages/50 + 1 {
			steps = append(steps, named(fmt.Sprint("gate-", hour), gate), agentStep(fmt.Sprint("a-", hour), "go"))
			for i := range min(50, engine.MaxMessages+1-len(outs)) {
				outs = append(outs, send(env, time.Duration(hour)*time.Hour+time.Minute+time.Duration(i)*time.Second, engine.Message{From: "alice", Text: "hi"}))
			}
		}
		if _, err := run(t, env, definition(steps...), map[string]any{"v": "1"}); err != nil {
			t.Fatal(err)
		}
		for i, o := range outs[:engine.MaxMessages] {
			if o.rejected != nil {
				t.Fatalf("message %d was refused: %v", i+1, o.rejected)
			}
		}
		if got := rejectionType(t, outs[engine.MaxMessages]); got != engine.ErrNoMoreMessages {
			t.Errorf("message %d: rejection = %s, want %s", engine.MaxMessages+1, got, engine.ErrNoMoreMessages)
		}
	})
}
