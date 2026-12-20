package engine_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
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
		engine.Message{From: "mallory", Text: "push to main"},
	)
	if outs[0].rejected != nil || outs[1].rejected != nil {
		t.Fatalf("a policy's user and the initiator were refused: %v, %v", outs[0].rejected, outs[1].rejected)
	}
	if got := rejectionType(t, outs[2]); got != engine.ErrIneligible {
		t.Errorf("mallory's message: rejection = %s, want %s", got, engine.ErrIneligible)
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
	if _, ok := data["droppedMessages"]; ok {
		t.Error("a was told messages were dropped")
	}
	if data := openingData(t, opens[1]); data != nil {
		t.Errorf("b received %v, want no data", data)
	}
}

func TestTheQueueDropsTheOldestMessages(t *testing.T) {
	for _, tt := range []struct {
		name       string
		n, size    int
		kept, from int
	}{
		{"past 50 messages", 52, 1, 50, 2},
		{"past 32 KiB", 9, engine.MaxMessageText, 8, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var messages []engine.Message
			for i := range tt.n {
				text := fmt.Sprintf("%d:", i)
				messages = append(messages, engine.Message{From: "alice", Text: text + strings.Repeat("x", max(0, tt.size-len(text)))})
			}
			fake, _ := gated(t, nil, messages...)
			data := openingData(t, fake.Opens()[0])
			got := data["messages"].([]any)
			if len(got) != tt.kept || !strings.HasPrefix(got[0].(map[string]any)["text"].(string), fmt.Sprintf("%d:", tt.from)) {
				t.Errorf("a received %d messages starting with %.10v, want %d starting with message %d", len(got), got[0], tt.kept, tt.from)
			}
			if data["droppedMessages"] != float64(tt.n-tt.kept) {
				t.Errorf("droppedMessages = %v, want %d", data["droppedMessages"], tt.n-tt.kept)
			}
		})
	}
}

// A run checks senders against the definition it started with.
func TestAllowedSendersFollowTheRunsDefinition(t *testing.T) {
	only := func(s ir.Senders) func(ir.Definition) ir.Definition {
		return func(d ir.Definition) ir.Definition { d.Senders = &s; return d }
	}
	for _, tt := range []struct {
		name string
		def  func(ir.Definition) ir.Definition
		m    engine.Message
		want string
	}{
		{"by default, someone no policy names", nil, engine.Message{From: "carol", Groups: []string{"reviewers"}, Text: "hi"}, engine.ErrIneligible},
		{"a listed user", only(ir.Senders{Users: []string{"carol"}}), engine.Message{From: "carol", Text: "hi"}, ""},
		{"a listed group", only(ir.Senders{Groups: []string{"sre"}}), engine.Message{From: "carol", Groups: []string{"sre"}, Text: "hi"}, ""},
		{"a policy's user left out of the list", only(ir.Senders{Users: []string{"carol"}}), engine.Message{From: "alice", Text: "hi"}, engine.ErrIneligible},
		{"anyone when the list is empty", only(ir.Senders{}), engine.Message{From: "alice", Text: "hi"}, engine.ErrIneligible},
		{"the starter when the list has them", only(ir.Senders{Starter: true}), engine.Message{From: "bob", Text: "hi"}, ""},
		{"the starter when it doesn't", only(ir.Senders{Users: []string{"carol"}}), engine.Message{From: "bob", Text: "hi"}, engine.ErrIneligible},
		{"no sender", nil, engine.Message{Text: "hi"}, engine.ErrIneligible},
		{"no text", nil, engine.Message{From: "alice"}, engine.ErrInvalidResponse},
		{"text over the limit", nil, engine.Message{From: "alice", Text: strings.Repeat("x", engine.MaxMessageText+1)}, engine.ErrInvalidResponse},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, outs := gated(t, tt.def, tt.m)
			if tt.want == "" {
				if outs[0].rejected != nil {
					t.Fatalf("refused: %v", outs[0].rejected)
				}
				return
			}
			if got := rejectionType(t, outs[0]); got != tt.want {
				t.Errorf("rejection = %s, want %s", got, tt.want)
			}
		})
	}
}
