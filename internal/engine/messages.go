package engine

import (
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// MessageUpdate is the Temporal update that sends a run a message.
const MessageUpdate = "message"

// Limits on a run's messages. Each message's text is in the run's history twice: in its
// update, and in the input of the agent step that receives it.
const (
	MaxMessageText = 4 << 10
	maxQueued      = 50
	maxQueuedText  = 32 << 10
)

// Message is what a person sends a run, with the sender set by the inbox.
type Message struct {
	From   string   `json:"from"`
	Groups []string `json:"groups,omitempty"`
	// Accounts names the sender in other systems, to match the run's initiator.
	Accounts map[string]string `json:"accounts,omitempty"`
	// Via is the caller that sent the message on From's behalf, or "" when From sent it.
	Via  string `json:"via,omitempty"`
	Text string `json:"text"`
}

// QueuedMessage is a message as an agent step receives it in its data.
type QueuedMessage struct {
	From string    `json:"from"`
	Via  string    `json:"via,omitempty"`
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

// queue holds a run's messages until its next agent step takes them.
type queue struct {
	queued  []QueuedMessage
	text    int
	dropped int
}

// setMessageUpdate accepts messages from the senders the definition allows. Registering a
// handler issues no command, so runs that get no message replay as before
// (TestReplayRecordedHistories).
func (r *runner) setMessageUpdate(ctx workflow.Context) error {
	return workflow.SetUpdateHandlerWithOptions(ctx, MessageUpdate,
		func(ctx workflow.Context, m Message) error {
			r.messages.queued = append(r.messages.queued, QueuedMessage{From: m.From, Via: m.Via, At: workflow.Now(ctx), Text: m.Text})
			r.messages.text += len(m.Text)
			for len(r.messages.queued) > maxQueued || r.messages.text > maxQueuedText {
				r.messages.text -= len(r.messages.queued[0].Text)
				r.messages.queued = r.messages.queued[1:]
				r.messages.dropped++
			}
			return nil
		},
		workflow.UpdateHandlerOptions{Validator: func(m Message) error {
			switch {
			case m.Text == "":
				return rejection(ErrInvalidResponse, "the message has no text")
			case len(m.Text) > MaxMessageText || !utf8.ValidString(m.Text):
				return rejection(ErrInvalidResponse, "the text must be valid UTF-8 of at most %d bytes", MaxMessageText)
			case !r.maySend(m):
				return rejection(ErrIneligible, "%s may not send this run messages", m.From)
			}
			return nil
		}},
	)
}

// maySend checks m's sender against the run's own definition, never the live Workflow.
func (r *runner) maySend(m Message) bool {
	if m.From == "" {
		return false
	}
	s := r.in.Definition.Senders
	if s == nil {
		s = &ir.Senders{Starter: true}
		for leaf := range ir.Leaves(r.in.Definition.AllSteps()) {
			var p *ir.Policy
			switch {
			case leaf.Approval != nil:
				p = &leaf.Approval.Policy
			case leaf.Agent != nil:
				p = leaf.Agent.Policy
			}
			if p != nil {
				s.Users, s.Groups = append(s.Users, p.Users...), append(s.Groups, p.Groups...)
			}
		}
	}
	return s.Starter && isInitiator(r.in.Initiator, r.in.InitiatorSystem, m.From, m.Accounts) ||
		slices.Contains(s.Users, m.From) ||
		slices.ContainsFunc(m.Groups, func(g string) bool { return slices.Contains(s.Groups, g) })
}

// takeMessages adds the waiting messages to an agent step's data and empties the queue.
func (r *runner) takeMessages(data map[string]any) map[string]any {
	if len(r.messages.queued) == 0 && r.messages.dropped == 0 {
		return data
	}
	out := map[string]any{ir.MessagesKey: r.messages.queued}
	maps.Copy(out, data)
	if r.messages.dropped > 0 {
		out[ir.DroppedMessagesKey] = r.messages.dropped
	}
	r.messages = queue{}
	return out
}
