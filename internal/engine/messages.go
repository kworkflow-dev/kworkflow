package engine

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// MessageUpdate is the Temporal update that sends a run a message.
const MessageUpdate = "message"

// MaySendQuery asks a run whether a Sender may send it messages. A query isn't recorded,
// so the sender's groups and accounts stay out of the run's history.
const MaySendQuery = "maySend"

// Limits on a run's messages, in bytes of the JSON a QueuedMessage encodes to. Each message
// is in the run's history twice: in its update, and in the input of the agent step that
// receives it.
const (
	MaxMessageSize = 4 << 10
	maxQueued      = 50
	maxQueuedSize  = 32 << 10
	// MaxMessages is how many messages a run accepts in its life. Each costs about five
	// history events, so 200 add about 1,000, and a stage graph at its 8,000-event budget
	// stays under Temporal's 10,240-event warning. shortcut: a run that needs more must
	// continue-as-new to reset its history; raise this then.
	MaxMessages = 200
)

// Sender is who asks MaySendQuery whether they may send, as the inbox knows them.
type Sender struct {
	// Agent names an agent the authoring server authenticated. It matches only a run that
	// agent started, when the run lets its starter send (TestAllowedSendersFollowTheRunsDefinition).
	Agent  string   `json:"agent,omitempty"`
	User   string   `json:"user"`
	Groups []string `json:"groups,omitempty"`
	// Accounts names the sender in other systems, to match the run's initiator.
	Accounts map[string]string `json:"accounts,omitempty"`
}

// Message is what a person sends a run, with the sender set by the inbox. It is recorded
// in the run's history, so it carries no groups or accounts.
type Message struct {
	From string `json:"from"`
	// Via is the caller that sent the message on From's behalf, or "" when From sent it.
	Via  string `json:"via,omitempty"`
	Text string `json:"text"`
	// System is the system From is a name in, as RunInput.InitiatorSystem names them. A run
	// ignores it. A conversation takes only SystemInbox.
	System string `json:"system,omitempty"`
	// Context is what was said around a message to a conversation. A run ignores it.
	Context *MessageContext `json:"context,omitempty"`
	// KeepApproval makes a run refuse the message when it would end an open approval
	// (TestAMessageCanKeepTheApprovalOpen).
	KeepApproval bool `json:"keepApproval,omitempty"`
	// Approval is the Visit of the approval that the message is to end. The run refuses the message
	// when that one isn't open (TestAMessageForOneApproval).
	Approval string `json:"approval,omitempty"`
	// Held tells a run's conversation that the run refused the message for KeepApproval.
	Held bool `json:"held,omitempty"`
}

// QueuedMessage is a message as an agent step receives it in its data.
type QueuedMessage struct {
	From string    `json:"from"`
	Via  string    `json:"via,omitempty"`
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

func (m Message) queued(ctx workflow.Context) QueuedMessage {
	return QueuedMessage{From: m.From, Via: m.Via, At: workflow.Now(ctx), Text: m.Text}
}

// MessageReceipt is what a run says of a message it accepted.
type MessageReceipt struct {
	// Number counts the messages the run has accepted, this one included. RunStatus says how
	// many of them still wait for an agent step.
	Number int `json:"number"`
}

// Size is the length of m's JSON, which MaxMessageSize limits.
func (m QueuedMessage) Size() int {
	b, _ := json.Marshal(m)
	return len(b)
}

// OpenApproval is the Visit of the approval for which a run refused a message with KeepApproval, or
// "" when err says anything else.
func OpenApproval(err error) (visit string) {
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && app.Type() == ErrApprovalOpen {
		_ = app.Details(&visit)
	}
	return visit
}

// queue holds a run's messages until its next agent step takes them.
type queue struct {
	queued   []QueuedMessage
	accepted int
}

// fits says whether q has room for m.
func (q queue) fits(m QueuedMessage) bool {
	size := m.Size()
	for _, waiting := range q.queued {
		size += waiting.Size()
	}
	return len(q.queued) < maxQueued && size <= maxQueuedSize
}

// setMessageHandlers answers MaySendQuery and accepts MessageUpdate. The inbox asks the
// query before it sends the update. Registering a handler issues no command, so runs that
// get no message replay as before (TestReplayRecordedHistories).
func (r *runner) setMessageHandlers(ctx workflow.Context) error {
	if err := workflow.SetQueryHandler(ctx, MaySendQuery, func(s Sender) (bool, error) {
		if r.loading() {
			return false, errors.New("the run is still loading its definition")
		}
		return r.maySend(s), nil
	}); err != nil {
		return err
	}
	return workflow.SetUpdateHandlerWithOptions(ctx, MessageUpdate,
		func(ctx workflow.Context, m Message) (MessageReceipt, error) {
			r.messages.queued = append(r.messages.queued, m.queued(ctx))
			r.messages.accepted++
			return MessageReceipt{Number: r.messages.accepted}, nil
		},
		workflow.UpdateHandlerOptions{Validator: func(vctx workflow.Context, m Message) error {
			if err := checkMessage(vctx, m); err != nil {
				return err
			}
			if ctx.Err() != nil {
				return rejection(ErrNoMoreMessages, "this can't take any more messages: it is stopping")
			}
			open := r.now.Discussed()
			if m.KeepApproval && open != "" {
				return temporal.NewApplicationError("the message would end the approval "+open, ErrApprovalOpen, open)
			}
			if m.Approval != "" && m.Approval != open {
				return rejection(ErrApprovalOver, "the approval %s is not open", m.Approval)
			}
			if r.messages.accepted >= MaxMessages {
				return rejection(ErrNoMoreMessages, "this can't take any more messages: it has accepted %d", MaxMessages)
			}
			if !r.messages.fits(m.queued(vctx)) {
				return rejection(ErrQueueFull, "too many messages wait for the next agent step: try again once it has started")
			}
			return nil
		}},
	)
}

// checkMessage refuses a message to a run or a conversation that has no sender, no text, or
// more than MaxMessageSize.
func checkMessage(ctx workflow.Context, m Message) error {
	switch {
	case m.From == "":
		return rejection(ErrIneligible, "the message has no sender")
	case m.Text == "":
		return rejection(ErrInvalidResponse, "the message has no text")
	case !utf8.ValidString(m.Text):
		return rejection(ErrInvalidResponse, "the text must be valid UTF-8")
	case m.queued(ctx).Size() > MaxMessageSize:
		return rejection(ErrInvalidResponse, "the message is over %d bytes as JSON", MaxMessageSize)
	}
	return nil
}

// maySend checks s against the run's own definition, never the live Workflow
// (TestAllowedSendersFollowTheRunsDefinition).
func (r *runner) maySend(s Sender) bool {
	if s.User == "" && s.Agent == "" {
		return false
	}
	allowed := r.in.Definition.Senders
	if allowed == nil {
		allowed = &ir.Senders{Starter: true}
		for leaf := range ir.Leaves(r.in.Definition.AllSteps()) {
			var p *ir.Policy
			switch {
			case leaf.Approval != nil:
				p = &leaf.Approval.Policy
			case leaf.Agent != nil:
				p = leaf.Agent.Policy
			}
			if p != nil {
				allowed.Users, allowed.Groups = append(allowed.Users, p.Users...), append(allowed.Groups, p.Groups...)
			}
		}
	}
	if s.Agent != "" {
		return allowed.Starter && r.in.InitiatorSystem == SystemAgent && r.in.Initiator == s.Agent
	}
	return allowed.Starter && verifiedInitiator(r.in.Initiator, r.in.InitiatorSystem, s.User, s.Accounts) ||
		slices.Contains(allowed.Users, s.User) ||
		slices.ContainsFunc(s.Groups, func(g string) bool { return slices.Contains(allowed.Groups, g) })
}

// takeMessages adds the waiting messages to an agent step's data and empties the queue.
func (r *runner) takeMessages(data map[string]any) map[string]any {
	if len(r.messages.queued) == 0 {
		return data
	}
	out := map[string]any{ir.MessagesKey: r.messages.queued}
	maps.Copy(out, data)
	r.messages.queued = nil
	return out
}
