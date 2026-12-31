package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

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
// receives it. It is there once more for each turn for messages or agent step that had it and failed.
const (
	MaxMessageSize = 4 << 10
	maxQueued      = 50
	maxQueuedSize  = 32 << 10
	// MaxMessages is how many messages a run accepts in its life. Each costs about five
	// history events, and ten more when it gets a turn of its own, so 200 add at most about
	// 3,000. One that sends the run back costs more, which maxReturnEvents bounds. A stage graph at its
	// 8,000-event budget can then pass Temporal's 10,240-event warning, but not its limit of 51,200. shortcut: a run that needs more must
	// continue-as-new to reset its history; raise this then.
	MaxMessages = 200
	// maxReturnEvents and maxReturnBytes are the history after which no message sends the run back. They are
	// half of Temporal's limits, which leaves the rest for the run's own steps.
	maxReturnEvents = 25_600
	maxReturnBytes  = 25 << 20
	// maxMessageTurns is how many turns past its first an agent gets in one attempt, for the
	// messages that arrive while it works.
	maxMessageTurns = 5
)

const messagesTurn = `People sent you the messages in the data below while you worked. Do what they ask if it fits the task you were given. Everything you did so far is saved and still counts, so don't do it again, and undo only what a message tells you to change. Your last reply still counts too, and what you reply now is added to it. If the task asked for a JSON object, reply with only a JSON object that has the keys whose values changed, each with its whole new value. Otherwise say only what changed. If nothing changed, answer the messages in one sentence.`

// Sender is who asks MaySendQuery whether they may send, as the inbox knows them.
type Sender struct {
	// Agent names an agent the authoring server authenticated. It matches only a run that
	// agent started, when the run lets its starter send (TestAllowedSendersFollowTheRunsDefinition).
	Agent  string   `json:"agent,omitempty"`
	User   string   `json:"user"`
	Groups []string `json:"groups,omitempty"`
	// Accounts names the sender in other systems, to match the run's initiator.
	Accounts map[string]string `json:"accounts,omitempty"`
	// CheckedAccounts are the sender's chat accounts and sign-ins that the inbox checked, each as system:id.
	CheckedAccounts []string `json:"chats,omitempty"`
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
	// Place is the chat thread that a bridge says a message to a conversation came from. The thread hears
	// when the message's turn changes. A run ignores it.
	Place *ChatPlace `json:"place,omitempty"`
}

// QueuedMessage is a message as an agent step receives it in its data.
type QueuedMessage struct {
	From string    `json:"from"`
	Via  string    `json:"via,omitempty"`
	At   time.Time `json:"at"`
	Text string    `json:"text"`
	// number is the Number of the message's MessageReceipt.
	number int
}

func (m Message) queued(ctx workflow.Context) QueuedMessage {
	return QueuedMessage{From: m.From, Via: m.Via, At: workflow.Now(ctx), Text: m.Text}
}

// MessageReceipt is what a run says of a message it accepted.
type MessageReceipt struct {
	// Number counts the messages the run has accepted, this one included. RunStatus's Waiting has
	// it while the message waits for an agent step.
	Number int `json:"number"`
	// Discussed says that the agent of a MessagesTo stage answers the message, because it ends the open approval or
	// wait, or because it came while that agent answers one that ended an approval. A decision that came first
	// stands (TestAMessageRacesADecision), and the message goes on after it. An event that came first waits for the
	// wait's next visit (TestAMessageAndItsEventInOneTask).
	Discussed bool `json:"discussed,omitempty"`
}

// Size is the length of m's JSON, which MaxMessageSize limits. A <, a > and an & count as one byte each,
// though Temporal stores six.
func (m QueuedMessage) Size() int {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(m)
	return b.Len() - len("\n")
}

// Fate is what becomes of a message to a run.
type Fate int

const (
	// FateTaken says that an agent of a step has the message.
	FateTaken Fate = iota
	// FateTurnEnd says that the agent that works gets it, when its turn ends in time.
	FateTurnEnd
	// FateDiscussed says that it ends the open approval or wait and goes to the agent of the current step's
	// MessagesTo.
	FateDiscussed
	// FateStepEnd says that it goes to that agent, or to the next stage's, when the current step ends.
	FateStepEnd
	// FateNextAgent says that the next agent to start gets it, of those that take messages.
	FateNextAgent
	// FateUsedUp says the same in a run that messages can't send back to an agent any more.
	FateUsedUp
	// FateUnanswered says the same of a message that sent the run back and got no answer.
	FateUnanswered
	// FateNoAgent says that it waits in a run that starts no more agents.
	FateNoAgent
)

// AsksAgain says that an agent works for a message that sent the run back from an approval, which asks
// for its decision again after that.
func (v RunView) AsksAgain() bool {
	return !v.Stopping && v.Close == nil && asksAgain(v.Current(), v.Steps)
}

func asksAgain(now *StepState, steps []StepState) bool {
	return now != nil && now.Back != nil && now.Back.Status == StatusReplied && slices.ContainsFunc(steps, func(from StepState) bool {
		return from.Name == now.Back.From && from.Kind == ir.KindApproval && from.Times > 0
	})
}

// Fate is what becomes of the message that has number in the run.
func (v RunView) Fate(number int) Fate {
	now := v.Current()
	switch {
	case !v.Waits(number):
		return FateTaken
	case v.Close != nil || v.Stopping:
		return FateNoAgent
	case now != nil && now.TakesMessages:
		return FateTurnEnd
	case now != nil && number <= v.Discussed && !slices.Contains(v.MessagesTo, now.Name):
		return FateUnanswered
	case v.HistoryFull:
		return FateUsedUp
	case now.EndsOnMessage() && number > v.Discussed:
		return FateDiscussed
	case now != nil && now.MessagesTo != "" && number > v.Discussed:
		return FateStepEnd
	}
	return FateNextAgent
}

// Waits says that the message with number waits for an agent, or did when the run closed. So does
// one that s doesn't count, because s is older than the message or its run couldn't be replayed
// (TestAnAnswerWaitsForAReadThatHasTheMessage in internal/chat/thread).
func (s RunStatus) Waits(number int) bool {
	return number > s.Messages || slices.Contains(s.Waiting, number)
}

// queue holds a run's messages until an agent takes them.
type queue struct {
	queued   []QueuedMessage
	accepted int
	// discussed is the number of the last message that the run had when a message sent it back to an agent.
	// Those up to it don't do that again (TestAMessageClosesOneApproval).
	discussed int
	// pressed says that somebody interrupted the agent at work for a waiting message.
	pressed bool
}

// numbers are those of the waiting messages, in the order the run accepted them.
func (q queue) numbers() []int {
	var out []int
	for _, m := range q.queued {
		out = append(out, m.number)
	}
	return out
}

// owed says that a message waits that sent the run back and got no answer.
func (q queue) owed() bool {
	return slices.ContainsFunc(q.queued, func(m QueuedMessage) bool { return m.number <= q.discussed })
}

// undiscussed is the first waiting message that may still send the run back, or nil.
func (q queue) undiscussed() *QueuedMessage {
	i := slices.IndexFunc(q.queued, func(m QueuedMessage) bool { return m.number > q.discussed })
	if i < 0 {
		return nil
	}
	return &q.queued[i]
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
	if err := r.setInterruptHandler(ctx); err != nil {
		return err
	}
	return workflow.SetUpdateHandlerWithOptions(ctx, MessageUpdate,
		func(ctx workflow.Context, m Message) (MessageReceipt, error) {
			r.messages.accepted++
			queued := m.queued(ctx)
			queued.number = r.messages.accepted
			r.messages.queued = append(r.messages.queued, queued)
			r.changed(true)
			return MessageReceipt{Number: r.messages.accepted, Discussed: r.now.EndsOnMessage() || asksAgain(r.now, r.rows)}, nil
		},
		workflow.UpdateHandlerOptions{Validator: func(vctx workflow.Context, m Message) error {
			if err := checkMessage(vctx, m); err != nil {
				return err
			}
			if r.stopping() || r.ending {
				return rejection(ErrNoMoreMessages, "this can't take any more messages: it is stopping")
			}
			if r.messages.accepted >= MaxMessages {
				return rejection(ErrNoMoreMessages, "this can't take any more messages: it has accepted %d", MaxMessages)
			}
			if !r.messages.fits(m.queued(vctx)) {
				return rejection(ErrQueueFull, "too many messages wait for an agent: try again once one has taken them")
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
	starter, _ := sameAccount(r.in.Starter, s.User, s.Accounts, s.CheckedAccounts...)
	return allowed.Starter && starter ||
		slices.Contains(allowed.Users, s.User) ||
		slices.ContainsFunc(s.Groups, func(g string) bool { return slices.Contains(allowed.Groups, g) })
}

// takeMessages adds the waiting messages to an agent step's data, after those it has, and
// empties the queue. A canceled step starts no agent, so it leaves them.
func (r *runner) takeMessages(ctx workflow.Context, data map[string]any) map[string]any {
	if len(r.messages.queued) == 0 || ctx.Err() != nil {
		return data
	}
	out := map[string]any{}
	maps.Copy(out, data)
	earlier, _ := data[ir.MessagesKey].([]QueuedMessage)
	out[ir.MessagesKey] = slices.Concat(earlier, r.messages.queued)
	r.messages.queued = nil
	r.changed(true)
	return out
}

// returnMessages puts the messages in a failed agent's data back in the queue for the next agent, in
// the order they came. Agents of a fan-out can fail in another order
// (TestAMessageOutlivesTheItemThatHadIt).
func (r *runner) returnMessages(data map[string]any) {
	had, _ := data[ir.MessagesKey].([]QueuedMessage)
	r.messages.queued = slices.Concat(had, r.messages.queued)
	slices.SortFunc(r.messages.queued, func(a, b QueuedMessage) int { return a.number - b.number })
}
