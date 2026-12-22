package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// ConversationWorkflowName is the workflow type of a conversation with an agent.
const ConversationWorkflowName = "Conversation_v1"

// TurnsQuery returns a conversation's turns after the turn number it is given.
const TurnsQuery = "turns"

// Defaults and limits of a conversation. docs/runtime.md derives them.
const (
	DefaultTurnTimeout = time.Hour
	DefaultIdleTimeout = ir.DefaultSessionIdleBudget
	// MaxWaiting is how many messages may wait for their turn.
	MaxWaiting = 200
	// DefaultTurnsPerRun is how many turns a conversation runs before it continues as new.
	DefaultTurnsPerRun = 100
	// conversationTail is how many finished turns a conversation carries into its next run.
	conversationTail = 10
)

// ConversationKey names one conversation: an agent in a namespace, and the caller's key,
// such as a chat thread.
type ConversationKey struct {
	Namespace string
	Agent     string
	Key       string
}

// ID is the conversation's workflow ID. The key is hashed, so any key makes a safe ID.
func (k ConversationKey) ID() string {
	return fmt.Sprintf("conv/%s/%s/%s", k.Namespace, k.Agent, ids.Short(k.Key))
}

// ConversationInput starts a conversation. Continue-as-new carries the session and the turns
// in it to the next run.
type ConversationInput struct {
	ConversationKey
	// TurnTimeout bounds each turn, a person's tool approval included. Zero means
	// DefaultTurnTimeout.
	TurnTimeout time.Duration `json:",omitempty"`
	// IdleTimeout ends the conversation when no turn runs or waits for this long. Zero means
	// DefaultIdleTimeout.
	IdleTimeout time.Duration `json:",omitempty"`
	ContextID   string        `json:",omitempty"`
	Tenant      bool          `json:",omitempty"`
	// TurnsPerRun is how many turns each run of the conversation runs before it continues as
	// new. It is in the input, so a new default doesn't change how an open conversation
	// replays (TestReplayRecordedHistories replays one recorded with 2). Zero means
	// DefaultTurnsPerRun.
	TurnsPerRun int `json:",omitempty"`
	// Turns are the waiting turns and the last finished ones.
	Turns []Turn `json:",omitempty"`
	// Started is how many turns the conversation has numbered.
	Started int `json:",omitempty"`
}

// TurnState is where a turn is.
type TurnState string

const (
	TurnWaiting TurnState = "waiting"
	TurnWorking TurnState = "working"
	TurnDone    TurnState = "done"
	TurnFailed  TurnState = "failed"
)

// Turn is one message to the agent and its reply.
type Turn struct {
	N     int       `json:"n"`
	From  string    `json:"from"`
	Via   string    `json:"via,omitempty"`
	At    time.Time `json:"at"`
	Text  string    `json:"text"`
	State TurnState `json:"state"`
	Reply string    `json:"reply,omitempty"`
	// Error is why a failed turn failed.
	Error string `json:"error,omitempty"`
	// NewSession says the turn opened a new session because the conversation's session was
	// gone, so the agent no longer has the earlier turns.
	NewSession bool `json:"newSession,omitempty"`
}

type conversation struct {
	ConversationInput
	// firstRun keeps child IDs unique across conversations that reuse a key after one ends
	// (TestAConversationOnTheDevServer).
	firstRun string
}

// Conversation runs a person's messages to one agent as turns, one at a time, each in the
// session of the turn before it.
func Conversation(ctx workflow.Context, in ConversationInput) error {
	c := &conversation{ConversationInput: in, firstRun: workflow.GetInfo(ctx).FirstRunID}
	if err := workflow.SetQueryHandler(ctx, TurnsQuery, c.after); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, MessageUpdate, c.accept,
		workflow.UpdateHandlerOptions{Validator: c.validate}); err != nil {
		return err
	}
	for ran := 0; ; ran++ {
		if ran >= cmp.Or(c.TurnsPerRun, DefaultTurnsPerRun) || workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, ConversationWorkflowName, c.carry())
		}
		if c.next() < 0 && !c.await(ctx) {
			return ctx.Err()
		}
		if err := c.run(ctx, c.next()); err != nil {
			return err
		}
	}
}

// await waits for a message, and reports false when the idle timeout or a cancellation came
// first.
func (c *conversation) await(ctx workflow.Context) bool {
	tctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	_, _ = workflow.AwaitWithTimeout(tctx, cmp.Or(c.IdleTimeout, DefaultIdleTimeout), func() bool { return c.next() >= 0 })
	return c.next() >= 0
}

func (c *conversation) validate(ctx workflow.Context, m Message) error {
	if err := checkMessage(ctx, m); err != nil {
		return err
	}
	// AgentStep would send a blank prompt.
	if strings.TrimSpace(m.Text) == "" {
		return rejection(ErrInvalidResponse, "the message is blank")
	}
	if c.waiting() >= MaxWaiting {
		return rejection(ErrNoMoreMessages, "the conversation has %d messages waiting", MaxWaiting)
	}
	return nil
}

func (c *conversation) accept(ctx workflow.Context, m Message) (int, error) {
	c.Started++
	c.Turns = append(c.Turns, Turn{N: c.Started, From: m.From, Via: m.Via, At: workflow.Now(ctx), Text: m.Text, State: TurnWaiting})
	return c.Started, nil
}

// next is the index of the first waiting turn, or -1.
func (c *conversation) next() int {
	return slices.IndexFunc(c.Turns, func(t Turn) bool { return t.State == TurnWaiting })
}

func (c *conversation) waiting() int {
	n := 0
	for _, t := range c.Turns {
		if t.State == TurnWaiting {
			n++
		}
	}
	return n
}

// run runs turn i through AgentStep. A failed turn keeps the session, so the next turn tries
// it again.
func (c *conversation) run(ctx workflow.Context, i int) error {
	c.Turns[i].State = TurnWorking
	t := c.Turns[i]
	data := map[string]any{"from": t.From}
	if t.Via != "" {
		data["via"] = t.Via
	}
	input := AgentStepInput{
		Namespace:       c.Namespace,
		Workflow:        c.Agent,
		Step:            fmt.Sprintf("turn-%d", t.N),
		Agent:           c.Agent,
		Message:         t.Text,
		Data:            data,
		Policy:          &ir.Policy{Users: []string{t.From}},
		Initiator:       t.From,
		InitiatorSystem: SystemInbox,
		Timeout:         cmp.Or(c.TurnTimeout, DefaultTurnTimeout),
		ContextID:       c.ContextID,
		Tenant:          c.Tenant,
	}
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:          c.turnID(t.N),
		ParentClosePolicy:   enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		WaitForCancellation: true,
	})
	var res AgentStepResult
	err := workflow.ExecuteChildWorkflow(cctx, AgentStepWorkflowName, input).Get(ctx, &res)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// An update may have grown c.Turns during the turn, so write through the index
	// (TestAMessageDuringATurnWaitsForTheNextTurn).
	done := &c.Turns[i]
	if err != nil {
		done.State, done.Error = TurnFailed, failureText(err)
		workflow.GetLogger(ctx).Warn("conversation turn failed", "turn", t.N, "error", err)
		return nil
	}
	done.State, done.Reply = TurnDone, res.Text
	done.NewSession = c.ContextID != "" && res.ContextID != c.ContextID
	c.ContextID, c.Tenant = res.ContextID, res.Tenant
	return nil
}

func (c *conversation) turnID(n int) string {
	return fmt.Sprintf("%s/%s/t%d", c.ID(), c.firstRun, n)
}

func failureText(err error) string {
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		return app.Type() + ": " + app.Message()
	}
	return err.Error()
}

// after returns the turns numbered after n, up to maxValueBytes of them, and at least one.
func (c *conversation) after(n int) ([]Turn, error) {
	out := []Turn{}
	size := 0
	for _, t := range c.Turns {
		if t.N <= n {
			continue
		}
		size += encodedSize(t)
		if len(out) > 0 && size > maxValueBytes {
			break
		}
		out = append(out, t)
	}
	return out, nil
}

// carry is the next run's input: the waiting turns and the last finished ones, as many as
// fit in maxValueBytes. Turns run in order, so the finished ones come first, and carry runs
// between turns, so none is working.
func (c *conversation) carry() ConversationInput {
	next := c.ConversationInput
	first := len(c.Turns) - c.waiting()
	next.Turns = c.Turns[max(0, first-conversationTail):]
	for encodedSize(next) > maxValueBytes && next.Turns[0].State != TurnWaiting {
		next.Turns = next.Turns[1:]
	}
	return next
}

// SendConversationMessage sends m to the conversation in.ConversationKey names, and starts
// it with in when it isn't running. It returns the message's turn number. A retry with the
// same id sends nothing new while the conversation runs.
func SendConversationMessage(ctx context.Context, c client.Client, in ConversationInput, m Message, id string) (int, error) {
	in.TurnsPerRun = cmp.Or(in.TurnsPerRun, DefaultTurnsPerRun)
	start := c.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
		ID:                       in.ID(),
		TaskQueue:                TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, ConversationWorkflowName, in)
	h, err := c.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: start,
		UpdateOptions: client.UpdateWorkflowOptions{
			WorkflowID:   in.ID(),
			UpdateID:     id,
			UpdateName:   MessageUpdate,
			WaitForStage: client.WorkflowUpdateStageCompleted,
			Args:         []any{m},
		},
	})
	if err != nil {
		return 0, err
	}
	var turn int
	err = h.Get(ctx, &turn)
	return turn, err
}

// ReadConversation returns k's turns numbered after `after`, and the open human tasks in
// it, whoever they are assigned to.
func ReadConversation(ctx context.Context, c RunClient, k ConversationKey, after int) ([]Turn, []OpenTask, error) {
	v, err := c.QueryWorkflow(ctx, k.ID(), "", TurnsQuery, after)
	if err != nil {
		return nil, nil, err
	}
	var turns []Turn
	if err := v.Get(&turns); err != nil {
		return nil, nil, err
	}
	tasks, err := OpenTasks(ctx, c, k.ID())
	return turns, tasks, err
}
