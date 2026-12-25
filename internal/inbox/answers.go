package inbox

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// askTimeout bounds how long a message's receipt waits for the start of a turn.
const askTimeout = 10 * time.Second

// AskedMessage is what became of a message.
type AskedMessage struct {
	SentMessage
	// Held names the open approval for which the run didn't take a message that asked for an answer.
	// The same message with it as "approval", and without "answer", ends that approval.
	Held string `json:"held,omitempty"`
	// Turn is the agent's turn that answers the message, for GET .../messages. It is 0 when no
	// agent answers.
	Turn int `json:"turn,omitempty"`
}

// answeringAgent is the agent in run's conversation.agent, or "". Whoever may send the run a
// message may talk to it, without a grant on conversations (TestWhoMayTalkToARunsAgent). The name
// comes from the run's own definition.
func (b *Inbox) answeringAgent(ctx context.Context, run workflow.Execution) (string, error) {
	var status engine.RunStatus
	value, err := b.Temporal.QueryWorkflow(ctx, run.ID, run.RunID, engine.StatusQuery)
	if err == nil {
		err = value.Get(&status)
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "ask the run who answers in it", "run", run.ID, "error", err)
		return "", errUnavailable
	}
	return status.Agent, nil
}

// startTurn has the agent of k answer msg about run runID, and returns the number of its turn, or 0
// when the agent can't be asked.
func (b *Inbox) startTurn(ctx context.Context, k engine.ConversationKey, runID string, msg engine.Message, id string) int {
	turn, err := b.askAgent(ctx, k, runID, msg, id)
	if err != nil {
		b.Logger.WarnContext(ctx, "the run's agent can't answer a message", "run", runID, "agent", k.Agent, "error", err)
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.agent.name", k.Agent),
		attribute.String("kworkflow.conversation", k.ID()), attribute.Int("kworkflow.turn", turn))
	return turn
}

func (b *Inbox) askAgent(ctx context.Context, k engine.ConversationKey, runID string, msg engine.Message, id string) (int, error) {
	if b.Conversations == nil {
		return 0, errors.New("conversations are off")
	}
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()
	// A server that may not read the agent leaves it to the worker to find out.
	if exists, err := kagent.AgentExists(ctx, b.Conversations.Agents, k.Namespace, k.Agent); err == nil && !exists {
		return 0, errNoAgent
	}
	in := engine.ConversationInput{ConversationKey: k, Run: runID, TurnTimeout: engine.RunTurnTimeout, IdleTimeout: time.Hour}
	memo := engine.ConversationMemo{Namespace: k.Namespace, Agent: k.Agent, Key: runID}
	return engine.SendConversationMessage(ctx, b.Conversations.Temporal, in, memo, msg, id)
}

// runAnswers shows whoever may send the open run runID a message the turns of its agent.
func (b *Inbox) runAnswers(w http.ResponseWriter, r *http.Request, runID string, c Caller) error {
	after, err := turnAfter(r)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context(), engine.ReadTimeout)
	defer cancel()
	ns := r.PathValue("namespace")
	run, err := b.openRun(ctx, c, ns, runID, "read the messages here", time.Time{})
	if err != nil {
		return err
	}
	agent, err := b.answeringAgent(ctx, run)
	if err != nil {
		return err
	}
	turns, err := b.readTurns(ctx, engine.RunConversationKey(ns, agent, runID), after)
	if err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusOK, ConversationDetail{Turns: turns})
	return nil
}
