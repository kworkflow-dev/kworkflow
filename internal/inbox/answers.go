package inbox

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// askTimeout bounds the start of a turn, so a run's receipt never waits long for its agent.
const askTimeout = 10 * time.Second

// AskedMessage is what became of a message that asked for an answer.
type AskedMessage struct {
	SentMessage
	// Held says that the run didn't take the message, because it would have closed an open
	// approval. The same message without answer closes it.
	Held bool `json:"held,omitempty"`
	// Turn is the agent's turn that answers the message, for GET .../messages. It is 0 when no
	// agent answers.
	Turn int `json:"turn,omitempty"`
}

// answeringAgent finds the open run runID and the agent in its conversation.agent. Whoever may send
// the run a message may talk to that agent, without a grant on conversations
// (TestWhoMayTalkToARunsAgent). The name comes from the run's own definition.
func (b *Inbox) answeringAgent(ctx context.Context, c Caller, ns, runID, may string) (run workflow.Execution, agent string, err error) {
	if run, err = b.openRun(ctx, c, ns, runID, may, time.Time{}); err != nil {
		return run, "", err
	}
	var status engine.RunStatus
	value, err := b.Temporal.QueryWorkflow(ctx, run.ID, run.RunID, engine.StatusQuery)
	if err == nil {
		err = value.Get(&status)
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "ask the run who answers in it", "run", runID, "error", err)
		return run, "", errUnavailable
	}
	return run, status.Agent, nil
}

// askRun sends the open run runID a message from c and has the run's agent answer it. A message
// that would close an open approval goes only to the agent. When the agent can't be asked, the run
// has the message all the same.
func (b *Inbox) askRun(w http.ResponseWriter, r *http.Request, runID string, c Caller, req messageRequest) error {
	ctx, ns := r.Context(), r.PathValue("namespace")
	msg := engine.Message{From: c.name(), Via: c.via, Text: req.Text}
	if messageTooBig(msg) {
		return errMessageTooBig
	}
	if err := checkContext(req.Context, c.via); err != nil {
		return err
	}
	run, agent, err := b.answeringAgent(ctx, c, ns, runID, "send messages here")
	if err != nil {
		return err
	}
	msg.KeepApproval = agent != ""
	id := updateID(c, req.ID)
	out := AskedMessage{SentMessage: SentMessage{ID: id}}
	sent, err := b.send(ctx, c, run, msg, id)
	switch {
	case err == nil:
		out.SentMessage = sent
	case errors.Is(err, errApprovalOpen):
		out.Held = true
	default:
		return err
	}
	if agent != "" && strings.TrimSpace(req.Text) != "" {
		msg.KeepApproval, msg.Held, msg.System, msg.Context = false, out.Held, engine.SystemInbox, req.Context
		k := engine.RunConversationKey(ns, agent, runID)
		if out.Turn, err = b.startTurn(ctx, k, runID, msg, id); err != nil {
			b.Logger.WarnContext(ctx, "the run's agent can't answer a message", "run", runID, "agent", agent, "error", err)
		}
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.agent.name", agent),
			attribute.String("kworkflow.conversation", k.ID()), attribute.Int("kworkflow.turn", out.Turn))
	}
	httpx.WriteJSON(w, http.StatusAccepted, out)
	return nil
}

func (b *Inbox) startTurn(ctx context.Context, k engine.ConversationKey, runID string, msg engine.Message, id string) (int, error) {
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
	_, agent, err := b.answeringAgent(ctx, c, ns, runID, "read the messages here")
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
