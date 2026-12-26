package inbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/temporal"
	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	maxConversationKey = 256
	// conversationTimeout covers a whole request, its access reviews included. It is under the
	// Slack bridge's 30-second limit on a call to the inbox. A message and a read each wait for a
	// worker, and none may be running.
	conversationTimeout = 20 * time.Second
)

// Verbs of a grant on conversations in inboxGroup.
const (
	verbSend = "create"
	verbRead = "get"
)

var errNoAgent = httpx.Error(http.StatusNotFound, "no such agent")

var conversationReviews, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_inbox_conversation_reviews_total",
	metric.WithDescription("SubjectAccessReviews the inbox sent to check who may talk to an agent, by outcome."))

// Conversations is what the conversation routes need beyond the rest of the inbox.
type Conversations struct {
	Temporal engine.ConversationClient
	// Agents reads the kagent Agents that conversations name.
	Agents ctrlclient.Reader
	Access conversationAccess
}

// conversationAccess says whether a person may use verb on conversations with an agent.
type conversationAccess interface {
	mayConverse(ctx context.Context, person Identity, verb, namespace, agent string) (bool, error)
}

func (i *Impersonators) mayConverse(ctx context.Context, person Identity, verb, namespace, agent string) (bool, error) {
	return i.allowed(ctx, person, authorizationv1.ResourceAttributes{
		Namespace: namespace, Verb: verb, Group: inboxGroup, Resource: "conversations", Name: agent,
	}, conversationReviews)
}

// conversationKey scopes key to the inbox's caller, so nobody reaches a conversation by
// guessing its key (TestNobodyReachesAConversationByItsKey). Everyone a bridge acts for shares
// the bridge's keys, because the bridge knows who is in its thread.
func conversationKey(person Identity, via, key string) string {
	if via != "" {
		return fmt.Sprintf("%q", []string{"via", via, key})
	}
	return fmt.Sprintf("%q", []string{"user", person.User, key})
}

// within gives next's request d to finish.
func within(d time.Duration, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()
		next(w, r.WithContext(ctx))
	}
}

// conversation is the conversation r's path names, once person may use verb on it.
func (b *Inbox) conversation(r *http.Request, person Identity, via, verb string) (engine.ConversationKey, error) {
	key := r.PathValue("key")
	k := engine.ConversationKey{Namespace: r.PathValue("namespace"), Agent: r.PathValue("agent"), Key: conversationKey(person, via, key)}
	if len(key) > maxConversationKey {
		return k, httpx.Error(http.StatusBadRequest, fmt.Sprintf("the conversation's key is over %d bytes", maxConversationKey))
	}
	// JSON would store another key in the memo.
	if !utf8.ValidString(key) {
		return k, httpx.Error(http.StatusBadRequest, "the conversation's key must be valid UTF-8")
	}
	if err := b.checkConverse(r, person, verb); err != nil {
		return k, err
	}
	trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("kworkflow.conversation", k.ID()))
	return k, nil
}

// checkConverse refuses person unless they may use verb on conversations with the agent r's
// path names.
func (b *Inbox) checkConverse(r *http.Request, person Identity, verb string) error {
	ctx, ns, agent := r.Context(), r.PathValue("namespace"), r.PathValue("agent")
	if len(validation.IsDNS1123Label(ns)) > 0 || len(validation.IsDNS1123Subdomain(agent)) > 0 {
		return errNoAgent
	}
	if err := b.checkNamespace(ctx, person, ns, errNoAgent); err != nil {
		return err
	}
	may := false
	if b.Conversations != nil {
		var err error
		if may, err = b.Conversations.Access.mayConverse(ctx, person, verb, ns, agent); err != nil {
			b.Logger.ErrorContext(ctx, "check conversation access", "user", person.User, "namespace", ns, "agent", agent, "error", err)
			return errUnavailable
		}
	}
	if !may {
		return httpx.Error(http.StatusForbidden, fmt.Sprintf("%s may not %s conversations with agent %s/%s", person.User, verb, ns, agent))
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.agent.namespace", ns), attribute.String("kworkflow.agent.name", agent))
	return nil
}

// converse sends a message from person to an agent, and answers with the message's turn.
func (b *Inbox) converse(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	req, err := readMessage(w, r)
	if err != nil {
		return err
	}
	msg := engine.Message{From: person.User, Via: via, Text: req.Text, System: engine.SystemInbox, Context: req.Context, Place: req.Place}
	// The conversation refuses these too, but only after the send has started it
	// (TestARefusedMessageStartsNoConversation).
	if strings.TrimSpace(msg.Text) == "" {
		return httpx.Error(http.StatusUnprocessableEntity, "the message is blank")
	}
	if messageTooBig(msg) {
		return errMessageTooBig
	}
	if err := req.checkBridged(via); err != nil {
		return err
	}
	k, err := b.conversation(r, person, via, verbSend)
	if err != nil {
		return err
	}
	ctx := r.Context()
	exists, err := kagent.AgentExists(ctx, b.Conversations.Agents, k.Namespace, k.Agent)
	// The server's Role may not reach the namespace.
	if err == nil && !exists || apierrors.IsForbidden(err) {
		return errNoAgent
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "read agent", "namespace", k.Namespace, "agent", k.Agent, "error", err)
		return errUnavailable
	}
	memo := engine.ConversationMemo{Namespace: k.Namespace, Agent: k.Agent, Key: r.PathValue("key"), Via: via}
	if via == "" {
		memo.User = person.User
	}
	turn, err := engine.SendConversationMessage(ctx, b.Conversations.Temporal, engine.ConversationInput{ConversationKey: k}, memo, msg, updateID(Person(person, via), req.ID))
	if err != nil {
		if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
			switch app.Type() {
			case engine.ErrNoMoreMessages:
				// Unlike a run's limit, this one clears as turns finish.
				return httpx.Error(http.StatusTooManyRequests, app.Message())
			case engine.ErrIneligible, engine.ErrInvalidResponse:
				return classify(err)
			}
		}
		b.Logger.ErrorContext(ctx, "send conversation message", "conversation", k.ID(), "sender", person.User, "via", via, "error", err)
		return errUnavailable
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("kworkflow.turn", turn))
	b.Logger.InfoContext(ctx, "conversation message", "conversation", k.ID(), "turn", turn, "sender", person.User, "via", via)
	httpx.WriteJSON(w, http.StatusAccepted, map[string]int{"turn": turn})
	return nil
}

// ConversationDetail is a conversation as GET /v1/conversations/{namespace}/{agent}/{key}
// shows it. Tasks are the open ones GET /v1/tasks would list the caller, and Truncated says
// more matched than it lists.
type ConversationDetail struct {
	Turns     []engine.Turn `json:"turns"`
	Tasks     []TaskItem    `json:"tasks,omitempty"`
	Truncated bool          `json:"truncated,omitempty"`
}

// getConversation shows the turns after the one the after parameter names.
func (b *Inbox) getConversation(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	after, err := turnAfter(r)
	if err != nil {
		return err
	}
	k, err := b.conversation(r, person, via, verbRead)
	if err != nil {
		return err
	}
	ctx := r.Context()
	turns, err := b.readTurns(ctx, k, after)
	if err != nil {
		return err
	}
	out := ConversationDetail{Turns: turns}
	if out.Tasks, out.Truncated, err = b.tasksUnder(ctx, person, k.ID()); err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusOK, out)
	return nil
}

// turnAfter is the turn number in r's after parameter, or 0.
func turnAfter(r *http.Request) (int, error) {
	s := r.URL.Query().Get("after")
	if s == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, httpx.Error(http.StatusBadRequest, "after must be a turn number")
	}
	return n, nil
}

func (b *Inbox) readTurns(ctx context.Context, k engine.ConversationKey, after int) ([]engine.Turn, error) {
	turns, err := engine.ReadConversation(ctx, b.Temporal, k, after)
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return nil, httpx.Error(http.StatusNotFound, "no such conversation")
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "read conversation", "conversation", k.ID(), "error", err)
		return nil, errUnavailable
	}
	return turns, nil
}

// ConversationsListed is how long after its last turn finished an open conversation stays in
// GET /v1/conversations/{namespace}/{agent}.
const ConversationsListed = 24 * time.Hour

// maxConversationIDs is how many workflow IDs one visibility query names.
const maxConversationIDs = 50

// ConversationItem is one row in the conversations list. From sent the message of the last
// turn that started.
type ConversationItem struct {
	Key  string `json:"key"`
	From string `json:"from"`
}

// listConversations lists the caller's own open conversations with one agent that have a
// turn running or finished within ConversationsListed.
func (b *Inbox) listConversations(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	if err := b.checkConverse(r, person, verbRead); err != nil {
		return err
	}
	ctx, ns, agent := r.Context(), r.PathValue("namespace"), r.PathValue("agent")
	unavailable := func(err error) error {
		b.Logger.ErrorContext(ctx, "list conversations", "namespace", ns, "agent", agent, "error", err)
		return errUnavailable
	}
	turns, err := engine.Executions(ctx, b.Temporal, engine.RecentTurnsQuery(ns, agent, time.Now().Add(-ConversationsListed)))
	if err != nil {
		return unavailable(err)
	}
	recent := map[string]*workflowpb.WorkflowExecutionInfo{}
	for _, turn := range turns {
		id := engine.ConversationOfTurn(turn.Execution.WorkflowId)
		if last := recent[id]; last == nil || turn.StartTime.AsTime().After(last.StartTime.AsTime()) {
			recent[id] = turn
		}
	}
	items := []ConversationItem{}
	for some := range slices.Chunk(slices.Sorted(maps.Keys(recent)), maxConversationIDs) {
		open, err := engine.Executions(ctx, b.Temporal, engine.OpenConversationsQuery(some))
		if err != nil {
			return unavailable(err)
		}
		for _, exec := range open {
			var memo engine.ConversationMemo
			var turn engine.TurnMemo
			err := cmp.Or(b.memo(ctx, exec, engine.ConversationMemoField, &memo),
				b.memo(ctx, recent[exec.Execution.WorkflowId], engine.TurnMemoField, &turn))
			if ctx.Err() != nil {
				return unavailable(err)
			}
			if err != nil {
				b.Logger.WarnContext(ctx, "decode conversation", "conversation", exec.Execution.WorkflowId, "error", err)
				continue
			}
			// Only a key that reads this conversation for the caller is the caller's
			// (TestListConversationsShowsOnlyTheCallers).
			k := engine.ConversationKey{Namespace: ns, Agent: agent, Key: conversationKey(person, via, memo.Key)}
			if k.ID() == exec.Execution.WorkflowId {
				items = append(items, ConversationItem{Key: memo.Key, From: turn.From})
			}
		}
	}
	slices.SortFunc(items, func(a, b ConversationItem) int { return strings.Compare(a.Key, b.Key) })
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"conversations": items})
	return nil
}
