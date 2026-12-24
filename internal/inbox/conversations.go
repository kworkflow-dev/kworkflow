package inbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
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
	ctx, ns, agent, key := r.Context(), r.PathValue("namespace"), r.PathValue("agent"), r.PathValue("key")
	k := engine.ConversationKey{Namespace: ns, Agent: agent, Key: conversationKey(person, via, key)}
	if len(validation.IsDNS1123Label(ns)) > 0 || len(validation.IsDNS1123Subdomain(agent)) > 0 {
		return k, errNoAgent
	}
	if len(key) > maxConversationKey {
		return k, httpx.Error(http.StatusBadRequest, fmt.Sprintf("the conversation's key is over %d bytes", maxConversationKey))
	}
	// JSON would store another key in the memo.
	if !utf8.ValidString(key) {
		return k, httpx.Error(http.StatusBadRequest, "the conversation's key must be valid UTF-8")
	}
	if err := b.checkNamespace(ctx, person, ns, errNoAgent); err != nil {
		return k, err
	}
	may := false
	if b.Conversations != nil {
		var err error
		if may, err = b.Conversations.Access.mayConverse(ctx, person, verb, ns, agent); err != nil {
			b.Logger.ErrorContext(ctx, "check conversation access", "user", person.User, "namespace", ns, "agent", agent, "error", err)
			return k, errUnavailable
		}
	}
	if !may {
		return k, httpx.Error(http.StatusForbidden, fmt.Sprintf("%s may not %s conversations with agent %s/%s", person.User, verb, ns, agent))
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.agent.namespace", ns),
		attribute.String("kworkflow.agent.name", agent), attribute.String("kworkflow.conversation", k.ID()))
	return k, nil
}

// converse sends a message from person to an agent, and answers with the message's turn.
func (b *Inbox) converse(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	req, err := readMessage(w, r)
	if err != nil {
		return err
	}
	msg := engine.Message{From: person.User, Via: via, Text: req.Text, System: engine.SystemInbox}
	// The conversation refuses these too, but only after the send has started it
	// (TestARefusedMessageStartsNoConversation).
	if strings.TrimSpace(msg.Text) == "" {
		return httpx.Error(http.StatusUnprocessableEntity, "the message is blank")
	}
	if messageTooBig(msg) {
		return errMessageTooBig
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
	after := 0
	if s := r.URL.Query().Get("after"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return httpx.Error(http.StatusBadRequest, "after must be a turn number")
		}
		after = n
	}
	k, err := b.conversation(r, person, via, verbRead)
	if err != nil {
		return err
	}
	ctx := r.Context()
	turns, err := engine.ReadConversation(ctx, b.Temporal, k, after)
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return httpx.Error(http.StatusNotFound, "no such conversation")
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "read conversation", "conversation", k.ID(), "error", err)
		return errUnavailable
	}
	out := ConversationDetail{Turns: turns}
	if out.Tasks, out.Truncated, err = b.tasksUnder(ctx, person, k.ID()); err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusOK, out)
	return nil
}
