package inbox

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/sync/singleflight"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/utils/clock"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// impersonation says whether a caller may act as a user and groups.
type impersonation interface {
	mayImpersonate(ctx context.Context, caller Identity, user string, groups []string) (bool, error)
	mayReadAs(ctx context.Context, caller Identity, user string, groups []string) (bool, error)
	MayActForAccounts(ctx context.Context, caller Identity, system string) (bool, error)
}

// Impersonators asks the API server whether the caller may impersonate people and
// peoplegroups, or readers and readergroups, in inboxGroup by name, and whether a person may talk to an agent
// (Impersonators.mayConverse). The API server's own impersonation checks only core users,
// groups, serviceaccounts and userextras, so the grant gives nothing in the cluster
// (TestServiceAccountTokensActOnlyForAPerson). It keeps each answer, allow or deny,
// for impersonationTTL from when the review began, under the caller's user and groups. It
// keeps no failed review and no answer with an evaluation error
// (TestImpersonationChecksAreBounded, TestAKeptImpersonationAnswerExpires,
// TestImpersonationAnswersAreKeptPerCaller).
type Impersonators struct {
	Kube ctrlclient.Client

	once    sync.Once
	clock   cache.Clock
	answers *cache.LRUExpireCache
	// inflight merges concurrent checks of one key into one review
	// (TestImpersonationChecksAreBounded).
	inflight singleflight.Group
}

// inboxGroup is an API group no CRD uses, so a rule on all of kworkflow.dev doesn't
// match it (TestImpersonatorsAskTheAuthorizerByName, TestConversationsAskTheAuthorizerByName).
const inboxGroup = "inbox.kworkflow.dev"

const (
	impersonationTTL        = 10 * time.Second
	impersonationTimeout    = 10 * time.Second
	maxImpersonationAnswers = 4096
	maxImpersonatedGroups   = 32
	// maxImpersonatedName is about three times the longest ServiceAccount username, which is
	// 339 bytes. It is a quarter of a message's 4 KiB, which counts the sender.
	maxImpersonatedName = 1024
)

var impersonationReviews, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_inbox_impersonation_reviews_total",
	metric.WithDescription("SubjectAccessReviews the inbox sent to check impersonation, by outcome."))

// mayImpersonate says whether caller may act as user with groups.
func (i *Impersonators) mayImpersonate(ctx context.Context, caller Identity, user string, groups []string) (bool, error) {
	return i.mayName(ctx, caller, "people", user, "peoplegroups", groups)
}

// mayReadAs says whether caller may read as user with groups, such as a Slack channel's reader.
func (i *Impersonators) mayReadAs(ctx context.Context, caller Identity, user string, groups []string) (bool, error) {
	return i.mayName(ctx, caller, "readers", user, "readergroups", groups)
}

func (i *Impersonators) mayName(ctx context.Context, caller Identity, users, user, usersGroups string, groups []string) (bool, error) {
	check := func(resource, name string) (bool, error) {
		return i.allowed(ctx, caller, authorizationv1.ResourceAttributes{Verb: "impersonate", Group: inboxGroup, Resource: resource, Name: name}, impersonationReviews)
	}
	if ok, err := check(users, user); !ok || err != nil {
		return false, err
	}
	for _, g := range groups {
		if ok, err := check(usersGroups, g); !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

// allowed asks whether who may do what attrs says, and counts each review it sends in reviews.
func (i *Impersonators) allowed(ctx context.Context, who Identity, attrs authorizationv1.ResourceAttributes, reviews metric.Int64Counter) (bool, error) {
	i.once.Do(func() {
		if i.clock == nil {
			i.clock = clock.RealClock{}
		}
		i.answers = cache.NewLRUExpireCacheWithClock(maxImpersonationAnswers, i.clock)
	})
	// The key is a hash, so a kept answer holds no copy of the names (TestImpersonatedNamesAreBounded).
	sum := sha256.Sum256(fmt.Appendf(nil, "%q", append([]string{attrs.Verb, attrs.Namespace, attrs.Resource, attrs.Name, who.User}, who.Groups...)))
	key := string(sum[:])
	if v, ok := i.answers.Get(key); ok {
		return v.(bool), nil
	}
	// A caller that hung up starts no more reviews (TestImpersonationStopsWhenTheCallerHangsUp).
	if err := ctx.Err(); err != nil {
		return false, err
	}
	review := i.inflight.DoChan(key, func() (any, error) {
		if v, ok := i.answers.Get(key); ok {
			return v, nil
		}
		start := i.clock.Now()
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: who.User, Groups: who.Groups, ResourceAttributes: &attrs,
		}}
		// The review outlives a caller that hangs up, because other callers wait on it.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), impersonationTimeout)
		defer cancel()
		if err := i.Kube.Create(ctx, review); err != nil {
			reviews.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "error")))
			return false, err
		}
		allowed, outcome := review.Status.Allowed, "denied"
		if allowed {
			outcome = "allowed"
		}
		reviews.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
		// A deny with an evaluation error may be a webhook authorizer's timeout.
		if ttl := impersonationTTL - i.clock.Now().Sub(start); ttl > 0 && review.Status.EvaluationError == "" {
			i.answers.Add(key, allowed, ttl)
		}
		return allowed, nil
	})
	select {
	case r := <-review:
		return r.Val.(bool), r.Err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// errNoMoreMessages answers a run that has taken all the messages it will take. It is 409,
// like a closed run, because a retry gets the same answer.
var errNoMoreMessages = httpx.Error(http.StatusConflict, "this can't take any more messages")

var errRunOver = httpx.Error(http.StatusConflict, "this is already over")

type messageRequest struct {
	ID   string `json:"id"`
	Text string `json:"text"`
	// Context is for the agent that answers the message, so a run without one ignores it.
	Context *engine.MessageContext `json:"context"`
	// Place is the chat thread that the message came from, which hears when the agent's turn changes.
	Place *engine.ChatPlace `json:"place"`
	// Answer asks the agent in the run's conversation.agent to answer the message, unless it goes to the agent
	// that an open approval is discussed with. A run without conversation.agent takes the message as any other.
	Answer bool `json:"answer"`
}

// actAs is the person the caller sends as: the caller, or the person the caller may act for.
// That is the person whose record lists the account in AccountHeader, with the record's name,
// groups and accounts. When no record lists it, or the caller sends none, it is the person the
// Impersonate-User and Impersonate-Group headers name. A caller with the grant for readers alone
// names somebody only on a GET or a HEAD without an account (TestAReaderOnlyReads). via names the
// caller when it acts for someone else.
func (b *Inbox) actAs(r *http.Request, caller Identity) (person Identity, via string, err error) {
	account, name := r.Header.Get(AccountHeader), r.Header.Get("Impersonate-User")
	if account != "" {
		person, found, err := b.byAccount(r.Context(), caller, account, name)
		switch {
		case err != nil || found:
			return person, caller.User, err
		case name == "":
			return Identity{}, "", errNoRecord
		}
	}
	users, groups := r.Header.Values("Impersonate-User"), r.Header.Values("Impersonate-Group")
	if len(users) == 0 {
		if len(groups) > 0 {
			return Identity{}, "", httpx.Error(http.StatusBadRequest, "Impersonate-Group needs Impersonate-User")
		}
		if isServiceAccount(caller.User) {
			return Identity{}, "", errServiceAccount
		}
		caller.source = cmp.Or(caller.source, SourceSignIn)
		return caller, "", nil
	}
	user := users[0]
	groups = slices.Compact(slices.Sorted(slices.Values(groups)))
	if len(groups) > maxImpersonatedGroups {
		return Identity{}, "", httpx.Error(http.StatusBadRequest, fmt.Sprintf("at most %d distinct Impersonate-Group headers", maxImpersonatedGroups))
	}
	for _, name := range append([]string{user}, groups...) {
		if len(name) > maxImpersonatedName {
			return Identity{}, "", httpx.Error(http.StatusBadRequest, fmt.Sprintf("an Impersonate-User or Impersonate-Group name is over %d bytes", maxImpersonatedName))
		}
		if name == "" || people.Reserved(name) {
			return Identity{}, "", httpx.Error(http.StatusForbidden, "can't act for an empty name or one that starts with system:, kworkflow: or machine:")
		}
	}
	if b.Impersonation == nil {
		return Identity{}, "", httpx.Error(http.StatusForbidden, "impersonation is not allowed")
	}
	var ok bool
	source := SourceReader
	if reads := r.Method == http.MethodGet || r.Method == http.MethodHead; reads && account == "" {
		ok, err = b.Impersonation.mayReadAs(r.Context(), caller, user, groups)
	}
	if !ok && err == nil {
		source = SourceBridge
		ok, err = b.Impersonation.mayImpersonate(r.Context(), caller, user, groups)
	}
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "check impersonation", "user", caller.User, "as", user, "error", err)
		return Identity{}, "", errUnavailable
	}
	if !ok {
		return Identity{}, "", httpx.Error(http.StatusForbidden, "not allowed to impersonate "+user)
	}
	if err := b.Admit(r.Context(), user); err != nil {
		return Identity{}, "", err
	}
	person = Identity{User: user, Groups: groups, source: source}
	// byAccount checked that the caller may act for the accounts of this system (TestAnAccountNeedsTheGrant).
	if system, id, ok := strings.Cut(account, ":"); ok {
		person.Accounts, person.chats = map[string]string{system: id}, []string{system + ":" + id}
	}
	return person, caller.User, nil
}

func readMessage(w http.ResponseWriter, r *http.Request) (messageRequest, error) {
	var req messageRequest
	body, err := httpx.ReadBody(w, r, 64<<10, errMessageTooBig)
	if err != nil {
		return req, err
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return req, httpx.Error(http.StatusBadRequest, "the body must be JSON with text")
	}
	return req, nil
}

var errMessageTooBig = httpx.Error(http.StatusRequestEntityTooLarge, "the message is over 4 KiB as JSON")

// checkBridged refuses a context or a place that no bridge sent or that is malformed.
func (r messageRequest) checkBridged(via string) error {
	if (r.Context != nil || r.Place != nil) && via == "" {
		return httpx.Error(http.StatusForbidden, "only a bridge may send a message's context or place")
	}
	if r.Context != nil {
		if err := r.Context.Check(); err != nil {
			return httpx.Error(http.StatusUnprocessableEntity, err.Error())
		}
	}
	if r.Place != nil {
		if err := r.Place.Check(); err != nil {
			return httpx.Error(http.StatusUnprocessableEntity, err.Error())
		}
	}
	return nil
}

func messageTooBig(m engine.Message) bool {
	return engine.QueuedMessage{From: m.From, Via: m.Via, At: time.Now(), Text: m.Text}.Size() > engine.MaxMessageSize
}

// updateID is the Temporal update ID of a message c sends with key. A retry with the same
// key gets the same ID. Without a key, every message gets its own.
func updateID(c Caller, key string) string {
	if key == "" {
		return uuid.NewString()
	}
	return ids.Short(c.scope(key))
}

const (
	messagesSuffix  = "/messages"
	cancelSuffix    = "/cancel"
	interruptSuffix = "/interrupt"
)

// runOf is the namespace and the ID of the run in the path of a request to act on it.
func runOf(r *http.Request, action string) (ns, run string) {
	ns = r.PathValue("namespace")
	return ns, "run/" + ns + "/" + strings.TrimSuffix(r.PathValue("id"), action)
}

// actOnRun sends an open run a message, interrupts its agent or cancels it. A run's ID has slashes, so
// the route takes the action from the path's end.
func (b *Inbox) actOnRun() http.HandlerFunc {
	message, cancel, interrupt := b.actingFor("message", b.sendMessage), b.actingFor("cancel", b.cancelRun), b.actingFor("interrupt", b.interruptRun)
	neither := b.actingFor("none", func(http.ResponseWriter, *http.Request, Identity, string) error {
		return httpx.Error(http.StatusNotFound, "not found")
	})
	return func(w http.ResponseWriter, r *http.Request) {
		switch id := r.PathValue("id"); {
		case strings.HasSuffix(id, messagesSuffix):
			message(w, r)
		case strings.HasSuffix(id, cancelSuffix):
			cancel(w, r)
		case strings.HasSuffix(id, interruptSuffix):
			interrupt(w, r)
		default:
			neither(w, r)
		}
	}
}

// sendMessage queues a message from person on an open run.
func (b *Inbox) sendMessage(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	req, err := readMessage(w, r)
	if err != nil {
		return err
	}
	if err := req.checkBridged(via); err != nil {
		return err
	}
	ctx, c := r.Context(), Person(person, via)
	ns, runID := runOf(r, messagesSuffix)
	run, msg, err := b.admit(ctx, c, ns, runID, req.Text, time.Time{})
	if err != nil {
		return err
	}
	agent := ""
	if req.Answer {
		if agent, err = b.answeringAgent(ctx, run); err != nil {
			return err
		}
	}
	key := updateID(c, req.ID)
	sent, err := b.send(ctx, c, run, msg, key)
	if err != nil {
		return err
	}
	out := AskedMessage{SentMessage: sent}
	if agent != "" && !sent.Discussed {
		msg.System, msg.Context, msg.Place = engine.SystemInbox, req.Context, req.Place
		out.Turn = b.startTurn(ctx, engine.RunConversationKey(ns, agent, runID), runID, msg, key)
	}
	httpx.WriteJSON(w, http.StatusAccepted, out)
	return nil
}

// SentMessage is a message a run accepted.
type SentMessage struct {
	ID string `json:"id"`
	engine.MessageReceipt
}

// openRun finds the open run runID in namespace ns and refuses a c who may not steer it. The run
// decides from its own definition who may, as TestSendMessage and TestCancelRun show. It answers a
// run that started before since as a run that doesn't exist, as testRunTools in
// internal/authoring shows. may is what c wants to do. A refusal names the run too, when there is one.
func (b *Inbox) openRun(ctx context.Context, c Caller, ns, runID, may string, since time.Time) (workflow.Execution, error) {
	if err := b.checkNamespace(ctx, c.person, ns, errNoRun); err != nil {
		return workflow.Execution{}, err
	}
	d, err := b.Temporal.DescribeWorkflow(ctx, runID, "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone || err == nil && (d.WorkflowType.Name != engine.RunWorkflowName || d.WorkflowStartTime.Before(since)) {
		return workflow.Execution{}, errNoRun
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "describe run", "run", runID, "error", err)
		return workflow.Execution{}, errUnavailable
	}
	if d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return d.WorkflowExecution, errRunOver
	}
	value, err := b.Temporal.QueryWorkflow(ctx, runID, d.WorkflowExecution.RunID, engine.MaySendQuery, c.sender())
	var allowed bool
	if err == nil {
		err = value.Get(&allowed)
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "ask the run who may steer it", "run", runID, "error", err)
		return d.WorkflowExecution, errUnavailable
	}
	if !allowed {
		return d.WorkflowExecution, httpx.Error(http.StatusForbidden, c.name()+" may not "+may)
	}
	return d.WorkflowExecution, nil
}

// SendMessage queues text from c on the open run runID in namespace ns for its next agent
// step, when openRun lets c. With a key, a retry with the same key sends nothing new. Without
// one, every send is a new message.
func (b *Inbox) SendMessage(ctx context.Context, c Caller, ns, runID, text, key string, since time.Time) (SentMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	run, msg, err := b.admit(ctx, c, ns, runID, text, since)
	if err != nil {
		return SentMessage{}, err
	}
	return b.send(ctx, c, run, msg, updateID(c, key))
}

// admit is text as a message from c, and the open run that c may send it to.
func (b *Inbox) admit(ctx context.Context, c Caller, ns, runID, text string, since time.Time) (workflow.Execution, engine.Message, error) {
	msg := engine.Message{From: c.name(), Via: c.via, Text: text}
	if messageTooBig(msg) {
		return workflow.Execution{}, msg, errMessageTooBig
	}
	run, err := b.openRun(ctx, c, ns, runID, "send messages here", since)
	if err != nil {
		b.refused(ctx, "message refused", c, err, "run", runID)
	}
	return run, msg, err
}

// send puts msg in run's queue.
func (b *Inbox) send(ctx context.Context, c Caller, run workflow.Execution, msg engine.Message, id string) (SentMessage, error) {
	handle, err := b.Temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   run.ID,
		RunID:        run.RunID,
		UpdateID:     id,
		UpdateName:   engine.MessageUpdate,
		WaitForStage: client.WorkflowUpdateStageCompleted,
		Args:         []any{msg},
	})
	sent := SentMessage{ID: id}
	if err == nil {
		err = handle.Get(ctx, &sent.MessageReceipt)
	}
	if _, limited := errors.AsType[*serviceerror.FailedPrecondition](err); limited {
		// Temporal's limit on a run's updates.
		return SentMessage{}, errNoMoreMessages
	}
	if err != nil {
		se := classify(err)
		if se.Status >= 500 {
			b.Logger.ErrorContext(ctx, "send message", "run", run.ID, "sender", c.name(), "error", err)
		}
		return SentMessage{}, se
	}
	return sent, nil
}
