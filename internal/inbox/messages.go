package inbox

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	authorizationv1 "k8s.io/api/authorization/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

// impersonation says whether a caller may act as a user and groups.
type impersonation interface {
	mayImpersonate(ctx context.Context, caller Identity, user string, groups []string) (bool, error)
}

// Impersonators asks the API server whether the caller may impersonate people and
// peoplegroups in impersonationGroup by name. The API server's own impersonation checks only
// core users, groups, serviceaccounts and userextras, so the grant gives nothing in the
// cluster (TestServiceAccountTokensActOnlyForAPerson).
type Impersonators struct {
	Kube ctrlclient.Client
}

// impersonationGroup is an API group no CRD uses, so a rule on all of kworkflow.dev doesn't
// match it (TestImpersonatorsAskTheAuthorizerByName).
const impersonationGroup = "inbox.kworkflow.dev"

func (i Impersonators) mayImpersonate(ctx context.Context, caller Identity, user string, groups []string) (bool, error) {
	check := func(resource, name string) (bool, error) {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: caller.User, Groups: caller.Groups,
			ResourceAttributes: &authorizationv1.ResourceAttributes{Verb: "impersonate", Group: impersonationGroup, Resource: resource, Name: name},
		}}
		if err := i.Kube.Create(ctx, review); err != nil {
			return false, err
		}
		return review.Status.Allowed, nil
	}
	if ok, err := check("people", user); !ok || err != nil {
		return false, err
	}
	for _, g := range groups {
		if ok, err := check("peoplegroups", g); !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

// errNoMoreMessages answers a run that has taken all the messages it will take. It is 409,
// like a closed run, because a retry gets the same answer.
var errNoMoreMessages = httpx.Error(http.StatusConflict, "the run takes no more messages")

type messageRequest struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// actAs is the person the caller sends as: the caller, or the person the Impersonate-User
// and Impersonate-Group headers name when the caller may impersonate them. via names the
// caller when it acts for someone else.
func (b *Inbox) actAs(r *http.Request, caller Identity) (person Identity, via string, err error) {
	users, groups := r.Header.Values("Impersonate-User"), r.Header.Values("Impersonate-Group")
	if len(users) == 0 {
		if len(groups) > 0 {
			return Identity{}, "", httpx.Error(http.StatusBadRequest, "Impersonate-Group needs Impersonate-User")
		}
		if isServiceAccount(caller.User) {
			return Identity{}, "", errServiceAccount
		}
		return caller, "", nil
	}
	user := users[0]
	for _, name := range append([]string{user}, groups...) {
		if name == "" || strings.HasPrefix(name, "system:") {
			return Identity{}, "", httpx.Error(http.StatusForbidden, "can't act for an empty or system: name")
		}
	}
	if b.Impersonation == nil {
		return Identity{}, "", httpx.Error(http.StatusForbidden, "impersonation is not allowed")
	}
	ok, err := b.Impersonation.mayImpersonate(r.Context(), caller, user, groups)
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "check impersonation", "user", caller.User, "as", user, "error", err)
		return Identity{}, "", errUnavailable
	}
	if !ok {
		return Identity{}, "", httpx.Error(http.StatusForbidden, "not allowed to impersonate "+user)
	}
	return Identity{User: user, Groups: groups}, caller.User, nil
}

// sendMessage queues a message on an open run for its next agent step. The run decides
// from its own definition whether the sender may send, as TestSendMessage shows.
func (b *Inbox) sendMessage(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	path, ok := strings.CutSuffix(r.PathValue("id"), "/messages")
	if !ok {
		return httpx.Error(http.StatusNotFound, "not found")
	}
	var req messageRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		if _, tooBig := errors.AsType[*http.MaxBytesError](err); tooBig {
			return httpx.Error(http.StatusRequestEntityTooLarge, "the message is too long")
		}
		return httpx.Error(http.StatusBadRequest, "the body must be JSON with text")
	}
	msg := engine.Message{From: person.User, Via: via, Text: req.Text}
	if (engine.QueuedMessage{From: msg.From, Via: msg.Via, At: time.Now(), Text: msg.Text}).Size() > engine.MaxMessageSize {
		return httpx.Error(http.StatusRequestEntityTooLarge, "the message is over 4 KiB as JSON")
	}
	ns := r.PathValue("namespace")
	if b.Access != nil {
		readable, err := b.Access.readable(r.Context(), person)
		if err != nil {
			b.Logger.ErrorContext(r.Context(), "check namespace access", "user", person.User, "error", err)
			return errUnavailable
		}
		if !readable[ns] {
			return errNoRun
		}
	}
	runID := "run/" + ns + "/" + path
	d, err := b.Temporal.DescribeWorkflow(r.Context(), runID, "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone || err == nil && d.WorkflowType.Name != engine.RunWorkflowName {
		return errNoRun
	}
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "describe run", "run", runID, "error", err)
		return errUnavailable
	}
	if d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return httpx.Error(http.StatusConflict, "the run is closed")
	}
	value, err := b.Temporal.QueryWorkflow(r.Context(), runID, d.WorkflowExecution.RunID, engine.MaySendQuery,
		engine.Sender{User: person.User, Groups: person.Groups, Accounts: person.Accounts})
	var may bool
	if err == nil {
		err = value.Get(&may)
	}
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "ask the run who may send", "run", runID, "error", err)
		return errUnavailable
	}
	if !may {
		return httpx.Error(http.StatusForbidden, person.User+" may not send this run messages")
	}
	// The caller chooses the ID, so it is scoped to them. Without one, every send is a new
	// message.
	id := uuid.NewString()
	if req.ID != "" {
		id = ids.Short(cmp.Or(via, person.User) + "\x00" + person.User + "\x00" + req.ID)
	}
	handle, err := b.Temporal.UpdateWorkflow(r.Context(), client.UpdateWorkflowOptions{
		WorkflowID:   runID,
		RunID:        d.WorkflowExecution.RunID,
		UpdateID:     id,
		UpdateName:   engine.MessageUpdate,
		WaitForStage: client.WorkflowUpdateStageCompleted,
		Args:         []any{msg},
	})
	if err == nil {
		err = handle.Get(r.Context(), nil)
	}
	if _, limited := errors.AsType[*serviceerror.FailedPrecondition](err); limited {
		// Temporal's limit on a run's updates.
		return errNoMoreMessages
	}
	if err != nil {
		se := classify(err)
		if se.Status >= 500 {
			b.Logger.ErrorContext(r.Context(), "send message", "run", runID, "sender", person.User, "error", err)
		}
		return se
	}
	httpx.WriteJSON(w, http.StatusAccepted, map[string]string{"id": id})
	return nil
}
