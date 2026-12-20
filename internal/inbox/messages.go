package inbox

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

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

// Impersonators asks the API server, as Kubernetes does for its own Impersonate-User and
// Impersonate-Group headers: the caller needs the verb impersonate on users, and on groups,
// by name.
type Impersonators struct {
	Kube ctrlclient.Client
}

func (i Impersonators) mayImpersonate(ctx context.Context, caller Identity, user string, groups []string) (bool, error) {
	check := func(resource, name string) (bool, error) {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: caller.User, Groups: caller.Groups,
			ResourceAttributes: &authorizationv1.ResourceAttributes{Verb: "impersonate", Resource: resource, Name: name},
		}}
		if err := i.Kube.Create(ctx, review); err != nil {
			return false, err
		}
		return review.Status.Allowed, nil
	}
	if ok, err := check("users", user); !ok || err != nil {
		return false, err
	}
	for _, g := range groups {
		if ok, err := check("groups", g); !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

type messageRequest struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// actAs is the person the caller sends as: the caller, or the person the Impersonate-User
// and Impersonate-Group headers name when the caller may impersonate them. via names the
// caller when it acts for someone else.
func (b *Inbox) actAs(r *http.Request, caller Identity) (person Identity, via string, err error) {
	user, groups := r.Header.Get("Impersonate-User"), r.Header.Values("Impersonate-Group")
	if user == "" {
		if len(groups) > 0 {
			return Identity{}, "", httpx.Error(http.StatusBadRequest, "Impersonate-Group needs Impersonate-User")
		}
		return caller, "", nil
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
func (b *Inbox) sendMessage(w http.ResponseWriter, r *http.Request, caller Identity) error {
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
	if len(req.Text) > engine.MaxMessageText {
		return httpx.Error(http.StatusRequestEntityTooLarge, "the text is longer than 4 KiB")
	}
	person, via, err := b.actAs(r, caller)
	if err != nil {
		return err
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
	// The caller chooses the ID, so it is scoped to them. Without one, the same text from
	// the same person is one message.
	id := ids.Short(caller.User + "\x00" + person.User + "\x00" + cmp.Or(req.ID, "text\x00"+req.Text))
	handle, err := b.Temporal.UpdateWorkflow(r.Context(), client.UpdateWorkflowOptions{
		WorkflowID:   runID,
		RunID:        d.WorkflowExecution.RunID,
		UpdateID:     id,
		UpdateName:   engine.MessageUpdate,
		WaitForStage: client.WorkflowUpdateStageCompleted,
		Args:         []any{engine.Message{From: person.User, Groups: person.Groups, Accounts: person.Accounts, Via: via, Text: req.Text}},
	})
	if err == nil {
		err = handle.Get(r.Context(), nil)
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
