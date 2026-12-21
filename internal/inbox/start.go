package inbox

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

// MaxStartInput bounds a started run's input in the JSON encoding Temporal stores, where
// encoding/json writes each <, > and & as a 6-byte escape.
const MaxStartInput = 64 << 10

const maxStartBody = 1 << 20

var (
	errNoWorkflow   = httpx.Error(http.StatusNotFound, "no such workflow")
	errBodyTooBig   = httpx.Error(http.StatusRequestEntityTooLarge, "the body is over 1 MiB")
	errBadStart     = httpx.Error(http.StatusBadRequest, `the body must be one JSON object with an "input" object and an optional "id"`)
	errInputTooBig  = httpx.Error(http.StatusRequestEntityTooLarge, "the input is over 64 KiB as stored JSON, where each <, > and & counts 6 bytes")
	errStartRefused = httpx.Error(http.StatusForbidden, "not allowed to start this workflow")
)

type startRequest struct {
	Input map[string]any `json:"input"`
	ID    string         `json:"id"`
}

// startRun starts a run of a Workflow for person, who becomes its initiator in
// engine.SystemInbox. The Workflow's spec.allowedStarters decides who may, as
// TestStartRun shows.
func (b *Inbox) startRun(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxStartBody))
	if _, tooBig := errors.AsType[*http.MaxBytesError](err); tooBig {
		return errBodyTooBig
	}
	var req startRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err != nil || dec.Decode(&req) != nil || dec.Decode(&json.RawMessage{}) != io.EOF || req.Input == nil {
		return errBadStart
	}
	if encoded, _ := json.Marshal(req.Input); len(encoded) > MaxStartInput {
		return errInputTooBig
	}
	ns, name := r.PathValue("namespace"), r.PathValue("workflow")
	// A name with an escaped /, such as x%2Fstatus, names no Workflow, and TestStartRun shows it gets 404.
	if len(validation.IsDNS1123Label(ns)) > 0 || len(validation.IsDNS1123Subdomain(name)) > 0 {
		return errNoWorkflow
	}
	if b.Access != nil {
		readable, err := b.Access.readable(r.Context(), person)
		if err != nil {
			b.Logger.ErrorContext(r.Context(), "check namespace access", "user", person.User, "error", err)
			return errUnavailable
		}
		if !readable[ns] {
			return errNoWorkflow
		}
	}
	var wf v1alpha1.Workflow
	if err := b.Workflows.Get(r.Context(), ctrlclient.ObjectKey{Namespace: ns, Name: name}, &wf); err != nil {
		// The server's Role may not reach the namespace.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			return errNoWorkflow
		}
		b.Logger.ErrorContext(r.Context(), "read workflow", "namespace", ns, "workflow", name, "error", err)
		return errUnavailable
	}
	// Before the gate and the compile, whose answers say more about the Workflow.
	if wf.Spec.AllowedStarters == nil {
		return errStartRefused
	}
	// An agent's Workflow runs only at a version a person approved for a trigger.
	if _, gated := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]; gated {
		return httpx.Error(http.StatusConflict, "an agent applied this workflow, so only an approved trigger starts it")
	}
	def, err := compiler.Compile(&wf, b.SessionIdleBudget)
	if err != nil {
		return httpx.Error(http.StatusConflict, "the workflow doesn't compile: "+err.Error())
	}
	allowed := def.Starters
	if allowed == nil || !slices.Contains(allowed.Users, person.User) &&
		!slices.ContainsFunc(person.Groups, func(g string) bool { return slices.Contains(allowed.Groups, g) }) {
		return errStartRefused
	}
	// The caller chooses the ID, so it is scoped to them, as a message's is.
	suffix := uuid.NewString()
	if req.ID != "" {
		suffix = cmp.Or(via, person.User) + "\x00" + person.User + "\x00" + req.ID
	}
	id := engine.RunID(ns, name, "api"+ids.Short(suffix))
	_, err = b.Temporal.ExecuteWorkflow(r.Context(), client.StartWorkflowOptions{
		ID:                                       id,
		TaskQueue:                                engine.TaskQueue,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, engine.RunWorkflowName, engine.RunInput{
		Definition:      *def,
		Input:           req.Input,
		Initiator:       person.User,
		InitiatorSystem: engine.SystemInbox,
		Via:             via,
	})
	status := http.StatusCreated
	if _, dup := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); dup {
		status, err = http.StatusOK, nil
	}
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "start run", "run", id, "initiator", person.User, "via", via, "error", err)
		return errUnavailable
	}
	b.Logger.InfoContext(r.Context(), "run started", "run", id, "initiator", person.User, "via", via, "new", status == http.StatusCreated)
	httpx.WriteJSON(w, status, map[string]string{"id": id})
	return nil
}
