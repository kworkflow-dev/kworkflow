package inbox

import (
	"bytes"
	"context"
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
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// MaxStartInput bounds a started run's input in the JSON encoding Temporal stores, where
// encoding/json writes each <, > and & as a 6-byte escape.
const MaxStartInput = 64 << 10

const maxStartBody = 1 << 20

// RunIDPrefix starts the last part of the ID of every run StartRun starts. A trigger's runs
// use hex digests and "sched", so none starts with it (testRunTools).
const RunIDPrefix = "api"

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
// engine.SystemInbox.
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
	id, created, err := b.StartRun(r.Context(), Person(person, via), Start{
		Namespace: r.PathValue("namespace"), Workflow: r.PathValue("workflow"), Input: req.Input, Key: req.ID})
	if err != nil {
		return err
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	httpx.WriteJSON(w, status, map[string]string{"id": id})
	return nil
}

// Start is a run to start.
type Start struct {
	Namespace, Workflow string
	Input               map[string]any
	// Key, when set, names the run, so a retry with it starts no second one.
	Key string
}

// StartRun starts s for c, who becomes the run's initiator. The Workflow's spec.allowedStarters
// decides who may, as TestStartRun shows. A retry with the same key returns the same run and
// created false, until Temporal's retention removes the closed run. A retry after that starts a new
// one. An agent's key starts a new run once the Workflow is deleted and created again, as
// TestStartRun shows.
func (b *Inbox) StartRun(ctx context.Context, c Caller, s Start) (id string, created bool, err error) {
	if encoded, _ := json.Marshal(s.Input); len(encoded) > MaxStartInput {
		return "", false, errInputTooBig
	}
	// An agent can't tell a missing Workflow from one that doesn't name it (TestStartRun).
	noWorkflow := errNoWorkflow
	if c.agent != "" {
		noWorkflow = errStartRefused
	}
	// A name with an escaped /, such as x%2Fstatus, names no Workflow, and TestStartRun shows it gets 404.
	if len(validation.IsDNS1123Label(s.Namespace)) > 0 || len(validation.IsDNS1123Subdomain(s.Workflow)) > 0 {
		return "", false, noWorkflow
	}
	if err := b.checkNamespace(ctx, c.person, s.Namespace, noWorkflow); err != nil {
		return "", false, err
	}
	var wf v1alpha1.Workflow
	if err := b.Workflows.Get(ctx, ctrlclient.ObjectKey{Namespace: s.Namespace, Name: s.Workflow}, &wf); err != nil {
		// The server's Role may not reach the namespace.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			return "", false, noWorkflow
		}
		b.Logger.ErrorContext(ctx, "read workflow", "namespace", s.Namespace, "workflow", s.Workflow, "error", err)
		return "", false, errUnavailable
	}
	def, err := b.admit(c, &wf)
	if err != nil {
		return "", false, err
	}
	if c.agent != "" && def.ExcludesInitiator() {
		return "", false, httpx.Error(http.StatusConflict, "a policy in this workflow sets excludeInitiator, and a run an agent starts can't say which person asked for it, so only a person may start it")
	}
	suffix := uuid.NewString()
	if key := s.Key; key != "" {
		if c.agent != "" {
			// An agent reads no run from before the Workflow, so its key must not return one.
			key = string(wf.UID) + "\x00" + key
		}
		suffix = c.scope(key)
	}
	id = engine.RunID(s.Namespace, s.Workflow, RunIDPrefix+ids.Short(suffix))
	err = engine.StartRun(ctx, b.Temporal, client.StartWorkflowOptions{
		ID:                                       id,
		TaskQueue:                                engine.TaskQueue,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
		Memo:                                     map[string]any{engine.RunMemoField: engine.RunMemo{Initiator: c.name(), InitiatorSystem: c.system()}},
	}, engine.RunInput{
		Definition:      *def,
		Input:           s.Input,
		Initiator:       c.name(),
		InitiatorSystem: c.system(),
		Via:             c.via,
	})
	created = true
	if _, dup := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); dup {
		created, err = false, nil
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "start run", "run", id, "initiator", c.name(), "system", c.system(), "via", c.via, "error", err)
		return "", false, errUnavailable
	}
	b.Logger.InfoContext(ctx, "run started", "run", id, "initiator", c.name(), "system", c.system(), "via", c.via, "new", created)
	return id, created, nil
}

// admit compiles wf if c may start it.
func (b *Inbox) admit(c Caller, wf *v1alpha1.Workflow) (*ir.Definition, error) {
	// Before the gate and the compile, whose answers say more about the Workflow.
	if wf.Spec.AllowedStarters == nil || c.agent != "" && !slices.Contains(wf.Spec.AllowedStarters.Agents, c.agent) {
		return nil, errStartRefused
	}
	// An agent's Workflow runs only at a version a person approved for a trigger.
	if _, gated := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]; gated {
		return nil, httpx.Error(http.StatusConflict, "an agent applied this workflow, so only an approved trigger starts it")
	}
	def, err := compiler.Compile(wf, b.SessionIdleBudget)
	if err != nil {
		return nil, httpx.Error(http.StatusConflict, "the workflow doesn't compile: "+err.Error())
	}
	if !c.mayStart(def.Starters) {
		return nil, errStartRefused
	}
	return def, nil
}
