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

// AgentRunIDPrefix starts the last part of the ID of every run StartRun starts for agent. A
// person's run has hex digits after RunIDPrefix, so none starts with it, as TestStartRun shows.
func AgentRunIDPrefix(agent string) string { return RunIDPrefix + "-" + ids.Short(agent) + "-" }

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
	id, created, err := b.StartRun(r.Context(), Person(person, via), r.PathValue("namespace"), r.PathValue("workflow"), req.Input, req.ID)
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

// StartRun starts a run of the Workflow ns/name with input for c, who becomes its
// initiator. The Workflow's spec.allowedStarters decides who may, as TestStartRun shows.
// With a key, a retry with the same key returns the same run and created false, until Temporal's
// retention removes the closed run. A retry after that starts a new one. An agent's
// key starts a new run once the Workflow is deleted and created again, as TestStartRun shows.
func (b *Inbox) StartRun(ctx context.Context, c Caller, ns, name string, input map[string]any, key string) (id string, created bool, err error) {
	if encoded, _ := json.Marshal(input); len(encoded) > MaxStartInput {
		return "", false, errInputTooBig
	}
	// An agent can't tell a missing Workflow from one that doesn't name it (TestStartRun).
	noWorkflow := errNoWorkflow
	if c.agent != "" {
		noWorkflow = errStartRefused
	}
	// A name with an escaped /, such as x%2Fstatus, names no Workflow, and TestStartRun shows it gets 404.
	if len(validation.IsDNS1123Label(ns)) > 0 || len(validation.IsDNS1123Subdomain(name)) > 0 {
		return "", false, noWorkflow
	}
	if b.Access != nil {
		readable, err := b.Access.readable(ctx, c.person)
		if err != nil {
			b.Logger.ErrorContext(ctx, "check namespace access", "user", c.person.User, "error", err)
			return "", false, errUnavailable
		}
		if !readable[ns] {
			return "", false, noWorkflow
		}
	}
	var wf v1alpha1.Workflow
	if err := b.Workflows.Get(ctx, ctrlclient.ObjectKey{Namespace: ns, Name: name}, &wf); err != nil {
		// The server's Role may not reach the namespace.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			return "", false, noWorkflow
		}
		b.Logger.ErrorContext(ctx, "read workflow", "namespace", ns, "workflow", name, "error", err)
		return "", false, errUnavailable
	}
	// Before the gate and the compile, whose answers say more about the Workflow.
	if wf.Spec.AllowedStarters == nil || c.agent != "" && !slices.Contains(wf.Spec.AllowedStarters.Agents, c.agent) {
		return "", false, errStartRefused
	}
	// An agent's Workflow runs only at a version a person approved for a trigger.
	if _, gated := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]; gated {
		return "", false, httpx.Error(http.StatusConflict, "an agent applied this workflow, so only an approved trigger starts it")
	}
	def, err := compiler.Compile(&wf, b.SessionIdleBudget)
	if err != nil {
		return "", false, httpx.Error(http.StatusConflict, "the workflow doesn't compile: "+err.Error())
	}
	if !c.mayStart(def.Starters) {
		return "", false, errStartRefused
	}
	if c.agent != "" && excludesInitiator(def) {
		return "", false, httpx.Error(http.StatusConflict, "a policy in this workflow sets excludeInitiator, and a run an agent starts can't say which person asked for it, so only a person may start it")
	}
	suffix := uuid.NewString()
	if key != "" {
		if c.agent != "" {
			// An agent reads no run from before the Workflow, so its key must not return one.
			key = string(wf.UID) + "\x00" + key
		}
		suffix = c.scope(key)
	}
	prefix := RunIDPrefix
	if c.agent != "" {
		prefix = AgentRunIDPrefix(c.agent)
	}
	id = engine.RunID(ns, name, prefix+ids.Short(suffix))
	_, err = b.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       id,
		TaskQueue:                                engine.TaskQueue,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, engine.RunWorkflowName, engine.RunInput{
		Definition:      *def,
		Input:           input,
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

// excludesInitiator says whether a human task in def keeps the run's initiator from
// answering.
func excludesInitiator(def *ir.Definition) bool {
	for leaf := range ir.Leaves(def.AllSteps()) {
		if leaf.Approval != nil && leaf.Approval.Policy.ExcludeInitiator || leaf.Agent != nil && leaf.Agent.Policy != nil && leaf.Agent.Policy.ExcludeInitiator {
			return true
		}
	}
	return false
}
