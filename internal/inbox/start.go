package inbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	errNoNamespace  = httpx.Error(http.StatusNotFound, "no such namespace")
	errNoWorkflow   = httpx.Error(http.StatusNotFound, "no such workflow")
	errBodyTooBig   = httpx.Error(http.StatusRequestEntityTooLarge, "the body is over 1 MiB")
	errBadStart     = httpx.Error(http.StatusBadRequest, `the body must be one JSON object with an "input" object and an optional "id", "version" and "thread"`)
	errInputTooBig  = httpx.Error(http.StatusRequestEntityTooLarge, "the input is over 64 KiB as stored JSON, where each <, > and & counts 6 bytes")
	errStartRefused = httpx.Error(http.StatusForbidden, "not allowed to start this workflow")
)

// maxThread bounds a thread's name, which the run's memo holds.
const maxThread = 256

type startRequest struct {
	Input   map[string]any `json:"input"`
	ID      string         `json:"id"`
	Version string         `json:"version"`
	Thread  string         `json:"thread"`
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
	if req.Thread != "" && via == "" {
		return httpx.Error(http.StatusForbidden, "only a bridge may say which thread a run was asked for in")
	}
	if len(req.Thread) > maxThread {
		return httpx.Error(http.StatusBadRequest, fmt.Sprintf("the thread is over %d bytes", maxThread))
	}
	id, created, err := b.StartRun(r.Context(), Person(person, via), Start{
		Namespace: r.PathValue("namespace"), Workflow: r.PathValue("workflow"), Input: req.Input, Key: req.ID, Version: req.Version, Thread: req.Thread})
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
	// Version, when set, is the only version of the Workflow to start, as a RequestItem has it.
	Version string
	// Thread is where a bridge's person asked for the run. GET /v1/runs gives it back.
	Thread string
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
	if s.Version != "" && s.Version != compiler.WorkflowVersion(&wf) {
		return "", false, httpx.Error(http.StatusConflict, "the workflow changed since then")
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
		Memo:                                     map[string]any{engine.RunMemoField: engine.RunMemo{Initiator: c.name(), InitiatorSystem: c.system(), Thread: s.Thread}},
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

// RequestItem is a phrase that asks for a run of a Workflow, as its allowedStarters.requests has
// it. Version names the Workflow as it was read, for Start.
type RequestItem struct {
	Workflow string            `json:"workflow"`
	Version  string            `json:"version"`
	Text     string            `json:"text"`
	Input    map[string]string `json:"input,omitempty"`
}

// listRequests lists the phrases of the Workflows in a namespace that person may start now
// (TestStartRun).
func (b *Inbox) listRequests(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	ctx, ns := r.Context(), r.PathValue("namespace")
	if err := b.checkNamespace(ctx, person, ns, errNoNamespace); err != nil {
		return err
	}
	var list v1alpha1.WorkflowList
	if err := b.Workflows.List(ctx, &list, ctrlclient.InNamespace(ns)); err != nil {
		// The server's Role may not reach the namespace.
		if apierrors.IsForbidden(err) {
			return errNoNamespace
		}
		b.Logger.ErrorContext(ctx, "list workflows", "namespace", ns, "error", err)
		return errUnavailable
	}
	items := []RequestItem{}
	for _, wf := range list.Items {
		if wf.Spec.AllowedStarters == nil || len(wf.Spec.AllowedStarters.Requests) == 0 {
			continue
		}
		if _, err := b.admit(Person(person, via), &wf); err != nil {
			continue
		}
		for _, req := range wf.Spec.AllowedStarters.Requests {
			items = append(items, RequestItem{Workflow: wf.Name, Version: compiler.WorkflowVersion(&wf), Text: req.Text, Input: req.Input})
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"requests": items})
	return nil
}
