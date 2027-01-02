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
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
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
	errBadStart     = httpx.Error(http.StatusBadRequest, `the body must be one JSON object with an "input" object and an optional "id", "version", "thread" and "find"`)
	errInputTooBig  = httpx.Error(http.StatusRequestEntityTooLarge, "the input is over 64 KiB as stored JSON, where each <, > and & counts 6 bytes")
	errNoKeyedRun   = &httpx.StatusError{Status: http.StatusNotFound, Msg: "no run has this id", Reason: NoRun}
	errStartRefused = httpx.Error(http.StatusForbidden, "not allowed to start this workflow")
)

// maxThread bounds a thread's name, which the run's memo holds.
const maxThread = 256

type startRequest struct {
	Input   map[string]any `json:"input"`
	ID      string         `json:"id"`
	Version string         `json:"version"`
	Thread  string         `json:"thread"`
	Find    bool           `json:"find"`
}

// startRun starts a run of a Workflow for person, who becomes its initiator in
// engine.SystemInbox.
func (b *Inbox) startRun(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	body, err := httpx.ReadBody(w, r, maxStartBody, errBodyTooBig)
	if err != nil {
		return err
	}
	var req startRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&json.RawMessage{}) != io.EOF || req.Input == nil {
		return errBadStart
	}
	if req.Thread != "" && via == "" {
		return httpx.Error(http.StatusForbidden, "only a bridge may say which thread a run was asked for in")
	}
	if len(req.Thread) > maxThread {
		return httpx.Error(http.StatusBadRequest, fmt.Sprintf("the thread is over %d bytes", maxThread))
	}
	started, err := b.StartRun(r.Context(), Person(person, via), Start{
		Namespace: r.PathValue("namespace"), Workflow: r.PathValue("workflow"), Input: req.Input, Key: req.ID, Version: req.Version, Thread: req.Thread, Find: req.Find})
	if err != nil {
		return err
	}
	status := http.StatusOK
	if started.created {
		status = http.StatusCreated
	}
	httpx.WriteJSON(w, status, started)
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
	// Find, with a Key, starts nothing: it answers with the run that the key names, or with 404 and the reason NoRun.
	Find bool
}

// Started is what became of a Start.
type Started struct {
	// ID is the run's.
	ID string `json:"id"`
	// AlreadyOpen says that nothing started, because the run ID was open with the same
	// concurrencyKey. Someone else may have started it.
	AlreadyOpen bool `json:"alreadyOpen,omitempty"`
	// Place is the run's conversation.place. A retry of a start leaves it out.
	Place   ir.Place `json:"place,omitempty"`
	created bool
}

// startWait bounds the wait for a lane's decision. A bridge gives up on a call after 30 seconds.
const startWait = 10 * time.Second

// StartRun starts s for c, who becomes the run's initiator. The Workflow's spec.allowedStarters
// decides who may, as TestStartRun shows. A retry with the same key returns the same run, until
// Temporal's retention removes the closed run. A retry after that starts a new one. A person's
// retry finds the run even if they may no longer start one or the Workflow changed since. An agent's
// key starts a new run once the Workflow is deleted and created again, as TestStartRun shows.
func (b *Inbox) StartRun(ctx context.Context, c Caller, s Start) (_ Started, err error) {
	defer func() {
		if err != nil && err != errNoKeyedRun {
			b.refused(ctx, "run not started", c, err, "namespace", s.Namespace, "workflow", s.Workflow, "system", c.system())
		}
	}()
	if s.Find && (s.Key == "" || c.agent != "") {
		return Started{}, errBadStart
	}
	if encoded, _ := json.Marshal(s.Input); len(encoded) > MaxStartInput {
		return Started{}, errInputTooBig
	}
	// An agent can't tell a missing Workflow from one that doesn't name it (TestStartRun).
	noWorkflow := errNoWorkflow
	if c.agent != "" {
		noWorkflow = errStartRefused
	}
	// A name with an escaped /, such as x%2Fstatus, names no Workflow, and TestStartRun shows it gets 404.
	if len(validation.IsDNS1123Label(s.Namespace)) > 0 || len(validation.IsDNS1123Subdomain(s.Workflow)) > 0 {
		return Started{}, noWorkflow
	}
	if s.Key != "" && c.agent == "" {
		id := engine.RunID(s.Namespace, s.Workflow, RunIDPrefix+ids.Short(c.scope(s.Key)))
		_, err := b.Temporal.DescribeWorkflow(ctx, id, "")
		if err == nil {
			return Started{ID: id}, nil
		}
		if _, absent := errors.AsType[*serviceerror.NotFound](err); !absent {
			b.Logger.ErrorContext(ctx, "look for a run", "run", id, "error", err)
			return Started{}, errUnavailable
		}
	}
	if s.Find {
		return Started{}, errNoKeyedRun
	}
	if err := b.checkNamespace(ctx, c.person, s.Namespace, noWorkflow); err != nil {
		return Started{}, err
	}
	var wf v1alpha1.Workflow
	if err := b.Workflows.Get(ctx, ctrlclient.ObjectKey{Namespace: s.Namespace, Name: s.Workflow}, &wf); err != nil {
		// The server's Role may not reach the namespace.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			return Started{}, noWorkflow
		}
		b.Logger.ErrorContext(ctx, "read workflow", "namespace", s.Namespace, "workflow", s.Workflow, "error", err)
		return Started{}, errUnavailable
	}
	def, err := b.startable(c, &wf)
	if err != nil {
		return Started{}, err
	}
	if s.Version != "" && s.Version != compiler.WorkflowVersion(&wf) {
		return Started{}, httpx.Error(http.StatusConflict, "the workflow changed since then")
	}
	if c.agent != "" && def.ExcludesInitiator() {
		return Started{}, httpx.Error(http.StatusConflict, "a policy in this workflow sets excludeInitiator, and a run an agent starts can't say which person asked for it, so only a person may start it")
	}
	suffix := uuid.NewString()
	if key := s.Key; key != "" {
		if c.agent != "" {
			// An agent reads no run from before the Workflow, so its key must not return one.
			key = string(wf.UID) + "\x00" + key
		}
		suffix = c.scope(key)
	}
	t := engine.DispatchTarget{
		WorkflowID: engine.RunID(s.Namespace, s.Workflow, RunIDPrefix+ids.Short(suffix)),
		Run:        engine.RunInput{Definition: *def, Input: s.Input, Initiator: c.name(), InitiatorSystem: c.system(), InitiatorAccounts: c.person.ids(), Via: c.via},
		Memo:       &engine.RunMemo{Initiator: c.name(), InitiatorSystem: c.system(), Thread: s.Thread},
	}
	logger := b.Logger.With("run", t.WorkflowID, "initiator", c.name(), "system", c.system(), "via", c.via)
	out := Started{ID: t.WorkflowID, Place: def.Place, created: true}
	if tpl := wf.Spec.AllowedStarters.ConcurrencyKey; tpl == "" {
		out.created, err = engine.StartRun(ctx, b.Temporal, engine.TaskQueue, t)
	} else {
		key, keyErr := engine.LaneKeyOf(expr.NewBudget(ctx), tpl, map[string]any{"input": s.Input})
		if keyErr != nil {
			return Started{}, httpx.Error(http.StatusBadRequest, "allowedStarters.concurrencyKey: "+keyErr.Error())
		}
		t.Lane = &engine.Lane{Namespace: s.Namespace, Group: compiler.LaneGroup(&wf, ""), Key: key, Policy: ir.Skip}
		ctx, cancel := context.WithTimeout(ctx, startWait)
		defer cancel()
		var open string
		if open, err = engine.StartInLane(ctx, b.Temporal, engine.TaskQueue, t); open != "" {
			out = Started{ID: open, AlreadyOpen: true}
		}
	}
	if err != nil {
		logger.ErrorContext(ctx, "start run", "error", err)
		return Started{}, errUnavailable
	}
	if out.AlreadyOpen {
		logger.InfoContext(ctx, "run not started, because one with its concurrency key is open", "open", out.ID)
	} else {
		logger.InfoContext(ctx, "run started", "new", out.created)
	}
	return out, nil
}

// startable compiles wf if c may start it.
func (b *Inbox) startable(c Caller, wf *v1alpha1.Workflow) (*ir.Definition, error) {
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
	// ThreadInput is the key of the run's input that gets what the thread said.
	ThreadInput string `json:"threadInput,omitempty"`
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
		if _, err := b.startable(Person(person, via), &wf); err != nil {
			continue
		}
		for _, req := range wf.Spec.AllowedStarters.Requests {
			items = append(items, RequestItem{Workflow: wf.Name, Version: compiler.WorkflowVersion(&wf), Text: req.Text, Input: req.Input, ThreadInput: req.ThreadInput})
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"requests": items})
	return nil
}
