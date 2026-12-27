package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// maxAncestors is how many runs may be above a run.
	maxAncestors = 3
	// maxTreeRuns is the most runs under one root run, itself included. It is a brake and not
	// a guarantee, because Temporal's visibility store lags behind starts.
	maxTreeRuns = 5000
	// maxCallOutput bounds the output of one call, and maxForkOutput the outputs of a
	// fan-out's calls together.
	maxCallOutput = 256 << 10
	maxForkOutput = 1 << 20
	// callHistory is how large a run's history may be when it starts a call, and maxCallEvents
	// how long. Each leaves a fifth of Temporal's limit for the rest of the run.
	callHistory   = 40 << 20
	maxCallEvents = 40_000
	// fullHistory and fullEvents fail the next step of a run. Each leaves a tenth of Temporal's
	// limit.
	fullHistory = 45 << 20
	fullEvents  = 46_000
	// callEvents is about how many events a call adds, with its render.
	callEvents = 10
	// minCallBytes is the smallest share worth a call, which adds 2 KB of its own.
	minCallBytes = 1 << 10
)

var loadRetry = &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute}

var countOptions = workflow.ActivityOptions{
	StartToCloseTimeout: 10 * time.Second,
	// Attempts and not a deadline, because time in a queue with no free worker isn't a failure
	// (TestACountWaitsForAWorker).
	RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 10 * time.Second, MaximumAttempts: 6},
}

// callScope is what each call of a step, or of a fan-out, may use.
type callScope struct {
	maxInput, maxOutput int
	// refused fails every one of the calls before its input renders.
	refused error
}

func countCalls(step ir.Step) int {
	n := 0
	for leaf := range ir.Leaves([]ir.Step{step}) {
		if leaf.Kind == ir.KindWorkflow {
			n++
		}
	}
	return n
}

// callsOf divides what the run has left between n calls, of which together may start in one
// request to Temporal.
func (r *runner) callsOf(ctx workflow.Context, together, n int) callScope {
	info := workflow.GetInfo(ctx)
	return shareCalls(info.GetCurrentHistorySize(), info.GetCurrentHistoryLength(), together, n)
}

// shareCalls keeps two of Temporal's limits, and passing either one ends the parent with no
// cleanup (TestWavesAtEveryLimit).
//
// A request may hold 4 MiB. A call's input is in the history twice, in the render's marker and in the
// start, so calls that start together share maxValueBytes. In a fan-out, sendLong spreads them.
//
// A history may hold 50 MiB and 51,200 events. The input's two copies and the output each get
// at most a quarter of what is left of callHistory, so an early wave leaves room for later ones.
func shareCalls(size, events, together, n int) callScope {
	each := (callHistory - size) / 4 / n
	if each < minCallBytes || events+n*callEvents > maxCallEvents {
		return callScope{refused: finalError(ErrRunTooLarge,
			"the run's history has %d bytes and %d events, too many for %d more calls; start a new run", size, events, n)}
	}
	return callScope{maxInput: min(maxValueBytes/together, each), maxOutput: min(maxCallOutput, maxForkOutput/n, each)}
}

// admit waits until the history has room for need more bytes. The agents that run may add less than
// they were promised, so a step that doesn't fit waits for them (TestAgentsWaitForRoomInTheHistory).
// It fails when it doesn't fit alone, because Temporal's own limit ends a run with no error and no
// record of its calls (TestARunStopsBeforeItsHistoryIsFull, TestLongMessagesDoNotOverfillTheHistory).
//
// The history's size lacks what this workflow task has sent, up to 1.5 MiB of long messages and
// 0.375 MiB of short ones, and fullHistory leaves 5 MiB.
//
// shortcut: only agents and a fan-out's long messages ask for room, so 50 events of over 100 KB that
// arrive while one step runs can still pass Temporal's limit. Continue-as-new removes the limit.
func (r *runner) admit(ctx workflow.Context, step string, need int) error {
	if err := workflow.Await(ctx, func() bool { return r.fits(ctx, need) || r.promised == 0 }); err != nil {
		return err
	}
	if r.fits(ctx, need) {
		return nil
	}
	r.full = true
	info := workflow.GetInfo(ctx)
	return finalError(ErrRunTooLarge,
		"step %s may add %d bytes to the run's history of %d bytes and %d events, which stops at %d bytes and %d events; start a new run for the work that is left",
		step, need, info.GetCurrentHistorySize(), info.GetCurrentHistoryLength(), fullHistory, fullEvents)
}

func (r *runner) fits(ctx workflow.Context, need int) bool {
	info := workflow.GetInfo(ctx)
	return info.GetCurrentHistorySize()+r.promised+need <= fullHistory && info.GetCurrentHistoryLength() <= fullEvents
}

// stored is what a payload of size bytes takes in the history. External storage leaves a reference
// (TestAStoredMessageIsAReferenceInHistory).
func (r *runner) stored(size int) int {
	if r.limit == 0 && size > MaxReplyBytes {
		return 1 << 10
	}
	return size
}

// CallEnd is how a call ended, for RunResult and for the detail of a failed run's failure.
type CallEnd struct {
	Step   string     `json:"step"`
	Item   *int       `json:"item,omitempty"`
	Run    string     `json:"run"`
	Status StepStatus `json:"status"`
}

// withCalls adds the calls that ended to a run's failure, because a failed run returns no result
// (TestARunStopsBeforeItsHistoryIsFull). A called run's failure goes into its caller's history,
// so a list that passes the caller's bound stays out.
func (r *runner) withCalls(err error) error {
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	if !ok || len(r.ended) == 0 || r.in.Call != nil && encodedSize(r.ended) > r.in.Call.MaxOutput {
		return err
	}
	return temporal.NewApplicationErrorWithOptions(app.Message(), app.Type(), temporal.ApplicationErrorOptions{
		NonRetryable: app.NonRetryable(), Cause: app.Unwrap(), Details: []any{r.ended},
	})
}

func (r *runner) parallelCalls(ctx workflow.Context, step ir.Step) callScope {
	n := countCalls(step)
	if n == 0 {
		return callScope{}
	}
	return r.callsOf(ctx, len(step.Parallel.Branches), n)
}

func (r *runner) forEachCalls(ctx workflow.Context, step ir.Step, items int) (callScope, error) {
	n := countCalls(step) * items
	if n == 0 {
		return callScope{}, nil
	}
	if refused, err := r.treeFull(ctx, n); refused != nil || err != nil {
		return callScope{refused: refused}, err
	}
	return r.callsOf(ctx, min(step.ForEach.Concurrency, items), n), nil
}

// treeFull returns the refusal of n more calls that would take the run's tree past
// maxTreeRuns. A count that fails six times refuses nothing
// (TestCallsGoAheadWhenTheCountFails). It counts in an activity and not a local one, because
// scheduling it sends the forEach's list to Temporal in a request before the inputs' own
// (TestWavesAtEveryLimit).
func (r *runner) treeFull(ctx workflow.Context, n int) (refused, err error) {
	root := r.id
	if e := workflow.GetInfo(ctx).RootWorkflowExecution; e != nil {
		root = e.ID
	}
	var a *Activities
	var runs int
	err = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, countOptions), a.CountTree, root).Get(ctx, &runs)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil:
		workflow.GetLogger(ctx).Warn("could not count the runs under the root run, so the calls go ahead", "root", root, "error", err)
	case runs+n > maxTreeRuns:
		return finalError(ErrRunTooLarge, "%d runs under %s and %d more calls are over the limit of %d", runs, root, n, maxTreeRuns), nil
	}
	return nil, nil
}

// CountTree counts the runs under a root run, itself included.
func (a *Activities) CountTree(ctx context.Context, root string) (int, error) {
	resp, err := a.Temporal.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		// Without the type, the count includes agent steps and human tasks.
		Query: fmt.Sprintf("RootWorkflowId = %s AND WorkflowType = '%s'", Quote(root), RunWorkflowName),
	})
	if err != nil {
		return 0, err
	}
	return int(resp.GetCount()), nil
}

// emptyOutput is the output of a step that did nothing. A call always has a run
// (TestACallsRunIsAlwaysSet).
func emptyOutput(step ir.Step) map[string]any {
	if step.Kind == ir.KindWorkflow {
		return map[string]any{"run": ""}
	}
	if step.Kind == ir.KindWaitEvent {
		return map[string]any{"events": []any{}}
	}
	return map[string]any{}
}

// call starts a run of the step's Workflow and waits for it.
func (r *runner) call(ctx workflow.Context, sc *scope, step ir.Step, input map[string]any) (StepResult, error) {
	refused := sc.calls.refused
	if refused == nil && sc.item == nil {
		var err error
		if refused, err = r.treeFull(ctx, 1); err != nil {
			return StepResult{}, err
		}
	}
	if refused != nil {
		return callFailed(ctx, step, "", refused)
	}
	def := r.in.Definition
	var ancestors []string
	if r.in.Call != nil {
		ancestors = r.in.Call.Ancestors
	}
	id := RunID(def.Namespace, step.Workflow.Workflow, "call"+ids.Short(r.childID(sc, step.Name)))
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:               id,
		ParentClosePolicy:        enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionTimeout: step.Timeout + r.bounds.Backstop,
	})
	in := RunInput{
		Definition:        ir.Definition{Namespace: def.Namespace, Name: step.Workflow.Workflow, SessionIdleBudget: def.SessionIdleBudget},
		Input:             input,
		Initiator:         r.in.Initiator,
		InitiatorSystem:   r.in.InitiatorSystem,
		InitiatorUnmapped: r.in.InitiatorUnmapped,
		Call: &Call{
			Ancestors:          append(slices.Clone(ancestors), def.Name),
			CallerAgentWritten: def.AgentWritten,
			Timeout:            step.Timeout,
			EndsBy:             r.endsBy(sc),
			MaxOutput:          sc.calls.maxOutput,
		},
	}
	var run workflow.ChildWorkflowFuture
	start := func() error {
		run = workflow.ExecuteChildWorkflow(cctx, RunWorkflowName, in)
		return nil
	}
	send := start
	if sc.long {
		send = func() error { return r.sendLong(ctx, step.Name, r.stored(encodedSize(in)), start) }
	}
	if err := send(); err != nil {
		return StepResult{}, err
	}
	if cerr := workflow.Await(ctx, run.IsReady); cerr != nil {
		dctx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		if ended, err := workflow.AwaitWithTimeout(dctx, r.bounds.Cancel, run.IsReady); err != nil || !ended {
			workflow.GetLogger(ctx).Error("a called run did not close after its cancel, so it is left open", "run", id, "waited", r.bounds.Cancel)
			return StepResult{Output: map[string]any{"run": id}}, cerr
		}
	}
	var res RunResult
	err := run.Get(ctx, &res)
	switch {
	case err == nil && res.OutputDropped:
		return StepResult{Status: StatusSucceeded, Output: map[string]any{"run": id, "resultDropped": true}}, nil
	case err == nil:
		if res.Output == nil {
			res.Output = map[string]any{}
		}
		return StepResult{Status: StatusSucceeded, Output: map[string]any{"run": id, "resultDropped": false, "result": res.Output}}, nil
	case temporal.IsWorkflowExecutionAlreadyStartedError(err):
		return StepResult{}, finalError(ErrCallConflict, "run %s already exists, as after a reset of this run; cancel this run and start a new one", id)
	case ctx.Err() != nil && temporal.IsCanceledError(err):
		return StepResult{Output: map[string]any{"run": id}}, err
	}
	return callFailed(ctx, step, id, err)
}

// callFailed is the end of a call that failed with err, in run, or before there was one. It
// is a result with onFailure: continue and an error without it.
func callFailed(ctx workflow.Context, step ir.Step, run string, err error) (StepResult, error) {
	kind := callFailure(err)
	sr := StepResult{Status: StatusFailed, Output: map[string]any{"run": run, "failure": map[string]any{"type": kind}}}
	if kind == ErrTimedOut {
		sr.Status = StatusTimedOut
	}
	switch {
	case step.Workflow.ContinueOnFailure:
		workflow.GetLogger(ctx).Warn("a call failed, and the run goes on", "step", step.Name, "run", run, "error", err)
		return sr, nil
	case run == "":
		return sr, err
	}
	// The run's own type stays in the message, because a caller's forEach stops every item on
	// some types, such as RunTooLarge.
	return sr, finalError(ErrCalledRunFailed, "run %s ended: %s", run, kind)
}

func callFailure(err error) string {
	if kind := ErrorType(err); kind != "" {
		return kind
	}
	if _, ok := errors.AsType[*temporal.TerminatedError](err); ok {
		return ErrTerminated
	}
	switch {
	case temporal.IsTimeoutError(err):
		return ErrTimedOut
	case temporal.IsCanceledError(err):
		return ErrCanceled
	}
	return ErrStepFailed
}

// loading says that a called run doesn't have its definition yet.
func (r *runner) loading() bool { return r.in.Definition.Version == 0 }

// called loads the run's definition and runs it within the calling step's timeout, which
// counts from the run's start.
func (r *runner) called(ctx workflow.Context) (*RunResult, error) {
	call := r.in.Call
	deadline := workflow.GetInfo(ctx).WorkflowStartTime.Add(call.Timeout)
	left := func() time.Duration { return max(time.Millisecond, deadline.Sub(workflow.Now(ctx))) }
	if r.deadline = deadline; !call.EndsBy.IsZero() && call.EndsBy.Before(deadline) {
		r.deadline = call.EndsBy
	}
	if err := r.load(ctx, min(r.bounds.Load, left())); err != nil {
		return nil, err
	}
	cctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	timer, timedOut := workflow.NewTimer(cctx, left()), false
	workflow.Go(cctx, func(ctx workflow.Context) {
		if timer.Get(ctx, nil) == nil {
			timedOut = true
			cancel()
		}
	})
	res, err := r.interpret(cctx)
	switch {
	case err != nil && timedOut && ctx.Err() == nil:
		return nil, finalError(ErrTimedOut, "the run exceeded the %s timeout of the step that called it", call.Timeout)
	case err != nil:
		return nil, err
	}
	return res, nil
}

// load sets the run's definition, trying for bound.
func (r *runner) load(ctx workflow.Context, bound time.Duration) error {
	var a *Activities
	in := LoadInput{
		Namespace:         r.in.Definition.Namespace,
		Workflow:          r.in.Definition.Name,
		SessionIdleBudget: r.in.Definition.SessionIdleBudget,
		Call:              *r.in.Call,
		Initiator:         r.in.Initiator,
		InitiatorSystem:   r.in.InitiatorSystem,
		InitiatorUnmapped: r.in.InitiatorUnmapped,
	}
	if p := workflow.GetInfo(ctx).ParentWorkflowExecution; p != nil {
		in.Parent = p.ID
	}
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second, ScheduleToCloseTimeout: bound, RetryPolicy: loadRetry})
	var def ir.Definition
	err := workflow.ExecuteActivity(actx, a.LoadDefinition, in).Get(ctx, &def)
	if err == nil {
		r.in.Definition = def
		return nil
	}
	if temporal.IsCanceledError(err) {
		return err
	}
	reason := err.Error()
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		reason = app.Message()
		if app.Type() == ErrCallRefused {
			return finalError(ErrCallRefused, "%s", reason)
		}
	}
	return finalError(ErrWorkflowUnavailable, "%s", reason)
}

// LoadInput names the Workflow a called run runs, and who is behind the call.
type LoadInput struct {
	Namespace         string
	Workflow          string
	SessionIdleBudget time.Duration `json:",omitempty"`
	Call              Call
	// Parent is the calling run's ID, for the log.
	Parent            string
	Initiator         string `json:",omitempty"`
	InitiatorSystem   string `json:",omitempty"`
	InitiatorUnmapped bool   `json:",omitempty"`
}

// LoadDefinition reads the Workflow of a called run and decides whether the call may start
// it. It returns the definition that it checked, so no edit fits between the check and the
// run. A refusal is final, and any other failure retries (TestWhoMayCall,
// TestAWorkflowThatCantBeLoadedIsRetried).
func (a *Activities) LoadDefinition(ctx context.Context, in LoadInput) (*ir.Definition, error) {
	log := []any{"run", activity.GetInfo(ctx).WorkflowExecution.ID, "parent", in.Parent, "initiator", in.Initiator, "system", in.InitiatorSystem}
	if a.LoadWorkflow == nil {
		return nil, temporal.NewApplicationError("the worker has no Kubernetes client, so it can't read Workflows", ErrWorkflowUnavailable)
	}
	def, err := a.LoadWorkflow(ctx, in.Namespace, in.Workflow, in.SessionIdleBudget)
	if def != nil {
		if reason := in.refusal(def); reason != "" {
			activity.GetLogger(ctx).Warn("call refused", append(log, "reason", reason)...)
			return nil, finalError(ErrCallRefused, "%s", reason)
		}
	}
	if err != nil {
		// Only the log has the reason, because an agent may read the caller's failure.
		activity.GetLogger(ctx).Warn("called workflow unavailable", append(log, "workflow", in.Workflow, "error", err)...)
		return nil, temporal.NewApplicationError(fmt.Sprintf("workflow %q can't be read or doesn't compile", in.Workflow), ErrWorkflowUnavailable)
	}
	activity.GetLogger(ctx).Info("called run loaded", append(log, "digest", def.Digest)...)
	return def, nil
}

// refusal is why the call may not start def, or "".
func (in LoadInput) refusal(def *ir.Definition) string {
	above := in.Call.Ancestors
	if len(above) == 0 {
		return "the call names no caller"
	}
	caller := above[len(above)-1]
	switch {
	case in.Call.CallerAgentWritten:
		return fmt.Sprintf("an agent wrote workflow %q, so it can't call another", caller)
	case def.AgentWritten:
		return fmt.Sprintf("an agent wrote workflow %q, so no workflow can call it", def.Name)
	case def.Starters == nil || !slices.Contains(def.Starters.Workflows, caller):
		return fmt.Sprintf("workflow %q doesn't list %q in allowedStarters.workflows", def.Name, caller)
	case slices.Contains(above, def.Name):
		return fmt.Sprintf("workflow %q is already running above this run: %q", def.Name, above)
	case len(above) > maxAncestors:
		return fmt.Sprintf("%d runs are above this run, more than the %d allowed: %q", len(above), maxAncestors, above)
	case in.nobody() && def.ExcludesInitiator():
		return fmt.Sprintf("a policy in workflow %q sets excludeInitiator, and this run can't say which person caused it (initiator %q)", def.Name, cmp.Or(in.Initiator, "none"))
	}
	return ""
}

// nobody says that the run can't name the person who caused it, whom an excludeInitiator
// policy keeps from answering.
func (in LoadInput) nobody() bool {
	return in.Initiator == "" || in.InitiatorSystem == "" || in.InitiatorUnmapped || in.InitiatorSystem == SystemAgent
}
