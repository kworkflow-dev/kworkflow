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
	// fan-out's calls together. Both fit in maxValueBytes with the rest of the run's result.
	maxCallOutput = 256 << 10
	maxForkOutput = 1 << 20
)

var (
	// loadBound is how long a called run tries to read and compile its Workflow.
	loadBound = time.Hour
	// cancelBound is how long a cancelled call waits for its run to close. A run that fails its
	// workflow tasks, such as one a new release can't replay, stays open
	// (TestACancelDoesNotWaitForAStuckCall).
	cancelBound = 10 * time.Minute
	// backstop is how far past the step's timeout Temporal ends a called run that didn't end
	// itself (TestAStuckCallTimesOut).
	backstop = 30 * time.Minute
)

var loadRetry = &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute}

var countOptions = workflow.LocalActivityOptions{
	ScheduleToCloseTimeout: time.Minute,
	StartToCloseTimeout:    10 * time.Second,
	RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 10 * time.Second},
}

// callScope is what the calls in one scope share. Calls that can start together put their
// inputs in one request to Temporal, twice each. It refuses a request over 4 MiB, so they
// share maxValueBytes (TestACallsInputIsBounded).
type callScope struct {
	maxInput, maxOutput int
	// refused fails every call of a forEach that would pass maxTreeRuns.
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

func parallelCalls(step ir.Step) callScope {
	return callScope{
		maxInput:  maxValueBytes / len(step.Parallel.Branches),
		maxOutput: min(maxCallOutput, maxForkOutput/max(1, countCalls(step))),
	}
}

func (r *runner) forEachCalls(ctx workflow.Context, step ir.Step, items int) (callScope, error) {
	n := countCalls(step) * items
	if n == 0 {
		return callScope{}, nil
	}
	refused, err := r.treeFull(ctx, n)
	return callScope{maxInput: maxValueBytes / step.ForEach.Concurrency, maxOutput: maxForkOutput / n, refused: refused}, err
}

// treeFull returns the refusal of n more calls that would take the run's tree past
// maxTreeRuns. A count that fails for a minute refuses nothing
// (TestCallsGoAheadWhenTheCountFails).
func (r *runner) treeFull(ctx workflow.Context, n int) (refused, err error) {
	root := r.id
	if e := workflow.GetInfo(ctx).RootWorkflowExecution; e != nil {
		root = e.ID
	}
	var a *Activities
	var runs int
	err = workflow.ExecuteLocalActivity(workflow.WithLocalActivityOptions(ctx, countOptions), a.CountTree, root).Get(ctx, &runs)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil:
		workflow.GetLogger(ctx).Warn("could not count the runs under the root run, so the calls go ahead", "root", root, "error", err)
	case runs+n > maxTreeRuns:
		return finalError(ErrCallRefused, "%d runs under %s and %d more calls are over the limit of %d", runs, root, n, maxTreeRuns), nil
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
	return map[string]any{}
}

// call starts a run of the step's Workflow and waits for it.
func (r *runner) call(ctx workflow.Context, sc *scope, step ir.Step, input map[string]any) (StepResult, error) {
	refused := sc.calls.refused
	if sc.item == nil {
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
		WaitForCancellation:      true,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionTimeout: step.Timeout + backstop,
	})
	run := workflow.ExecuteChildWorkflow(cctx, RunWorkflowName, RunInput{
		Definition:        ir.Definition{Namespace: def.Namespace, Name: step.Workflow.Workflow, SessionIdleBudget: def.SessionIdleBudget},
		Input:             input,
		Initiator:         r.in.Initiator,
		InitiatorSystem:   r.in.InitiatorSystem,
		InitiatorUnmapped: r.in.InitiatorUnmapped,
		Call: &Call{
			Ancestors:          append(slices.Clone(ancestors), def.Name),
			CallerAgentWritten: def.AgentWritten,
			Timeout:            step.Timeout,
			MaxOutput:          sc.calls.maxOutput,
		},
	})
	if cerr := workflow.Await(ctx, run.IsReady); cerr != nil {
		dctx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		if ended, err := workflow.AwaitWithTimeout(dctx, cancelBound, run.IsReady); err != nil || !ended {
			workflow.GetLogger(ctx).Error("a called run did not close after its cancel, so it is left open", "run", id, "waited", cancelBound)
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
		return StepResult{Output: map[string]any{"run": id}}, finalError(ErrCallConflict, "run %s already exists, as after a reset of this run; cancel this run and start a new one", id)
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
	// some types, such as ResultTooLarge.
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
// counts from the run's start. It returns no step outputs, because the caller keeps the
// result in its own history.
func (r *runner) called(ctx workflow.Context) (*RunResult, error) {
	call := r.in.Call
	deadline := workflow.GetInfo(ctx).WorkflowStartTime.Add(call.Timeout)
	left := func() time.Duration { return max(time.Millisecond, deadline.Sub(workflow.Now(ctx))) }
	if err := r.load(ctx, min(loadBound, left())); err != nil {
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
	for name, sr := range res.Steps {
		res.Steps[name] = StepResult{Status: sr.Status, Visits: sr.Visits}
	}
	if _, over := tooLarge("", "", res.Output, call.MaxOutput); over {
		res.Output, res.OutputDropped = nil, true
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
	if err != nil {
		return nil, temporal.NewApplicationErrorWithCause(fmt.Sprintf("workflow %q: %v", in.Workflow, err), ErrWorkflowUnavailable, err)
	}
	if reason := in.refusal(def); reason != "" {
		activity.GetLogger(ctx).Warn("call refused", append(log, "reason", reason)...)
		return nil, finalError(ErrCallRefused, "%s", reason)
	}
	activity.GetLogger(ctx).Info("called run loaded", append(log, "digest", def.Digest)...)
	return def, nil
}

// refusal is why the call may not start def, or "".
func (in LoadInput) refusal(def *ir.Definition) string {
	above := in.Call.Ancestors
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
