package engine

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// item is the forEach element a body runs for, read in it as item and index.
type item struct {
	forEach string
	index   int
	value   any
}

// fork is the scope of a branch or item: the steps before the fan-out, then its own.
func (sc *scope) fork(it *item, deadline time.Time, together int) *scope {
	return &scope{together: together, steps: maps.Clone(sc.steps), sessions: maps.Clone(sc.sessions), item: it, deadline: deadline, visit: sc.visit}
}

// path names a wait's subscriber: its site, and in a graph run the stage's visit, so a
// forward meant for an earlier visit reaches no wait
// (TestARevisitedWaitIgnoresALateForwardForTheLastVisit).
func (sc *scope) path(step string) string {
	if sc.visit > 0 {
		return fmt.Sprintf("%s/v%d", sc.site(step), sc.visit)
	}
	return sc.site(step)
}

// site names a wait across visits: the step's name, or <forEach>/<index>/<step> inside a
// forEach, so each item has a subscriber of its own.
func (sc *scope) site(step string) string {
	if sc.item == nil {
		return step
	}
	return fmt.Sprintf("%s/%d/%s", sc.item.forEach, sc.item.index, step)
}

// result is a step's result in the scope, or skipped for a step that didn't run because
// its branch or item ended or was cancelled before it.
func (sc *scope) result(step ir.Step) StepResult {
	if sr, ok := sc.steps[step.Name]; ok {
		return sr
	}
	return StepResult{Status: StatusSkipped, Output: emptyOutput(step)}
}

// parallel runs each branch in its own coroutine. Each branch writes only its own scope,
// and the inner steps' results join the parent's once every branch has ended.
func (r *runner) parallel(ctx workflow.Context, sc *scope, step ir.Step) (StepResult, error) {
	p := step.Parallel
	deadline := workflow.Now(ctx).Add(step.Timeout)
	scopes := make([]*scope, len(p.Branches))
	calls := r.parallelCalls(ctx, step)
	r.now.Of = len(p.Branches)
	for i := range scopes {
		scopes[i] = sc.fork(nil, deadline, len(p.Branches))
		scopes[i].calls = calls
	}
	errs, status, err := fanOut(ctx, step, len(p.Branches), len(p.Branches), p.ContinueOnFailure, nil, func(ctx workflow.Context, i int) error {
		err := r.runSteps(ctx, scopes[i], p.Branches[i])
		r.bodyEnded(scopes[i], p.Branches[i], err)
		return err
	})
	for i, branch := range p.Branches {
		scopes[i].settle(branch, errs[i])
		for _, s := range branch {
			sc.steps[s.Name] = scopes[i].result(s)
			if opened, ok := scopes[i].sessions[s.Name]; ok {
				sc.sessions[s.Name] = opened
			}
			r.keep(s.Name, keptSize(s.Kind, sc.steps[s.Name].Output))
			// An early wait that its branch never reached is still subscribed. Only a run of
			// steps has early waits (TestAWaitInAStageNeverSubscribesEarly), and there a
			// wait's path is its name.
			r.unsubscribe(ctx, s.Name)
		}
	}
	if err != nil {
		return StepResult{}, err
	}
	return StepResult{Status: status, Output: map[string]any{}}, nil
}

// forEach runs the body once per item, at most Concurrency at once, and outputs every
// item's result in item order, whatever order they finished in.
func (r *runner) forEach(ctx workflow.Context, sc *scope, step ir.Step, items []any) (StepResult, error) {
	f := step.ForEach
	r.now.Of = len(items)
	calls, err := r.forEachCalls(ctx, step, len(items))
	if err != nil {
		return StepResult{}, err
	}
	deadline := workflow.Now(ctx).Add(step.Timeout)
	scopes := make([]*scope, len(items))
	for i, v := range items {
		scopes[i] = sc.fork(&item{forEach: step.Name, index: i, value: v}, deadline, min(f.Concurrency, len(items)))
		scopes[i].calls = calls
	}
	// The forEach's timer bounds the subscribes too.
	var subscribe func(workflow.Context) error
	if slices.ContainsFunc(f.Steps, func(s ir.Step) bool { return s.Kind == ir.KindWaitEvent && s.WaitEvent.Early }) {
		subscribe = func(ctx workflow.Context) error { return r.subscribeItems(ctx, step, scopes) }
	}
	size := 0
	errs, status, err := fanOut(ctx, step, len(items), f.Concurrency, f.ContinueOnFailure, subscribe, func(ctx workflow.Context, i int) error {
		err := r.runSteps(ctx, scopes[i], f.Steps)
		r.bodyEnded(scopes[i], f.Steps, err)
		size += itemSize(f.Steps, items[i], scopes[i])
		if ferr := r.fits(size - r.sizes[step.Name]); ferr != nil {
			return ferr
		}
		return err
	})
	// A cancelled or queued item never ended its wait, so its subscription is still open.
	for _, isc := range scopes {
		for _, s := range f.Steps {
			r.unsubscribe(ctx, isc.path(s.Name))
		}
	}
	if err != nil {
		return StepResult{}, err
	}
	out := make([]any, len(items))
	for i, isc := range scopes {
		ended := isc.settle(f.Steps, errs[i])
		if ended == StatusSkipped {
			size += itemSize(f.Steps, items[i], isc)
		}
		steps := map[string]any{}
		for _, s := range f.Steps {
			sr := isc.result(s)
			steps[s.Name] = map[string]any{"status": string(sr.Status), "output": sr.Output}
		}
		out[i] = map[string]any{"item": items[i], "index": i, "status": string(ended), "steps": steps}
	}
	r.keep(step.Name, size)
	return StepResult{Status: status, Output: map[string]any{"items": out}}, nil
}

// itemSize is the JSON size of an item's value and its steps' outputs, as the run's result
// keeps them.
func itemSize(steps []ir.Step, value any, sc *scope) int {
	b, _ := json.Marshal(value)
	size := len(b)
	for _, s := range steps {
		size += keptSize(s.Kind, sc.result(s).Output)
	}
	return size
}

// settle returns how a branch or item with this error ended, and turns the step that its
// cancellation interrupted from canceled to timed_out. Only a fan-out that goes on reads
// either, and there the fan-out's timeout is what cancelled it, because fanOut makes a failure
// of a cancellation from outside the run (TestAnItemCancelledFromOutsideFails). One with no
// interrupted step never started.
func (sc *scope) settle(steps []ir.Step, err error) StepStatus {
	switch {
	case err == nil:
		return StatusSucceeded
	case !temporal.IsCanceledError(err):
		return StatusFailed
	}
	for _, s := range steps {
		if sr := sc.steps[s.Name]; sr.Status == StatusCanceled {
			sr.Status = StatusTimedOut
			if s.Kind == ir.KindWorkflow {
				sr.Output["failure"] = map[string]any{"type": ErrTimedOut}
			}
			sc.steps[s.Name] = sr
			return StatusTimedOut
		}
	}
	return StatusSkipped
}

// fanOut runs before, when it isn't nil, then body(0) to body(n-1), each in its own
// coroutine, at most limit at once, and returns once every one has ended. A failed before
// fails the fan-out (TestAFailedSubscribeStillDropsTheOthers). errs[i] is body i's error.
// Without keepGoing, the first failure cancels the bodies that are running and the ones not
// yet started, and fails the fan-out. A ResultTooLarge or CallConflict failure does so even
// with keepGoing (TestAResultFailsAsSoonAsItPassesTheLimit, TestAResetParentConflicts). The
// step's timeout cancels them all, before included
// (TestAForEachsTimeoutEndsItsEarlySubscribe), and a cancelled run does too. The
// timeout fails the fan-out, or with keepGoing makes its status timed_out. Either way the
// fan-out waits for the cancellations to finish, so no agent task outlives it
// (TestAFanOutTimeoutCancelsEverythingInside, TestCancellingARunCancelsItsFanOut).
func fanOut(ctx workflow.Context, step ir.Step, n, limit int, keepGoing bool, before func(workflow.Context) error, body func(workflow.Context, int) error) ([]error, StepStatus, error) {
	errs := make([]error, n)
	bctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	slots := workflow.NewSemaphore(ctx, int64(limit))
	var failed error
	done := 0
	ready := before == nil
	if !ready {
		workflow.Go(bctx, func(ctx workflow.Context) {
			if err := before(ctx); err != nil && ctx.Err() == nil {
				failed = err
				cancel()
			}
			ready = true
		})
	}
	for i := range n {
		workflow.Go(bctx, func(ctx workflow.Context) {
			defer func() { done++ }()
			if errs[i] = workflow.Await(ctx, func() bool { return ready }); errs[i] != nil {
				return
			}
			if errs[i] = slots.Acquire(ctx, 1); errs[i] != nil {
				return
			}
			defer slots.Release(1)
			// Acquire takes a free slot before it checks for cancellation, so a slot freed by
			// a failed or cancelled body still goes to a queued one.
			if errs[i] = ctx.Err(); errs[i] != nil {
				return
			}
			errs[i] = body(ctx, i)
			// A body cancelled while the fan-out was not, such as by an operator, failed.
			if temporal.IsCanceledError(errs[i]) && ctx.Err() == nil {
				errs[i] = finalError(ErrStepFailed, "cancelled from outside the run: %v", errs[i])
			}
			stops := !keepGoing || ErrorType(errs[i]) == ErrResultTooLarge || ErrorType(errs[i]) == ErrCallConflict
			if errs[i] != nil && !temporal.IsCanceledError(errs[i]) && failed == nil && stops {
				failed = errs[i]
				cancel()
			}
		})
	}

	tctx, cancelTimer := workflow.WithCancel(ctx)
	timer := workflow.NewTimer(tctx, step.Timeout)
	err := workflow.Await(ctx, func() bool { return done == n || timer.IsReady() })
	timedOut := err == nil && done < n
	// Cancelling the run readies the timer too, before Await sees the cancellation
	// (TestCancellingARunDuringAFanOutIsNotATimeout).
	if timedOut {
		err = ctx.Err()
	}
	cancel()
	cancelTimer()
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	if werr := workflow.Await(dctx, func() bool { return done == n && ready }); werr != nil {
		return errs, "", werr
	}
	switch {
	case err != nil:
		return errs, "", err
	case timedOut && !keepGoing:
		return errs, "", finalError(ErrTimedOut, "%s exceeded its %s timeout", step.Kind, step.Timeout)
	case failed != nil:
		return errs, "", failed
	case timedOut:
		return errs, StatusTimedOut, nil
	}
	return errs, StatusSucceeded, nil
}

// index is the item's position for a step inside a forEach, and nil elsewhere.
func (sc *scope) index() *int {
	if sc.item == nil {
		return nil
	}
	return &sc.item.index
}

// childID is the start of a step's child workflow IDs. Inside a forEach it names the
// forEach and the index, so each item's children are distinct. In a graph run it ends with
// the stage's visit, so a revisit starts new children (TestEachVisitHasItsOwnIDs).
func (r *runner) childID(sc *scope, step string) string {
	id := fmt.Sprintf("%s/s/%s", r.id, step)
	if sc.item != nil {
		id = fmt.Sprintf("%s/s/%s/%d/s/%s", r.id, sc.item.forEach, sc.item.index, step)
	}
	if sc.visit > 0 {
		id += fmt.Sprintf("/v%d", sc.visit)
	}
	return id
}
