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
func (sc *scope) fork(it *item, deadline time.Time) *scope {
	return &scope{steps: maps.Clone(sc.steps), item: it, deadline: deadline, visit: sc.visit}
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
func (sc *scope) result(name string) StepResult {
	if sr, ok := sc.steps[name]; ok {
		return sr
	}
	return StepResult{Status: StatusSkipped, Output: map[string]any{}}
}

// parallel runs each branch in its own coroutine. Each branch writes only its own scope,
// and the inner steps' results join the parent's once every branch has ended.
func (r *runner) parallel(ctx workflow.Context, sc *scope, step ir.Step) (StepResult, error) {
	p := step.Parallel
	deadline := workflow.Now(ctx).Add(step.Timeout)
	scopes := make([]*scope, len(p.Branches))
	for i := range scopes {
		scopes[i] = sc.fork(nil, deadline)
	}
	_, err := fanOut(ctx, step, len(p.Branches), len(p.Branches), p.ContinueOnFailure, nil, func(ctx workflow.Context, i int) error {
		return r.runSteps(ctx, scopes[i], p.Branches[i])
	})
	for i, branch := range p.Branches {
		for _, s := range branch {
			sc.steps[s.Name] = scopes[i].result(s.Name)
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
	return StepResult{Status: StatusSucceeded, Output: map[string]any{}}, nil
}

// forEach runs the body once per item, at most Concurrency at once, and outputs every
// item's result in item order, whatever order they finished in.
func (r *runner) forEach(ctx workflow.Context, sc *scope, step ir.Step, items []any) (StepResult, error) {
	f := step.ForEach
	deadline := workflow.Now(ctx).Add(step.Timeout)
	scopes := make([]*scope, len(items))
	for i, v := range items {
		scopes[i] = sc.fork(&item{forEach: step.Name, index: i, value: v}, deadline)
	}
	// The forEach's timer bounds the subscribes too. Runs from before it did subscribe first.
	subscribe := func(ctx workflow.Context) error { return r.subscribeItems(ctx, step, scopes) }
	early := len(items) > 0 && slices.ContainsFunc(f.Steps, func(s ir.Step) bool { return s.Kind == ir.KindWaitEvent && s.WaitEvent.Early })
	if !early || workflow.GetVersion(ctx, "foreach-timeout-subscribes", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		if err := subscribe(ctx); err != nil {
			return StepResult{}, err
		}
		subscribe = nil
	}
	size := 0
	errs, err := fanOut(ctx, step, len(items), f.Concurrency, f.ContinueOnFailure, subscribe, func(ctx workflow.Context, i int) error {
		err := r.runSteps(ctx, scopes[i], f.Steps)
		size += itemSize(f.Steps, items[i], scopes[i])
		if ferr := r.fits(ctx, size-r.sizes[step.Name]); ferr != nil {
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
	r.keep(step.Name, size)
	out := make([]any, len(items))
	for i, isc := range scopes {
		steps := map[string]any{}
		for _, s := range f.Steps {
			sr := isc.result(s.Name)
			steps[s.Name] = map[string]any{"status": string(sr.Status), "output": sr.Output}
		}
		out[i] = map[string]any{"item": items[i], "index": i, "status": string(outcome(errs[i])), "steps": steps}
	}
	return StepResult{Status: StatusSucceeded, Output: map[string]any{"items": out}}, nil
}

// itemSize is the JSON size of an item's value and its steps' outputs, as the run's result
// keeps them.
func itemSize(steps []ir.Step, value any, sc *scope) int {
	b, _ := json.Marshal(value)
	size := len(b)
	for _, s := range steps {
		size += keptSize(s.Kind, sc.result(s.Name).Output)
	}
	return size
}

// outcome is how an item ended. fanOut turns an item cancelled from outside the run into a
// failure, and fails itself on any other cancellation, so no item reads as canceled
// (TestAnItemCancelledFromOutsideFails).
func outcome(err error) StepStatus {
	if err != nil {
		return StatusFailed
	}
	return StatusSucceeded
}

// fanOut runs before, when it isn't nil, then body(0) to body(n-1), each in its own
// coroutine, at most limit at once, and returns once every one has ended. A failed before
// fails the fan-out (TestAFailedSubscribeStillDropsTheOthers). errs[i] is body i's error.
// Without keepGoing, the first failure cancels the bodies that are running and the ones not
// yet started, and fails the fan-out. A ResultTooLarge failure does so even with keepGoing
// (TestAResultFailsAsSoonAsItPassesTheLimit). The step's timeout cancels them all, before
// included (TestAForEachsTimeoutEndsItsEarlySubscribe), and a cancelled run does too. Either
// way the fan-out waits for the cancellations to finish, so no agent task outlives it
// (TestAFanOutTimeoutCancelsEverythingInside, TestCancellingARunCancelsItsFanOut).
func fanOut(ctx workflow.Context, step ir.Step, n, limit int, keepGoing bool, before func(workflow.Context) error, body func(workflow.Context, int) error) ([]error, error) {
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
			stops := !keepGoing || ErrorType(errs[i]) == ErrResultTooLarge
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
	cancel()
	cancelTimer()
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	if werr := workflow.Await(dctx, func() bool { return done == n && ready }); werr != nil {
		return errs, werr
	}
	switch {
	case err != nil:
		return errs, err
	case timedOut:
		return errs, finalError(ErrTimedOut, "%s exceeded its %s timeout", step.Kind, step.Timeout)
	case failed != nil:
		return errs, failed
	}
	return errs, nil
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
