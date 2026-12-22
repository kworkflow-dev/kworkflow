package engine

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// runGraph runs the stages from Start until a transition goes to End. Each visit runs the
// stage's step as runSteps runs a step, then picks the next stage in a local activity, so
// history records every choice.
func (r *runner) runGraph(ctx workflow.Context, top *scope) error {
	stages := map[string]ir.Stage{}
	for _, st := range r.in.Definition.Stages {
		stages[st.Name] = st
	}
	for name := r.in.Definition.Start; name != ir.End; {
		st := stages[name]
		sr, ran := top.steps[name]
		if sr.Visits >= st.MaxVisits {
			return finalError(ErrMaxVisits, "step %s: the stage has run %d times, its maxVisits", name, st.MaxVisits)
		}
		if !ran {
			sr = pending()
		}
		sr.Visits++
		top.steps[name], top.visit = sr, sr.Visits
		for leaf := range ir.Leaves([]ir.Step{st.Step}) {
			if leaf.Name != name {
				delete(top.steps, leaf.Name)
				// A run recorded before this version counts the last visit's sizes
				// (TestARevisitCountsOnlyThisVisitsResults).
				if r.sizes[leaf.Name] != 0 && workflow.GetVersion(ctx, forgetRevisitedSizes, workflow.DefaultVersion, 1) == 1 {
					r.keep(leaf.Name, 0)
				}
			}
		}
		err := r.runSteps(ctx, top, []ir.Step{st.Step})
		done := top.steps[name]
		done.Visits = sr.Visits
		top.steps[name] = done
		if err != nil {
			return err
		}
		next, err := evaluate(ctx, r, evalNext, nextInput{Next: st.Next, Vars: r.vars(top)})
		if err != nil {
			return expressionFailed("step "+name, err)
		}
		if next.Err != "" {
			return finalError(ErrExpression, "step %s: %s", name, next.Err)
		}
		r.moved(name, next.To)
		name = next.To
	}
	return nil
}

const forgetRevisitedSizes = "forget-revisited-sizes"

func pending() StepResult {
	return StepResult{Status: StatusPending, Output: map[string]any{}}
}

// stageVars adds a graph run's stage variables. A stage, or a step in a stage's parallel,
// that hasn't run reads as pending, and each stage has visits.
func (r *runner) stageVars(sc *scope, steps map[string]any) {
	for _, st := range r.in.Definition.Stages {
		for leaf := range ir.Leaves([]ir.Step{st.Step}) {
			if _, ok := steps[leaf.Name]; !ok {
				steps[leaf.Name] = map[string]any{"status": string(StatusPending), "output": map[string]any{}}
			}
		}
		sr, ok := sc.steps[st.Name]
		if !ok {
			sr = pending()
		}
		steps[st.Name] = map[string]any{"status": string(sr.Status), "output": sr.Output, "visits": sr.Visits}
	}
}

type nextInput struct {
	Next []ir.Transition
	Vars map[string]any
}

// chosen is the stage a transition goes to, or End.
type chosen struct {
	To string
	failure
}

func evalNext(ctx context.Context, in nextInput) (chosen, error) {
	out := chooseNext(ctx, in.Next, in.Vars)
	return out, out.attemptError()
}

// chooseNext takes the first transition whose when is true or left out. The compiler
// requires the last to leave it out (TestCompileGraphErrors).
func chooseNext(ctx context.Context, next []ir.Transition, vars map[string]any) chosen {
	var out chosen
	b := expr.NewBudget(ctx)
	for i, t := range next {
		if t.When == "" {
			out.To = t.To
			return out
		}
		ok, err := b.Bool(t.When, vars)
		if err != nil {
			out.fail(fmt.Sprintf("next[%d].when", i), err)
			return out
		}
		if ok {
			out.To = t.To
			return out
		}
	}
	out.Err = "no transition was taken"
	return out
}
