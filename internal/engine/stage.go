package engine

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/temporal"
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
		// Each stage's first visit after a reply is free, so a discussion takes no visit from
		// the rest of the graph (TestADiscussionTakesNoVisits).
		if r.replies > 0 && !r.visited[name] {
			r.visited[name] = true
			r.free[name]++
		}
		if sr.Visits-r.free[name] >= st.MaxVisits {
			err := finalError(ErrMaxVisits, "step %s: the stage has used its maxVisits of %d", name, st.MaxVisits)
			r.record(ctx, top, st.Step, workflow.Now(ctx), StepResult{}, err)
			return err
		}
		if !ran {
			sr = pending(st.Step)
		}
		sr.Visits++
		top.steps[name], top.visit = sr, sr.Visits
		for leaf := range ir.Leaves([]ir.Step{st.Step}) {
			if leaf.Name != name {
				delete(top.steps, leaf.Name)
				r.keep(leaf.Name, 0)
			}
		}
		err := r.runSteps(ctx, top, []ir.Step{st.Step})
		done := top.steps[name]
		done.Visits = sr.Visits
		top.steps[name] = done
		if err != nil {
			return err
		}
		if done.Status == StatusReplied {
			name = st.Approval.DiscussWith
			r.replies++
			r.visited = map[string]bool{}
			if r.free == nil {
				r.free = map[string]int{}
			}
			r.moved(Transition{From: st.Name, To: name, RepliedTask: r.repliedTask})
			continue
		}
		next, err := evaluate(ctx, evalNext, nextInput{Next: st.Next, Vars: r.vars(top)})
		if err != nil {
			err = expressionFailed("step "+name, err)
		} else if next.Err != "" {
			err = finalError(ErrExpression, "step %s: %s", name, next.Err)
		}
		if err != nil {
			// The step's own end is counted already, so a cancel counts nothing more.
			if !temporal.IsCanceledError(err) {
				r.record(ctx, top, st.Step, workflow.Now(ctx), StepResult{}, err)
			}
			return err
		}
		r.moved(Transition{From: name, To: next.To})
		name = next.To
	}
	return nil
}

func pending(step ir.Step) StepResult {
	return StepResult{Status: StatusPending, Output: emptyOutput(step)}
}

// stageVars adds a graph run's stage variables. A stage, or a step in a stage's parallel,
// that hasn't run reads as pending, and each stage has visits.
func (r *runner) stageVars(sc *scope, steps map[string]any) {
	for _, st := range r.in.Definition.Stages {
		for leaf := range ir.Leaves([]ir.Step{st.Step}) {
			if _, ok := steps[leaf.Name]; !ok {
				steps[leaf.Name] = map[string]any{"status": string(StatusPending), "output": emptyOutput(leaf)}
			}
		}
		sr, ok := sc.steps[st.Name]
		if !ok {
			sr = pending(st.Step)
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

// chooseNext takes the first transition whose when is true or left out. The CRD
// requires the last to leave it out (TestCRDValidation).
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
