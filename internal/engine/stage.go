package engine

import (
	"context"
	"fmt"
	"slices"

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
	r.free = map[string]int{}
	worked := map[string]StepResult{}
	replied, before := "", StepResult{}
	for name := r.in.Definition.Start; ; {
		if m := r.interrupts(name); m != nil {
			// No stage starts and no run ends past a message (TestAMessageGoesToTheReceiverBeforeTheNextStage,
			// TestAMessageGoesToTheReceiverBeforeTheEnd).
			if name != ir.End {
				replied, before = name, r.resultOf(top, stages[name].Step)
				r.replace(top, stages[name].Step, StepResult{Status: StatusReplied, Output: repliedOutput(stages[name].Step, *m)})
				r.end(ctx, name, StatusReplied)
			}
			name = r.sendBack(name, false)
		}
		if name == ir.End {
			return nil
		}
		st := stages[name]
		if r.owes == name && r.messages.owed() {
			// The agent answers for work that an if skipped since, its own or another's, so that work's results are
			// back (TestAnAnswerAfterASkipKeepsTheResult, TestAMessageAtStuckInTheReviewLoop).
			for _, other := range r.in.Definition.Stages {
				if had, ok := worked[other.Name]; ok && top.steps[other.Name].Status == StatusSkipped {
					r.replace(top, other.Step, had)
				}
			}
		}
		sr := r.resultOf(top, st.Step)
		free := r.free[name]
		r.pass(name, sr.Visits > 0)
		r.reopens = nil
		switch {
		case r.asked != nil && r.asked.stage == name:
			r.reopens, r.asked = r.asked, nil
		case r.free[name] == free:
			// Any other stage starting, an approval included, ends the reading (TestTheRunStopsReadingWhenAnotherStageStarts).
			r.asked = nil
		}
		if sr.Visits-r.free[name] >= st.MaxVisits {
			err := finalError(ErrMaxVisits, "step %s: the stage has used its maxVisits of %d", name, st.MaxVisits)
			r.record(ctx, top, st.Step, workflow.Now(ctx), StepResult{}, err)
			r.end(ctx, name, StatusFailed)
			return err
		}
		earlier := sr
		sr.Visits++
		top.steps[name], top.visit = sr, sr.Visits
		r.dropInner(top, st.Step)
		if r.answering {
			// The person was told that the agent gets the message (TestAnIfDoesNotSkipAnAnswer).
			st.If = ""
		}
		if err := r.runSteps(ctx, top, []ir.Step{st.Step}); err != nil {
			return err
		}
		r.answering = false
		if top.steps[name].Status == StatusSkipped && earlier.Status == StatusSucceeded {
			worked[name] = earlier
		}
		if sr := top.steps[name]; sr.Status == StatusReplied {
			replied, before = name, earlier
			name = r.sendBack(name, true)
			if sr.asked != nil {
				r.asked = sr.asked
			}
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
				r.end(ctx, name, StatusFailed)
			}
			return err
		}
		// Only the visit that a message caused reads replied, so a stage never takes an old one for new. After
		// it, the stage has the result that it had before the message (TestRepliedLastsForOneVisit).
		if replied != "" {
			r.replace(top, stages[replied].Step, before)
			replied = ""
		}
		if st.Kind == ir.KindWaitEvent && top.steps[name].Status == StatusSucceeded && r.interrupts(next.To) != nil {
			// The stage that would act on the events doesn't start, so the wait's next visit returns them again
			// (TestAMessageGivesTheEventsBack).
			r.giveBack(name, top.steps[name].Output)
			r.replace(top, st.Step, StepResult{Status: StatusReplied, Output: emptyOutput(st.Step)})
			r.row(name).Report = ""
			r.end(ctx, name, StatusReplied)
			replied, before = name, earlier
			name = r.sendBack(name, true)
			continue
		}
		name = next.To
	}
}

// resultOf is the result of a stage's latest visit, or a pending one.
func (r *runner) resultOf(top *scope, step ir.Step) StepResult {
	if sr, ok := top.steps[step.Name]; ok {
		return sr
	}
	return pending(step)
}

// replace gives a stage a result that isn't its latest visit's.
func (r *runner) replace(top *scope, step ir.Step, sr StepResult) {
	sr.Visits = top.steps[step.Name].Visits
	top.steps[step.Name] = sr
}

// dropInner forgets the results of the steps in a stage.
func (r *runner) dropInner(top *scope, step ir.Step) {
	for leaf := range ir.Leaves([]ir.Step{step}) {
		if leaf.Name != step.Name {
			delete(top.steps, leaf.Name)
		}
	}
}

// takes says whether step's agent takes messages.
func (r *runner) takes(step string) bool {
	to := r.in.Definition.MessagesTo
	return to == nil || slices.Contains(to, step)
}

// messagesTo is the stage that a message sends the run back to from stage, which may be ir.End. It is ""
// for a stage that takes messages itself, before the first such stage started, and once the history has no
// room for it.
func (r *runner) messagesTo(stage string) string {
	if r.historyFull || slices.Contains(r.in.Definition.MessagesTo, stage) {
		return ""
	}
	return r.receiver
}

// interrupts is the first message that sends the run back from stage, or nil.
func (r *runner) interrupts(stage string) *QueuedMessage {
	if r.messagesTo(stage) == "" {
		return nil
	}
	return r.messages.undiscussed()
}

// sendBack is the stage that the run goes to from stage, for the messages that wait. ended says that they
// ended a visit of stage, and not that they kept one from starting.
func (r *runner) sendBack(stage string, ended bool) string {
	// A run that is on its way back already still has to get there.
	if r.back == "" {
		r.back, r.backEnded = stage, ended
	}
	r.passed, r.answering = map[string]bool{}, true
	r.owes, r.messages.discussed = r.receiver, r.messages.accepted
	return r.receiver
}

// pass makes the visit of stage that starts now free when it is the stage's first since a message sent the
// run back, until the run is back where it was. So a message uses up no limit (TestMessagesUseUpNoVisits),
// and a round that the agents add counts (TestARoundAfterAMessageCounts). visited says whether the stage ran
// before, because its first visit in the run counts (TestTheFirstVisitCounts).
func (r *runner) pass(stage string, visited bool) {
	if r.back == "" {
		return
	}
	if visited && !r.passed[stage] && (stage != r.back || r.backEnded) {
		r.free[stage]++
	}
	r.passed[stage] = true
	if stage == r.back {
		r.back = ""
	}
}

// repliedOutput is the output of a stage that m ended.
func repliedOutput(step ir.Step, m QueuedMessage) map[string]any {
	if step.Kind == ir.KindApproval {
		return approvalOutput(Decision{Responder: m.From, Replied: true})
	}
	return emptyOutput(step)
}

func pending(step ir.Step) StepResult {
	return StepResult{Status: StatusPending, Output: emptyOutput(step)}
}

// stageVars adds a graph run's stage variables. A stage, or a step in a stage's parallel,
// that hasn't run reads as pending, and each stage has visits, without the free ones.
func (r *runner) stageVars(sc *scope, steps map[string]any) {
	for _, st := range r.in.Definition.Stages {
		for leaf := range ir.Leaves([]ir.Step{st.Step}) {
			if _, ok := steps[leaf.Name]; !ok {
				steps[leaf.Name] = map[string]any{"status": string(StatusPending), "output": emptyOutput(leaf)}
			}
		}
		sr := r.resultOf(sc, st.Step)
		steps[st.Name] = map[string]any{"status": string(sr.Status), "output": sr.Output, "visits": sr.Visits - r.free[st.Name]}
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
