package compiler

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// shortcut: nothing continues a long run as new, so a run's history holds every visit of
// every stage. eventsPerVisit is the most one forEach item of the release review's three
// steps costs, and ir.MaxItems is set from it. Counting it per step overcounts.
// maxGraphEvents is ir.MaxItems such items, under Temporal's 10,240-event warning. Upgrade to continue-as-new when a graph needs more visits.
// maxStages is the most stages the budget admits, at one visit of one step each.
const (
	eventsPerVisit = 40
	maxGraphEvents = 8000
	maxStages      = maxGraphEvents / eventsPerVisit
	maxNext        = 50
)

// stageName is the CRD's pattern for a step name, which a stage's key must match too.
var stageName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)

// graph lowers the stages of a workflow that runs as a graph, and returns them with the
// steps its output may read. A stage reads itself and the stages with a path to it.
func (l *lowerer) graph(spec *v1alpha1.WorkflowSpec) ([]ir.Stage, map[string]bool, error) {
	var errs []error
	if len(spec.Steps) > 0 {
		errs = append(errs, errors.New("set exactly one of steps or stages"))
	}
	if _, ok := spec.Stages[spec.Start]; !ok {
		errs = append(errs, fmt.Errorf("start %q is not a stage", spec.Start))
	}
	names := slices.Sorted(maps.Keys(spec.Stages))
	l.stages = make(map[string]bool, len(names))
	for _, name := range names {
		l.stages[name] = true
	}
	edges, reverse := map[string][]string{}, map[string][]string{}
	for _, name := range names {
		for i, t := range spec.Stages[name].Next {
			if _, ok := spec.Stages[t.To]; !ok && t.To != ir.End {
				errs = append(errs, fmt.Errorf("stage %q: next[%d].to %q is not a stage or %s", name, i, t.To, ir.End))
			}
			edges[name] = append(edges[name], t.To)
			reverse[t.To] = append(reverse[t.To], name)
		}
	}
	// A run may end with no message, and an answer goes back to the approval through next. So
	// both need a path without discussWith.
	ending := reach([]string{ir.End}, reverse)
	answered := map[string]bool{}
	for _, name := range names {
		if a := spec.Stages[name].Approval; a != nil && a.DiscussWith != "" {
			answered[name] = reach(reverse[name], reverse)[a.DiscussWith]
		}
	}
	for name := range answered {
		with := spec.Stages[name].Approval.DiscussWith
		edges[name] = append(edges[name], with)
		reverse[with] = append(reverse[with], name)
	}
	reached := reach([]string{spec.Start}, edges)
	inner := map[string][]string{}
	all := map[string]bool{}
	for _, name := range names {
		all[name] = true
		if p := spec.Stages[name].Parallel; p != nil {
			for _, b := range p.Branches {
				for _, s := range b.Steps {
					inner[name] = append(inner[name], s.Name)
					all[s.Name] = true
				}
			}
		}
	}

	var stages []ir.Stage
	for _, name := range names {
		st := spec.Stages[name]
		before := reach(reverse[name], reverse)
		stage, err := l.stage(name, st, before, inner)
		if err != nil {
			errs = append(errs, fmt.Errorf("stage %q: %w", name, err))
		}
		if a := st.Agent; a != nil && a.ContinueFrom != "" {
			from := spec.Stages[a.ContinueFrom].Agent
			switch {
			case from == nil || !before[a.ContinueFrom]:
				errs = append(errs, fmt.Errorf("stage %q: continueFrom %q is not an agent stage with a path to this one", name, a.ContinueFrom))
			case from.AgentRef.Name != a.AgentRef.Name:
				errs = append(errs, fmt.Errorf("stage %q: continueFrom %q runs agent %s, and a conversation continues only on the agent that began it, here %s", name, a.ContinueFrom, from.AgentRef.Name, a.AgentRef.Name))
			}
		}
		if a := st.Approval; a != nil && a.DiscussWith != "" {
			if spec.Stages[a.DiscussWith].Agent == nil || !answered[name] {
				errs = append(errs, fmt.Errorf("stage %q: discussWith %q is not an agent stage with a path to this one", name, a.DiscussWith))
			}
		}
		switch {
		case name == ir.End:
			errs = append(errs, fmt.Errorf("stage %q: %s ends the run, so no stage may be named %s", name, ir.End, ir.End))
		case !stageName.MatchString(name):
			errs = append(errs, fmt.Errorf("stage %q: a stage name must match %s", name, stageName))
		case !reached[name]:
			errs = append(errs, fmt.Errorf("stage %q: no path from start %q reaches it", name, spec.Start))
		case !ending[name]:
			errs = append(errs, fmt.Errorf("stage %q: no path from it reaches %s", name, ir.End))
		}
		stages = append(stages, stage)
	}
	return stages, all, errors.Join(errs...)
}

// budget refuses stages that could outgrow a run's history, or that have more stages,
// transitions or visits than the CRD allows. It reads only the spec, so its cost is linear
// in the spec's size, and Compile calls it before the graph checks, whose cost grows faster
// (TestBudgetRefusesBeforeTheGraphChecks).
func budget(stages map[string]v1alpha1.Stage) error {
	if n := len(stages); n > maxStages {
		return fmt.Errorf("the workflow has %d stages, and at most %d fit in a run's history; each stage adds at least %d events, and a run holds at most %d", n, maxStages, eventsPerVisit, maxGraphEvents)
	}
	var errs []error
	events, replies, plus := 0, 0, ""
	for _, st := range stages {
		if st.Approval != nil && st.Approval.DiscussWith != "" {
			replies, plus = ir.MaxReplies, fmt.Sprintf(" plus the %d visits that discussWith adds to each stage", ir.MaxReplies)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(stages)) {
		st := stages[name]
		if len(st.Next) > maxNext {
			errs = append(errs, fmt.Errorf("stage %q: next has %d transitions, and a stage may have at most %d", name, len(st.Next), maxNext))
		}
		step := st.Step(name)
		perVisit := 0
		for _, leaf := range step.Leaves() {
			attempts := 1
			if leaf.Agent != nil && leaf.Retry != nil {
				// min keeps a huge maxAttempts from overflowing the sum
				// (TestHistoryBudgetCountsEveryAgentAttempt). Past 200 the budget fails anyway.
				attempts = min(max(leaf.Retry.MaxAttempts, 1), maxGraphEvents)
			}
			perVisit += attempts
		}
		if st.Parallel != nil {
			// The CRD gives each branch a step, so an empty branch counts as one.
			perVisit = max(perVisit, len(st.Parallel.Branches))
		}
		if st.ForEach != nil {
			perVisit *= ir.MaxItems
		}
		if st.MaxVisits < 0 || st.MaxVisits > ir.MaxMaxVisits {
			errs = append(errs, fmt.Errorf("stage %q: maxVisits is %d, must be from 1 to %d", name, st.MaxVisits, ir.MaxMaxVisits))
			continue
		}
		events += (cmp.Or(st.MaxVisits, ir.DefaultMaxVisits) + replies) * eventsPerVisit * perVisit
	}
	if events > maxGraphEvents {
		errs = append(errs, fmt.Errorf("the stages may add about %d events to a run's history at their maxVisits%s, %d per step visit or agent attempt and %d items per forEach visit, and a run holds at most %d; lower maxVisits or retry.maxAttempts", events, plus, eventsPerVisit, ir.MaxItems, maxGraphEvents))
	}
	return errors.Join(errs...)
}

// stage lowers one stage that runs after the stages in before. inner holds the names of the
// steps in each stage's parallel, which later stages read by name.
func (l *lowerer) stage(name string, st v1alpha1.Stage, before map[string]bool, inner map[string][]string) (ir.Stage, error) {
	seen := map[string]bool{name: true}
	for b := range before {
		seen[b] = true
		if b != name {
			for _, s := range inner[b] {
				seen[s] = true
			}
		}
	}
	step, err := l.step(st.Step(name), seen)
	errs := []error{err}
	// No wait in a stage subscribes when the run starts (TestAWaitInAStageNeverSubscribesEarly).
	for leaf := range ir.Leaves([]ir.Step{step}) {
		if leaf.WaitEvent != nil {
			leaf.WaitEvent.Early = false
		}
		if leaf.Agent != nil && leaf.Agent.ContinueFrom != "" && leaf.Name != name {
			errs = append(errs, fmt.Errorf("step %q: continueFrom is allowed only on a stage's agent step", leaf.Name))
		}
		if leaf.Approval != nil && leaf.Approval.DiscussWith != "" && leaf.Name != name {
			errs = append(errs, fmt.Errorf("step %q: discussWith is allowed only on a stage's approval step", leaf.Name))
		}
	}
	if a := st.Agent; a != nil && a.AskFirst != nil && a.AskFirst.Step == name && !before[name] {
		errs = append(errs, notBefore(name))
	}
	stage := ir.Stage{Step: step, MaxVisits: cmp.Or(st.MaxVisits, ir.DefaultMaxVisits)}
	for _, s := range inner[name] {
		seen[s] = true
	}
	errs = append(errs, l.report(st.Report, seen))
	for i, t := range st.Next {
		if t.When == "" && i < len(st.Next)-1 {
			errs = append(errs, fmt.Errorf("next[%d] has no when, so the transitions after it never run; only the last may leave out when", i))
		}
		if t.When != "" {
			if err := expr.Check(t.When, l.hide(expr.StepScope(seen))); err != nil {
				errs = append(errs, fmt.Errorf("next[%d].when: %w", i, err))
			}
		}
		stage.Next = append(stage.Next, ir.Transition{When: t.When, To: t.To})
	}
	return stage, errors.Join(errs...)
}

func reach(from []string, edges map[string][]string) map[string]bool {
	seen := map[string]bool{}
	from = slices.Clone(from)
	for len(from) > 0 {
		n := from[len(from)-1]
		from = from[:len(from)-1]
		if !seen[n] {
			seen[n] = true
			from = append(from, edges[n]...)
		}
	}
	return seen
}
