package compiler

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

var update = flag.Bool("update", false, "rewrite testdata/review-loop.json")

const reviewLoop = "testdata/review-loop.yaml"

func loop(t *testing.T) *v1alpha1.Workflow {
	t.Helper()
	docs := documents(t, reviewLoop)
	return decode[v1alpha1.Workflow](t, reviewLoop, docs[0].raw)
}

// TestReviewLoopCompiles pins the compiled review loop in testdata/review-loop.json. Run
// with -update to rewrite it after a deliberate change.
func TestReviewLoopCompiles(t *testing.T) {
	def, err := Compile(loop(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.MarshalIndent(def, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	const golden = "testdata/review-loop.json"
	if *update {
		if err := os.WriteFile(golden, append(got, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(append(got, '\n'), want) {
		t.Errorf("the compiled review loop differs from %s; rerun with -update if the change is deliberate:\n%s", golden, got)
	}

	var names []string
	for _, s := range def.Stages {
		names = append(names, s.Name)
	}
	if def.Version != ir.GraphVersion || def.Start != "implement" || def.Steps != nil || strings.Join(names, ",") != "approve,ci,implement,review,stuck" {
		t.Errorf("start %q, steps %v, stages %v: want start implement, no steps, stages sorted by name", def.Start, def.Steps, names)
	}
	approve, implement, review := def.Stages[0], def.Stages[2], def.Stages[3]
	if approve.MaxVisits != ir.DefaultMaxVisits || implement.MaxVisits != 6 || review.MaxVisits != 5 {
		t.Errorf("maxVisits: approve %d, implement %d, review %d", approve.MaxVisits, implement.MaxVisits, review.MaxVisits)
	}
	if implement.Agent.ContinueFrom != "implement" {
		t.Errorf("continueFrom = %q", implement.Agent.ContinueFrom)
	}
}

func TestAWaitInAStageNeverSubscribesEarly(t *testing.T) {
	wf := loop(t)
	ci := wf.Spec.Stages["ci"]
	ci.WaitEvent.Correlation.Value = "${{ input.repo }}"
	wf.Spec.Stages["ci"] = ci
	ci.Parallel, ci.WaitEvent = &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
		{Steps: []v1alpha1.LeafStep{{Name: "ciA", WaitEvent: ci.WaitEvent}}},
		{Steps: []v1alpha1.LeafStep{{Name: "ciB", WaitEvent: ci.WaitEvent}}},
	}}, nil
	ci.Next = []v1alpha1.Transition{{To: "ci"}}
	wf.Spec.Stages["ci2"] = ci
	wf.Spec.Stages["implement"].Next[1].To = "ci2"
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	for leaf := range ir.Leaves(def.AllSteps()) {
		if leaf.WaitEvent != nil && leaf.WaitEvent.Early {
			t.Errorf("wait %q subscribes when the run starts, but each visit of a stage must wait for a new event", leaf.Name)
		}
	}
}

// TestStageScope checks that a stage reads itself and the stages with a path to it.
func TestStageScope(t *testing.T) {
	// approve ends the run, so only approve and the stages after it would read it.
	approveEnds := func(w *v1alpha1.Workflow) { w.Spec.Stages["approve"].Next[1].To = "end" }
	tests := []struct {
		name   string
		mutate func(*v1alpha1.Workflow)
		want   string
	}{
		{"a stage reads itself", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["ci"]
			s.If = "steps.ci.status != 'succeeded'"
			w.Spec.Stages["ci"] = s
		}, ""},
		{"a stage reads a stage that loops back to it", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"].Agent.Message = "${{ steps.approve.output.comment }}"
		}, ""},
		{"a when reads its stage's output", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["implement"]
			s.Next = []v1alpha1.Transition{{When: "has(steps.implement.output.data.sha)", To: "ci"}, {To: "stuck"}}
			w.Spec.Stages["implement"] = s
		}, ""},
		{"a stage reads a stage with no path to it", func(w *v1alpha1.Workflow) {
			approveEnds(w)
			w.Spec.Stages["implement"].Agent.Message = "${{ steps.approve.output.comment }}"
		}, `stage "implement": message: "steps.approve.output.comment": steps.approve is not an earlier step`},
		{"a when reads a stage with no path to it", func(w *v1alpha1.Workflow) {
			approveEnds(w)
			w.Spec.Stages["review"].Next[0].When = "steps.approve.output.approved"
		}, `stage "review": next[0].when: steps.approve is not an earlier step`},
		{"a stage reads an unknown step", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["review"].Agent.Message = "${{ steps.nope.output }}"
		}, "steps.nope is not an earlier step"},
		{"output reads an unknown step", func(w *v1alpha1.Workflow) { w.Spec.Output["x"] = "${{ steps.nope.output }}" }, `output "x": `},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wf := loop(t)
			tt.mutate(wf)
			_, err := Compile(wf, 0)
			switch {
			case tt.want == "" && err != nil:
				t.Fatal(err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

// TestVisitsScope checks that a step result has visits only on a stage, and that every
// expression of a stage workflow can read them.
func TestVisitsScope(t *testing.T) {
	parallel := func(w *v1alpha1.Workflow) {
		r := w.Spec.Stages["review"]
		r.Agent = nil
		r.Parallel = &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
			{Steps: []v1alpha1.LeafStep{{Name: "security", Agent: &v1alpha1.AgentStep{
				AgentRef: v1alpha1.LocalRef{Name: "reviewer"},
				Message:  "Round ${{ steps.review.visits }}."}}}},
			{Steps: []v1alpha1.LeafStep{{Name: "style", Agent: &v1alpha1.AgentStep{
				AgentRef: v1alpha1.LocalRef{Name: "reviewer"},
				Message:  "Style."}}}},
		}}
		w.Spec.Stages["review"] = r
	}
	tests := []struct {
		name   string
		mutate func(*v1alpha1.Workflow)
		want   string
	}{
		{"a stage reads its own visits in an if", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["implement"]
			s.If = "steps.implement.visits > 1"
			w.Spec.Stages["implement"] = s
		}, ""},
		{"a stage reads its own visits in a template", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["implement"]
			s.Agent.Message += " This is round ${{ steps.implement.visits }}."
			w.Spec.Stages["implement"] = s
		}, ""},
		{"a when reads its stage's visits", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["review"]
			s.Next[0].When = "steps.review.visits >= 3"
			w.Spec.Stages["review"] = s
		}, ""},
		{"an approval title reads its stage's visits", func(w *v1alpha1.Workflow) {
			a := w.Spec.Stages["approve"]
			a.Approval.Title = "Merge? Round ${{ steps.approve.visits }}"
			w.Spec.Stages["approve"] = a
		}, ""},
		{"a step in a stage's parallel reads the stage's visits", parallel, ""},
		{"a later stage reads an earlier stage's visits", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["review"].Agent.Message = "Round ${{ steps.implement.visits }}."
		}, ""},
		{"an output reads a stage's visits", func(w *v1alpha1.Workflow) {
			w.Spec.Output["visits"] = "${{ steps.implement.visits }}"
		}, ""},
		{"a wait reads its stage's visits in a value and a filter", func(w *v1alpha1.Workflow) {
			c := w.Spec.Stages["ci"]
			c.WaitEvent.Correlation.Value = "${{ input.repo + '@' + steps.ci.visits }}"
			c.WaitEvent.Filter = "steps.ci.visits > 1"
			w.Spec.Stages["ci"] = c
		}, ""},
		{"a misspelled field in a when", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["implement"]
			s.Next[0].When = "steps.implement.vists >= 5"
			w.Spec.Stages["implement"] = s
		}, `stage "implement": next[0].when: steps.implement has no field vists (only status, output and, on a stage, visits)`},
		{"visits on a step in a stage's parallel", func(w *v1alpha1.Workflow) {
			parallel(w)
			w.Spec.Stages["review"].Next[0].When = "steps.security.visits > 1"
		}, "steps.security.visits: only a stage has visits"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wf := loop(t)
			tt.mutate(wf)
			_, err := Compile(wf, 0)
			switch {
			case tt.want == "" && err != nil:
				t.Fatal(err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

// TestVisitsInAForEachStage checks that a forEach stage's items and body read its own
// visits. One visit of 200 items is the budget's whole limit, so the stage stands alone.
func TestVisitsInAForEachStage(t *testing.T) {
	fan := func(items, message string) *v1alpha1.Workflow {
		wf := &v1alpha1.Workflow{}
		wf.Spec.Start, wf.Spec.Stages = "fan", map[string]v1alpha1.Stage{"fan": {
			ForEach: &v1alpha1.ForEachStep{Items: items, Steps: []v1alpha1.LeafStep{{Name: "each",
				Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: message}}}},
			Next:      []v1alpha1.Transition{{To: ir.End}},
			MaxVisits: 1,
		}}
		return wf
	}
	if _, err := Compile(fan("${{ input.prs }}", "Review ${{ item }} on visit ${{ steps.fan.visits }}."), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := Compile(fan("${{ steps.fan.visits }}", "Review ${{ item }}."), 0); err != nil {
		t.Fatal(err)
	}
}

// TestStageScopeOfAParallel checks that a later stage reads a parallel's inner steps by
// name, and that a branch never reads its sibling, though the stage loops back to itself.
func TestStageScopeOfAParallel(t *testing.T) {
	agent := func(name, msg string) v1alpha1.LeafStep {
		return v1alpha1.LeafStep{Name: name, Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: msg}}
	}
	build := func(security, summary string) *v1alpha1.Workflow {
		wf := loop(t)
		review := wf.Spec.Stages["review"]
		review.Agent = nil
		review.Parallel = &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
			{Steps: []v1alpha1.LeafStep{agent("security", security)}},
			{Steps: []v1alpha1.LeafStep{agent("style", "Review")}},
		}}
		review.Next[0].When = "steps.security.output.text != ''"
		wf.Spec.Stages["review"] = review
		wf.Spec.Stages["approve"].Approval.Title = summary
		return wf
	}
	if _, err := Compile(build("Review", "${{ steps.security.output.text }}"), 0); err != nil {
		t.Fatal(err)
	}
	_, err := Compile(build("${{ steps.style.output.text }}", "ok?"), 0)
	if err == nil || !strings.Contains(err.Error(), "steps.style is not an earlier step") {
		t.Errorf("a branch reads its sibling: %v", err)
	}
}

func TestCompileGraphErrors(t *testing.T) {
	notify := v1alpha1.Stage{
		Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "notifier"}, Message: "Merged"},
		Next:  []v1alpha1.Transition{{To: "end"}},
	}
	tests := []struct {
		name   string
		mutate func(*v1alpha1.Workflow)
		want   string
	}{
		{"to names no stage", func(w *v1alpha1.Workflow) { w.Spec.Stages["ci"].Next[1].To = "reviews" }, `stage "ci": next[1].to "reviews" is not a stage or end`},
		{"start names no stage", func(w *v1alpha1.Workflow) { w.Spec.Start = "plan" }, `start "plan" is not a stage`},
		{"a stage named end", func(w *v1alpha1.Workflow) { w.Spec.Stages["end"] = notify }, `stage "end": end ends the run, so no stage may be named end`},
		{"a stage name that is no identifier", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Next[0].To = "after-merge"
			w.Spec.Stages["after-merge"] = notify
		}, `stage "after-merge": a stage name must match`},
		{"continueFrom names a stage of another agent", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"].Agent.ContinueFrom = "review"
		}, `stage "implement": continueFrom "review" runs agent reviewer, and a conversation continues only on the agent that began it, here coder`},
		{"a transition with an empty when before another", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["ci"].Next[0].When = ""
		}, `stage "ci": next[0] has no when, so the transitions after it never run`},
		{"neither steps nor stages", func(w *v1alpha1.Workflow) {
			w.Spec.Start, w.Spec.Stages, w.Spec.Output = "", nil, nil
		}, "set exactly one of steps or stages"},
		{"a stage no path from start reaches", func(w *v1alpha1.Workflow) { w.Spec.Stages["notify"] = notify }, `stage "notify": no path from start "implement" reaches it`},
		{"a stage with no path to end", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Next[0].To = "notify"
			n := notify
			n.Next = []v1alpha1.Transition{{To: "notify"}}
			w.Spec.Stages["notify"] = n
		}, `stage "notify": no path from it reaches end`},
		{"continueFrom names a stage that is no agent", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"].Agent.ContinueFrom = "ci"
		}, `stage "implement": continueFrom "ci" is not an agent stage with a path to this one`},
		{"continueFrom names a stage with no path to this one", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Next[0].To = "notify"
			w.Spec.Stages["notify"] = notify
			w.Spec.Stages["implement"].Agent.ContinueFrom = "notify"
		}, `continueFrom "notify" is not an agent stage with a path to this one`},
		{"discussWith names a stage that is no agent", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Approval.DiscussWith = "ci"
		}, `stage "approve": discussWith "ci" is not an agent stage with a path to this one`},
		{"discussWith names a stage with no path to this one", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Approval.DiscussWith = "notify"
			w.Spec.Stages["notify"] = notify
		}, `stage "approve": discussWith "notify" is not an agent stage with a path to this one`},
		{"discussWith names no stage", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Approval.DiscussWith = "planner"
		}, `stage "approve": discussWith "planner" is not an agent stage`},
		{"an approval that only a reply leaves", func(w *v1alpha1.Workflow) {
			a := w.Spec.Stages["approve"]
			a.Approval.DiscussWith, a.Next = "review", []v1alpha1.Transition{{To: "approve"}}
			w.Spec.Stages["approve"] = a
		}, `stage "approve": no path from it reaches end`},
		{"an agent that gets back to the approval only through a reply", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Approval.DiscussWith = "notify"
			w.Spec.Stages["stuck"].Approval.DiscussWith = "implement"
			n := notify
			n.Next = []v1alpha1.Transition{{To: "stuck"}}
			w.Spec.Stages["notify"] = n
		}, `stage "approve": discussWith "notify" is not an agent stage with a path to this one`},
		{"discussWith inside a stage's parallel", func(w *v1alpha1.Workflow) {
			a := w.Spec.Stages["approve"]
			with := *a.Approval
			with.DiscussWith = "review"
			a.Approval, a.Parallel = nil, &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
				{Steps: []v1alpha1.LeafStep{{Name: "lead", Approval: &with}}},
				{Steps: []v1alpha1.LeafStep{{Name: "tell", Agent: notify.Agent}}},
			}}
			w.Spec.Stages["approve"] = a
		}, `step "lead": discussWith is allowed only on a stage's approval step`},
		{"onMissing without continueFrom", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["review"].Agent.OnMissing = v1alpha1.OnMissingFail
		}, `onMissing applies only to a step with continueFrom`},
		{"continueFrom names no stage", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"].Agent.ContinueFrom = "coder"
		}, `continueFrom "coder" is not an agent stage`},
		{"continueFrom inside a stage's parallel", func(w *v1alpha1.Workflow) {
			r := w.Spec.Stages["review"]
			a := *r.Agent
			a.ContinueFrom = "review"
			r.Agent, r.Parallel = nil, &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
				{Steps: []v1alpha1.LeafStep{{Name: "security", Agent: &a}}},
				{Steps: []v1alpha1.LeafStep{{Name: "style", Agent: r.Agent}}},
			}}
			w.Spec.Stages["review"] = r
		}, `step "security": continueFrom is allowed only on a stage's agent step`},
		{"a stage named like a step in a parallel", func(w *v1alpha1.Workflow) {
			r := w.Spec.Stages["review"]
			r.Agent, r.Parallel = nil, &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
				{Steps: []v1alpha1.LeafStep{{Name: "ci", Agent: notify.Agent}}},
				{Steps: []v1alpha1.LeafStep{{Name: "style", Agent: notify.Agent}}},
			}}
			w.Spec.Stages["review"] = r
		}, "the name is used by another step"},
		{"maxVisits over the CRD's maximum", func(w *v1alpha1.Workflow) {
			r := w.Spec.Stages["review"]
			r.MaxVisits = 51
			w.Spec.Stages["review"] = r
		}, `stage "review": maxVisits is 51, must be from 1 to 50`},
		{"next over the CRD's maximum", func(w *v1alpha1.Workflow) {
			c := w.Spec.Stages["ci"]
			for range maxNext - 1 {
				c.Next = slices.Insert(c.Next, 0, v1alpha1.Transition{When: "true", To: "review"})
			}
			w.Spec.Stages["ci"] = c
		}, `stage "ci": next has 51 transitions, and a stage may have at most 50`},
		{"steps and stages", func(w *v1alpha1.Workflow) { w.Spec.Steps = valid().Spec.Steps }, "set exactly one of steps or stages"},
		{"start without stages", func(w *v1alpha1.Workflow) {
			w.Spec.Stages, w.Spec.Output = nil, nil
			w.Spec.Steps = valid().Spec.Steps
			w.Spec.HumanPolicies = valid().Spec.HumanPolicies
		}, `start "implement" is not a stage`},
		{"more visits than a run's history holds", func(w *v1alpha1.Workflow) {
			for name, s := range w.Spec.Stages {
				s.MaxVisits = 50
				w.Spec.Stages[name] = s
			}
			w.Spec.Stages["approve"].Next[0].To = "notify"
			w.Spec.Stages["notify"] = notify
		}, "the stages may add about 10400 events to a run's history at their maxVisits"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wf := loop(t)
			tt.mutate(wf)
			_, err := Compile(wf, 0)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

// TestHistoryBudgetCountsEveryStepOfAStage checks the budget's edges: five stages at 40
// visits fit, and the same five with a parallel of two do not.
func TestHistoryBudgetCountsEveryStepOfAStage(t *testing.T) {
	wf := loop(t)
	for name, s := range wf.Spec.Stages {
		s.MaxVisits = 40
		wf.Spec.Stages[name] = s
	}
	if _, err := Compile(wf, 0); err != nil {
		t.Fatalf("5 stages at 40 visits are %d events, at the limit: %v", 5*40*eventsPerVisit, err)
	}
	r := wf.Spec.Stages["review"]
	r.Parallel = &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
		{Steps: []v1alpha1.LeafStep{{Name: "security", Agent: r.Agent}}},
		{Steps: []v1alpha1.LeafStep{{Name: "style", Agent: r.Agent}}},
	}}
	r.Agent = nil
	r.Next[0].When = "true"
	wf.Spec.Stages["review"] = r
	if _, err := Compile(wf, 0); err == nil || !strings.Contains(err.Error(), "about 9600 events") {
		t.Errorf("a parallel of two counts twice: %v", err)
	}
}

// shape builds a workflow of n agent stages in a chain. Each stage's parallel has branches
// branches of steps steps, or no parallel when branches is 0, and next transitions with
// when set to when, all to the next stage, before the last.
func shape(n, branches, steps, next int, when string) *v1alpha1.Workflow {
	agent := &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "coder"}, Message: "Go on."}
	wf := &v1alpha1.Workflow{}
	wf.Spec.Start, wf.Spec.Stages = "s1", map[string]v1alpha1.Stage{}
	for i := 1; i <= n; i++ {
		to := fmt.Sprintf("s%d", i+1)
		if i == n {
			to = ir.End
		}
		st := v1alpha1.Stage{MaxVisits: 1}
		for range next - 1 {
			st.Next = append(st.Next, v1alpha1.Transition{When: when, To: to})
		}
		st.Next = append(st.Next, v1alpha1.Transition{To: to})
		if branches == 0 {
			st.Agent = agent
		} else {
			st.Parallel = &v1alpha1.ParallelStep{}
			for b := range branches {
				var br v1alpha1.Branch
				for s := range steps {
					br.Steps = append(br.Steps, v1alpha1.LeafStep{Name: fmt.Sprintf("s%db%ds%d", i, b, s), Agent: agent})
				}
				st.Parallel.Branches = append(st.Parallel.Branches, br)
			}
		}
		wf.Spec.Stages[fmt.Sprintf("s%d", i)] = st
	}
	return wf
}

// TestBudgetRefusesBeforeTheGraphChecks checks that the largest graphs the budget and caps
// admit compile, and that larger ones are refused before the graph checks, whose cost grows
// faster than the spec (#109).
func TestBudgetRefusesBeforeTheGraphChecks(t *testing.T) {
	for _, wf := range []*v1alpha1.Workflow{shape(maxStages, 0, 0, maxNext, "true"), shape(4, 50, 1, 1, "")} {
		if _, err := Compile(wf, 0); err != nil {
			t.Errorf("%d events, at the limit: %v", maxGraphEvents, err)
		}
	}
	huge := shape(5, 0, 0, 1, "")
	for name, s := range huge.Spec.Stages {
		s.MaxVisits = math.MaxInt
		huge.Spec.Stages[name] = s
	}
	if _, err := Compile(huge, 0); err == nil || !strings.Contains(err.Error(), `stage "s5": maxVisits is 9223372036854775807`) {
		t.Errorf("got %v, want maxVisits out of range", err)
	}
	tests := []struct {
		name string
		wf   *v1alpha1.Workflow
		want string
	}{
		{"a long chain", shape(5000, 0, 0, 1, ""), "the workflow has 5000 stages, and at most 200 fit in a run's history"},
		{"wide parallels", shape(200, 50, 1, 1, ""), "the stages may add about 400000 events"},
		{"wider parallels", shape(200, 50, 10, 1, ""), "the stages may add about 4000000 events"},
		{"many empty branches", shape(200, 1000, 0, 1, ""), "the stages may add about 8000000 events"},
		{"many transitions with when", shape(200, 0, 0, 1000, "true"), `stage "s1": next has 1000 transitions`},
		{"many transitions", shape(200, 0, 0, 20000, ""), `stage "s1": next has 20000 transitions`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var err error
			allocs := testing.AllocsPerRun(1, func() { _, err = Compile(tt.wf, 0) })
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("got %v, want %q", err, tt.want)
			}
			if allocs > 5000 {
				t.Errorf("refusing it took %.0f allocations, want the refusal before the graph checks", allocs)
			}
		})
	}
}

// TestHistoryBudgetCountsEveryAgentAttempt checks that a retried agent step counts once per
// attempt. Inside a parallel with onFailure continue, a failed branch doesn't fail the stage,
// so every visit can use every attempt (#110).
func TestHistoryBudgetCountsEveryAgentAttempt(t *testing.T) {
	agent := &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "coder"}, Message: "Go on."}
	stage := func(attempts int) *v1alpha1.Workflow {
		wf := &v1alpha1.Workflow{}
		wf.Spec.HumanPolicies = map[string]v1alpha1.HumanPolicy{"maintainers": {Groups: []string{"maintainers"}}}
		wf.Spec.Start, wf.Spec.Stages = "fan", map[string]v1alpha1.Stage{"fan": {
			Parallel: &v1alpha1.ParallelStep{OnFailure: v1alpha1.OnFailureContinue, Branches: []v1alpha1.Branch{
				{Steps: []v1alpha1.LeafStep{{Name: "try", Agent: agent, Retry: &v1alpha1.RetryPolicy{MaxAttempts: attempts}}}},
				{Steps: []v1alpha1.LeafStep{{Name: "wait", Approval: &v1alpha1.ApprovalStep{Policy: "maintainers", Title: "Go on?"}, Retry: &v1alpha1.RetryPolicy{MaxAttempts: attempts}}}},
			}},
			Next:      []v1alpha1.Transition{{When: "steps.fan.visits < 50", To: "fan"}, {To: "end"}},
			MaxVisits: 50,
		}}
		return wf
	}
	if _, err := Compile(stage(3), 0); err != nil {
		t.Errorf("50 visits of 3 agent attempts and one approval are 8000 events, at the limit: %v", err)
	}
	if _, err := Compile(stage(4), 0); err == nil || !strings.Contains(err.Error(), "about 10000 events") {
		t.Errorf("an agent step counts once per attempt, and an approval once: %v", err)
	}
	once := func(attempts int) *v1alpha1.Workflow {
		wf := &v1alpha1.Workflow{}
		wf.Spec.Start, wf.Spec.Stages = "try", map[string]v1alpha1.Stage{"try": {
			LeafBody:  v1alpha1.LeafBody{Agent: agent, Retry: &v1alpha1.RetryPolicy{MaxAttempts: attempts}},
			MaxVisits: 1,
			Next:      []v1alpha1.Transition{{To: ir.End}},
		}}
		return wf
	}
	if _, err := Compile(once(200), 0); err != nil {
		t.Errorf("one visit of 200 attempts is 8000 events, at the limit: %v", err)
	}
	if _, err := Compile(once(201), 0); err == nil || !strings.Contains(err.Error(), "about 8040 events") {
		t.Errorf("one visit of 201 attempts is 8040 events: %v", err)
	}
	if _, err := Compile(once(math.MaxInt), 0); err == nil || !strings.Contains(err.Error(), "lower maxVisits or retry.maxAttempts") {
		t.Errorf("the largest maxAttempts must not overflow the budget: %v", err)
	}
}

func TestHistoryBudgetCountsEveryItemOfAForEachStage(t *testing.T) {
	stage := func(maxVisits int) *v1alpha1.Workflow {
		wf := &v1alpha1.Workflow{}
		wf.Spec.Start, wf.Spec.Stages = "fan", map[string]v1alpha1.Stage{"fan": {
			ForEach: &v1alpha1.ForEachStep{Items: "${{ input.prs }}", Steps: []v1alpha1.LeafStep{{Name: "each",
				Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: "Review ${{ item }}"}}}},
			Next:      []v1alpha1.Transition{{When: "true", To: "fan"}, {To: "end"}},
			MaxVisits: maxVisits,
		}}
		return wf
	}
	if _, err := Compile(stage(1), 0); err != nil {
		t.Errorf("one visit of a one-step forEach is %d events, at the limit: %v", ir.MaxItems*eventsPerVisit, err)
	}
	if _, err := Compile(stage(50), 0); err == nil || !strings.Contains(err.Error(), "about 400000 events") {
		t.Errorf("50 visits of 200 items count once per item: %v", err)
	}
}

// TestTransitionOnVisitsCompiles checks that a stage can read its own steps.<stage>.visits
// in an if and a template. The golden review loop reads it in a when.
func TestTransitionOnVisitsCompiles(t *testing.T) {
	wf := loop(t)
	i := wf.Spec.Stages["implement"]
	i.If = "steps.implement.visits <= 5"
	i.Agent.Message += " This is round ${{ steps.implement.visits }}."
	wf.Spec.Stages["implement"] = i
	if _, err := Compile(wf, 0); err != nil {
		t.Fatal(err)
	}
}

func TestContinueFromOnALinearStepDoesNotCompile(t *testing.T) {
	wf := valid()
	wf.Spec.Steps[0].Agent.ContinueFrom = "analyze"
	_, err := Compile(wf, 0)
	if err == nil || !strings.Contains(err.Error(), `step "analyze": continueFrom is allowed only on a stage's agent step`) {
		t.Errorf("err = %v", err)
	}
}

func TestDiscussWithOnALinearStepDoesNotCompile(t *testing.T) {
	wf := valid()
	wf.Spec.Steps = append(wf.Spec.Steps, v1alpha1.Step{Name: "gate", Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "OK?", DiscussWith: "analyze"}})
	_, err := Compile(wf, 0)
	if err == nil || !strings.Contains(err.Error(), `step "gate": discussWith is allowed only on a stage's approval step`) {
		t.Errorf("err = %v", err)
	}
}

// A stage that only answers questions is reached through discussWith and no next.
func TestAnApprovalCanBeDiscussedWithAStageNoNextReaches(t *testing.T) {
	wf := loop(t)
	wf.Spec.Stages["approve"].Approval.DiscussWith = "answer"
	answer := v1alpha1.Stage{Next: []v1alpha1.Transition{{To: "approve"}},
		Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: "Answer. ${{ steps.approve.status }}"}}
	wf.Spec.Stages["answer"] = answer
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(def.Stages, func(s ir.Stage) bool { return s.Name == "approve" })
	if got := def.Stages[i].Approval.DiscussWith; got != "answer" {
		t.Errorf("discussWith = %q", got)
	}
}

// Each reply lets every stage run once more, so the history budget counts those visits.
func TestDiscussWithCountsTowardTheHistoryBudget(t *testing.T) {
	stages := func(visits int) map[string]v1alpha1.Stage {
		agent := v1alpha1.Stage{MaxVisits: 40,
			Agent: &v1alpha1.AgentStep{}}
		gate := v1alpha1.Stage{MaxVisits: visits,
			Approval: &v1alpha1.ApprovalStep{DiscussWith: "a"}}
		return map[string]v1alpha1.Stage{"a": agent, "b": agent, "c": agent, "gate": gate}
	}
	if err := budget(stages(40)); err != nil {
		t.Errorf("4 stages at 40 visits and 10 replies are 8000 events, at the limit: %v", err)
	}
	if err := budget(stages(41)); err == nil || !strings.Contains(err.Error(), "about 8040 events to a run's history at their maxVisits plus the 10 visits that discussWith adds to each stage") {
		t.Errorf("one visit over the limit: %v", err)
	}
}

func TestOnMissingFailCompilesToFailOnMissing(t *testing.T) {
	for missing, want := range map[v1alpha1.OnMissing]bool{"": false, v1alpha1.OnMissingFresh: false, v1alpha1.OnMissingFail: true} {
		wf := loop(t)
		wf.Spec.Stages["implement"].Agent.OnMissing = missing
		def, err := Compile(wf, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := def.Stages[2].Agent.FailOnMissing; got != want {
			t.Errorf("onMissing %q: FailOnMissing = %v, want %v", missing, got, want)
		}
	}
}

func TestReachLeavesItsStartListAlone(t *testing.T) {
	from := make([]string, 1, 4)
	from[0] = "a"
	reach(from, map[string][]string{"a": {"b", "c"}})
	if from[:2][1] != "" {
		t.Errorf("reach wrote %q into the caller's slice", from[:2][1])
	}
}
