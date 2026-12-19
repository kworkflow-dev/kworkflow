package compiler

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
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
	if def.Version != ir.GraphVersion || def.Start != "implement" || def.Steps != nil || strings.Join(names, ",") != "approve,ci,implement,review" {
		t.Errorf("start %q, steps %v, stages %v: want start implement, no steps, stages sorted by name", def.Start, def.Steps, names)
	}
	approve, implement, review := def.Stages[0], def.Stages[2], def.Stages[3]
	if approve.MaxVisits != ir.DefaultMaxVisits || review.MaxVisits != 5 || review.OnMaxVisits != "approve" {
		t.Errorf("maxVisits: approve %d, review %d onMaxVisits %q", approve.MaxVisits, review.MaxVisits, review.OnMaxVisits)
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
	wf.Spec.Stages["implement"].Next[0].To = "ci2"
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
			s.Next = []v1alpha1.Transition{{When: "has(steps.implement.output.data.sha)", To: "ci"}, {To: "implement"}}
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
		{"onMaxVisits names no stage", func(w *v1alpha1.Workflow) {
			s := w.Spec.Stages["review"]
			s.OnMaxVisits = "aprove"
			w.Spec.Stages["review"] = s
		}, `stage "review": onMaxVisits "aprove" is not a stage or end`},
		{"start names no stage", func(w *v1alpha1.Workflow) { w.Spec.Start = "plan" }, `start "plan" is not a stage`},
		{"a stage named end", func(w *v1alpha1.Workflow) { w.Spec.Stages["end"] = notify }, `stage "end": end ends the run, so no stage may be named end`},
		{"a stage name that is no identifier", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["approve"].Next[0].To = "after-merge"
			w.Spec.Stages["after-merge"] = notify
		}, `stage "after-merge": a stage name must match`},
		{"a last transition with a when", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["ci"].Next[1].When = "true"
		}, `stage "ci": next[1] has a when; the last transition must leave out when`},
		{"onMaxVisits names its own stage", func(w *v1alpha1.Workflow) {
			r := w.Spec.Stages["review"]
			r.OnMaxVisits = "review"
			w.Spec.Stages["review"] = r
		}, `stage "review": its onMaxVisits leads back to it through onMaxVisits alone`},
		{"onMaxVisits redirects form a cycle", func(w *v1alpha1.Workflow) {
			a := w.Spec.Stages["approve"]
			a.OnMaxVisits = "review"
			w.Spec.Stages["approve"] = a
		}, `stage "approve": its onMaxVisits leads back to it through onMaxVisits alone`},
		{"onMaxVisits on a stage no transition enters", func(w *v1alpha1.Workflow) {
			n := notify
			n.Next = []v1alpha1.Transition{{To: "implement"}}
			n.OnMaxVisits = "approve"
			w.Spec.Stages["notify"], w.Spec.Start = n, "notify"
		}, `stage "notify": no transition enters it, so its onMaxVisits never applies`},
		{"a stage reached only by the onMaxVisits of a stage no transition enters", func(w *v1alpha1.Workflow) {
			n := notify
			n.Next = []v1alpha1.Transition{{To: "implement"}}
			n.OnMaxVisits = "after"
			w.Spec.Stages["notify"], w.Spec.Stages["after"], w.Spec.Start = n, notify, "notify"
		}, `stage "after": no path from start "notify" reaches it`},
		{"continueFrom names a stage of another agent", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["implement"].Agent.ContinueFrom = "review"
		}, `stage "implement": continueFrom "review" runs agent reviewer, and a conversation continues only on the agent that began it, here coder`},
		{"a transition without when before another", func(w *v1alpha1.Workflow) {
			w.Spec.Stages["ci"].Next[0].When = ""
		}, `stage "ci": next[0] has no when, so the transitions after it never run`},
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
		}, "the stages may add about 8400 events to a run's history at their maxVisits"},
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

// TestHistoryBudgetCountsEveryStepOfAStage checks the budget's edges: four stages at 50
// visits fit, and the same four with a parallel of two do not.
func TestHistoryBudgetCountsEveryStepOfAStage(t *testing.T) {
	wf := loop(t)
	for name, s := range wf.Spec.Stages {
		s.MaxVisits = 50
		wf.Spec.Stages[name] = s
	}
	if _, err := Compile(wf, 0); err != nil {
		t.Fatalf("4 stages at 50 visits are %d events, at the limit: %v", 4*50*eventsPerVisit, err)
	}
	r := wf.Spec.Stages["review"]
	r.Parallel = &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
		{Steps: []v1alpha1.LeafStep{{Name: "security", Agent: r.Agent}}},
		{Steps: []v1alpha1.LeafStep{{Name: "style", Agent: r.Agent}}},
	}}
	r.Agent = nil
	r.Next[0].When = "true"
	wf.Spec.Stages["review"] = r
	if _, err := Compile(wf, 0); err == nil || !strings.Contains(err.Error(), "about 10000 events") {
		t.Errorf("a parallel of two counts twice: %v", err)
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

func TestOnMaxVisitsEndsASelfLoop(t *testing.T) {
	wf := &v1alpha1.Workflow{}
	wf.Spec.Start, wf.Spec.Stages = "poll", map[string]v1alpha1.Stage{"poll": {
		LeafBody:    v1alpha1.LeafBody{Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "poller"}, Message: "Check"}},
		Next:        []v1alpha1.Transition{{To: "poll"}},
		OnMaxVisits: "end",
	}}
	if _, err := Compile(wf, 0); err != nil {
		t.Error(err)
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

func TestReachLeavesItsStartListAlone(t *testing.T) {
	from := make([]string, 1, 4)
	from[0] = "a"
	reach(from, map[string][]string{"a": {"b", "c"}})
	if from[:2][1] != "" {
		t.Errorf("reach wrote %q into the caller's slice", from[:2][1])
	}
}
