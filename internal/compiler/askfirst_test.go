package compiler

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func asking(name, first string) v1alpha1.LeafStep {
	s := leaf(name, "Go.")
	s.Agent.Policy = "reviewers"
	if first != "" {
		s.Agent.AskFirst = &v1alpha1.AskFirst{Step: first}
	}
	return s
}

func branches(name string, steps ...[]v1alpha1.LeafStep) v1alpha1.Step {
	p := &v1alpha1.ParallelStep{}
	for _, s := range steps {
		p.Branches = append(p.Branches, v1alpha1.Branch{Steps: s})
	}
	return v1alpha1.Step{Name: name, Parallel: p}
}

func each(name string, steps ...v1alpha1.LeafStep) v1alpha1.Step {
	return v1alpha1.Step{Name: name, ForEach: &v1alpha1.ForEachStep{Items: "${{ [1, 2] }}", Steps: steps}}
}

func asked(def *ir.Definition, name string) *ir.AskFirst {
	for s := range ir.Leaves(def.AllSteps()) {
		if s.Name == name {
			return s.Agent.AskFirst
		}
	}
	return nil
}

func TestAskFirstNamesAnAgentStepThatCanHaveFinished(t *testing.T) {
	type leaves = []v1alpha1.LeafStep
	// chain runs the stages in this order, and then from the last to the one named back.
	chain := func(back string, stages ...v1alpha1.Step) func(*v1alpha1.Workflow) {
		return func(w *v1alpha1.Workflow) {
			w.Spec.Steps, w.Spec.Start, w.Spec.Stages = nil, stages[0].Name, map[string]v1alpha1.Stage{}
			for i, s := range stages {
				st := v1alpha1.Stage{Agent: s.Agent, Approval: s.Approval, Parallel: s.Parallel, ForEach: s.ForEach, MaxVisits: 1}
				switch {
				case i+1 < len(stages):
					st.Next = []v1alpha1.Transition{{To: stages[i+1].Name}}
				case back != "":
					st.Next = []v1alpha1.Transition{{When: "false", To: back}, {To: ir.End}}
				default:
					st.Next = []v1alpha1.Transition{{To: ir.End}}
				}
				w.Spec.Stages[s.Name] = st
			}
		}
	}
	list := func(steps ...v1alpha1.Step) func(*v1alpha1.Workflow) {
		return func(w *v1alpha1.Workflow) { w.Spec.Steps = steps }
	}
	one := func(s v1alpha1.LeafStep) v1alpha1.Step { return v1alpha1.Step{LeafStep: s} }
	plan, ask := one(asking("plan", "")), one(asking("ask", "plan"))
	for name, tt := range map[string]struct {
		edit func(*v1alpha1.Workflow)
		// refused is the step that askFirst names when it can't have finished.
		refused string
	}{
		"an earlier step":                   {list(plan, ask), ""},
		"a later step":                      {list(ask, plan), "plan"},
		"the step itself":                   {list(plan, one(asking("ask", "ask"))), "ask"},
		"no step":                           {list(plan, one(asking("ask", "plna"))), "plna"},
		"an approval":                       {list(one(approval("plan", "OK?")), ask), "plan"},
		"a step before a parallel":          {list(plan, branches("both", leaves{asking("ask", "plan")}, leaves{asking("other", "")})), ""},
		"an earlier step of its branch":     {list(branches("both", leaves{asking("plan", ""), asking("ask", "plan")}, leaves{asking("other", "")})), ""},
		"a step of the other branch":        {list(branches("both", leaves{asking("ask", "plan")}, leaves{asking("plan", "")})), "plan"},
		"a step in an earlier parallel":     {list(branches("both", leaves{asking("plan", "")}, leaves{asking("other", "")}), ask), ""},
		"the parallel that holds it":        {list(branches("both", leaves{asking("ask", "both")}, leaves{asking("other", "")})), "both"},
		"a step before a forEach":           {list(plan, each("all", asking("ask", "plan"))), ""},
		"an earlier step of its item":       {list(each("all", asking("plan", ""), asking("ask", "plan"))), ""},
		"a step in an earlier forEach":      {list(each("all", asking("plan", "")), ask), "plan"},
		"an earlier stage":                  {chain("", plan, ask), ""},
		"a later stage":                     {chain("", ask, plan), "plan"},
		"a later stage that a loop reaches": {chain("ask", ask, plan), ""},
		"the stage itself":                  {chain("", plan, one(asking("ask", "ask"))), "ask"},
		"the stage itself in a loop":        {chain("plan", plan, one(asking("ask", "ask"))), ""},
		"an earlier stage, from a branch":   {chain("", plan, branches("both", leaves{asking("ask", "plan")}, leaves{asking("other", "")})), ""},
		"the stage that holds it":           {chain("", branches("both", leaves{asking("ask", "both")}, leaves{asking("other", "")})), "both"},
	} {
		t.Run(name, func(t *testing.T) {
			wf := valid()
			wf.Spec.Output = nil
			tt.edit(wf)
			def, err := Compile(wf, 0)
			if tt.refused != "" {
				if want := `askFirst "` + tt.refused + `" is not an agent step that can finish before this one`; err == nil || strings.Count(err.Error(), "askFirst") != 1 || !strings.Contains(err.Error(), want) {
					t.Fatalf("err = %v, want %s", err, want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := asked(def, "ask"); got == nil || got.Timeout != 5*time.Minute {
				t.Errorf("askFirst = %+v, want one with a timeout of 5m", got)
			}
		})
	}
}

func TestAskFirstErrors(t *testing.T) {
	for name, tt := range map[string]struct {
		edit func(*v1alpha1.AgentStep)
		want string
	}{
		"no policy":          {func(a *v1alpha1.AgentStep) { a.Policy = "" }, "askFirst needs a policy, because a person gets each question that the other agent doesn't answer"},
		"a negative timeout": {func(a *v1alpha1.AgentStep) { a.AskFirst.Timeout = metav1.Duration{Duration: -time.Second} }, "askFirst.timeout is -1s, must be positive"},
		"its own conversation": {func(a *v1alpha1.AgentStep) { a.ContinueFrom = "implement" },
			`askFirst "implement" is the step whose conversation this one continues, so the agent would ask itself`},
	} {
		t.Run(name, func(t *testing.T) {
			wf := loop(t)
			agent := wf.Spec.Stages["implement"].Agent
			agent.Policy, agent.ContinueFrom = "maintainers", ""
			agent.AskFirst = &v1alpha1.AskFirst{Step: "implement", Timeout: metav1.Duration{Duration: time.Minute}}
			def, err := Compile(wf, 0)
			if err != nil {
				t.Fatal(err)
			}
			if got := asked(def, "implement"); got == nil || *got != (ir.AskFirst{Step: "implement", Timeout: time.Minute}) {
				t.Errorf("askFirst = %+v", got)
			}
			tt.edit(agent)
			if _, err := Compile(wf, 0); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want %q", err, tt.want)
			}
		})
	}
}
