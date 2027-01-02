package compiler

import (
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func valid() *v1alpha1.Workflow {
	return &v1alpha1.Workflow{
		Namespace: "team-a", Name: "review",
		Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{
				"reviewers": {
					Groups:             []string{"team-a"},
					SeparationOfDuties: v1alpha1.SeparationExcludeInitiator,
					Deadline:           metav1.Duration{Duration: time.Hour},
					OnDeadline:         v1alpha1.OnDeadlineFail,
				},
			},
			Steps: []v1alpha1.Step{
				{
					Name:    "analyze",
					Timeout: metav1.Duration{Duration: 2 * time.Hour},
					Retry:   &v1alpha1.RetryPolicy{MaxAttempts: 3},
					Agent: &v1alpha1.AgentStep{
						AgentRef: v1alpha1.LocalRef{Name: "reviewer"},
						Message:  "Review ${{ input.pr }}",
						Policy:   "reviewers",
					},
				},
				{
					Name:     "approve",
					If:       "steps.analyze.output.text != ''",
					Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "Merge?", OnReject: v1alpha1.OnRejectContinue},
				},
			},
			Output: map[string]string{"text": "${{ steps.analyze.output.text }}"},
		},
	}
}

func TestCompile(t *testing.T) {
	def, err := Compile(valid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(def.Digest, "sha256:") {
		t.Errorf("digest = %q", def.Digest)
	}
	if def.Namespace != "team-a" || def.Name != "review" || def.Steps[0].Agent.Agent != "reviewer" {
		t.Errorf("the definition must name the agent within the workflow's own namespace: %s/%s, agent %q", def.Namespace, def.Name, def.Steps[0].Agent.Agent)
	}
	analyze, approve := def.Steps[0], def.Steps[1]
	if analyze.Kind != ir.KindAgent || analyze.MaxAttempts != 3 || analyze.Timeout != 2*time.Hour {
		t.Errorf("analyze = %+v", analyze)
	}
	p := analyze.Agent.Policy
	if p == nil || !p.ExcludeInitiator || !p.FailOnDeadline || p.Deadline != time.Hour {
		t.Errorf("analyze policy = %+v", p)
	}
	if approve.Kind != ir.KindApproval || approve.MaxAttempts != 1 || approve.Timeout != defaultStepTimeout || !approve.Approval.ContinueOnReject {
		t.Errorf("approve = %+v", approve)
	}
	if !reflect.DeepEqual(approve.Approval.Policy, *p) {
		t.Errorf("approval policy = %+v, want the same resolved policy", approve.Approval.Policy)
	}
}

func TestCompileAllowedSenders(t *testing.T) {
	def, err := Compile(valid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if def.Senders != nil {
		t.Errorf("senders = %+v, want nil, which the engine reads as the default", def.Senders)
	}
	wf := valid()
	wf.Spec.Conversation = &v1alpha1.Conversation{AllowedSenders: &v1alpha1.Senders{
		Starter: true, Policies: []string{"reviewers"}, Users: []string{"alice"}, Groups: []string{"sre"},
	}}
	if def, err = Compile(wf, 0); err != nil {
		t.Fatal(err)
	}
	if want := (ir.Senders{Starter: true, Users: []string{"alice"}, Groups: []string{"sre", "team-a"}}); !reflect.DeepEqual(*def.Senders, want) {
		t.Errorf("senders = %+v, want %+v", *def.Senders, want)
	}
}

// requested sets allowedStarters to starters, or to alice, with requests.
func requested(starters *v1alpha1.Starters, requests ...v1alpha1.StartRequest) func(*v1alpha1.Workflow) {
	return func(w *v1alpha1.Workflow) {
		if w.Spec.AllowedStarters = starters; starters == nil {
			w.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
		}
		w.Spec.AllowedStarters.Requests = requests
	}
}

func titled(title string) func(*v1alpha1.Workflow) {
	return func(w *v1alpha1.Workflow) { w.Spec.Conversation = &v1alpha1.Conversation{Title: title} }
}

func telling(about string) func(*v1alpha1.Workflow) {
	return func(w *v1alpha1.Workflow) { w.Spec.Conversation = &v1alpha1.Conversation{About: about} }
}

// askingWait adds a wait that says what a person can do meanwhile.
func askingWait(asks string) func(*v1alpha1.Workflow) {
	return func(wf *v1alpha1.Workflow) {
		wf.Spec.Steps = append(wf.Spec.Steps, v1alpha1.Step{Name: "ci", WaitEvent: &v1alpha1.WaitEventStep{
			SourceRef: v1alpha1.LocalRef{Name: "github"}, Correlation: v1alpha1.WaitCorrelation{Key: "pr", Value: "7"}, Asks: asks}})
	}
}

func TestCompileAsks(t *testing.T) {
	const asks = "Review pull request #${{ input.pr }}, or merge it"
	wf := valid()
	askingWait(asks)(wf)
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := def.Steps[len(def.Steps)-1].WaitEvent.Asks; got != asks {
		t.Errorf("asks = %q, want %q", got, asks)
	}
}

func waitingFor(now string) func(*v1alpha1.Workflow) {
	return func(wf *v1alpha1.Workflow) {
		askingWait("Go.")(wf)
		wf.Spec.Steps[len(wf.Spec.Steps)-1].WaitEvent.Now = now
	}
}

// TestCompileNow marks a wait live when one of its texts reads arrived.
func TestCompileNow(t *testing.T) {
	for name, tt := range map[string]struct {
		now, asks string
		live      bool
	}{
		"now reads arrived":  {"${{ arrived.size() }} came", "Go.", true},
		"asks reads arrived": {"Waiting", "Look at ${{ arrived[0].id }}", true},
		"neither does":       {"Waiting for ${{ input.pr }}", "Go.", false},
	} {
		wf := valid()
		waitingFor(tt.now)(wf)
		wf.Spec.Steps[len(wf.Spec.Steps)-1].WaitEvent.Asks = tt.asks
		def, err := Compile(wf, 0)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if w := def.Steps[len(def.Steps)-1].WaitEvent; w.Now != tt.now || w.Live != tt.live {
			t.Errorf("%s: now = %q and live = %v, want %q and %v", name, w.Now, w.Live, tt.now, tt.live)
		}
	}
}

func TestCompileAbout(t *testing.T) {
	for about, reads := range map[string][]string{
		"Issue ${{ input.issue }}": nil,
		"${{ steps.approve.status }} ${{ steps.analyze.output.text }} ${{ steps.analyze.status }}": {"analyze", "approve"},
	} {
		wf := valid()
		telling(about)(wf)
		def, err := Compile(wf, 0)
		if err != nil {
			t.Fatal(err)
		}
		if want := (&ir.About{Text: about, Reads: reads}); !reflect.DeepEqual(def.About, want) {
			t.Errorf("about = %+v, want %+v", def.About, want)
		}
	}
}

func TestCompileTitle(t *testing.T) {
	const title = "${{ input.repo }} ${{ event.data.pr }} by ${{ run.initiator }}"
	wf := valid()
	titled(title)(wf)
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if def.Title != title || def.Senders != nil {
		t.Errorf("title = %q, senders = %+v, want the template and the default senders", def.Title, def.Senders)
	}
}

// TestRequestsAreNotInTheDefinition shows that a new phrase, threadInput or concurrency key leaves the digest of a Workflow alone.
func TestRequestsAreNotInTheDefinition(t *testing.T) {
	wf := valid()
	requested(nil)(wf)
	plain, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	requested(nil, v1alpha1.StartRequest{Text: "fix issue <issue:number>", Input: map[string]string{"repo": "a/b"}, ThreadInput: "talk"}, v1alpha1.StartRequest{Text: "build this", Button: "Build this"})(wf)
	wf.Spec.AllowedStarters.ConcurrencyKey = "${{ input.repo }}"
	with, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if plain.Digest != with.Digest {
		t.Errorf("digests %s and %s, want one", plain.Digest, with.Digest)
	}
}

func TestCompileConversationAgent(t *testing.T) {
	wf := valid()
	wf.Spec.Conversation = &v1alpha1.Conversation{Title: "about it"}
	without, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	wf.Spec.Conversation.Agent = &v1alpha1.LocalRef{Name: "lead"}
	with, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if without.Agent != "" || with.Agent != "lead" || with.Digest == without.Digest {
		t.Errorf("agents = %q and %q with digests %s and %s, want lead in its own revision", without.Agent, with.Agent, without.Digest, with.Digest)
	}
}

func TestCompileChecklist(t *testing.T) {
	wf := valid()
	plain, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	wf.Spec.Conversation = &v1alpha1.Conversation{}
	empty, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	wf.Spec.Conversation.Checklist = []string{"approve", "analyze"}
	listed, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(listed.Checklist, []string{"approve", "analyze"}) {
		t.Errorf("checklist = %q, want the author's order", listed.Checklist)
	}
	if empty.Digest != plain.Digest || listed.Digest == plain.Digest {
		t.Errorf("digests %s, %s and %s: only a checklist changes a definition", plain.Digest, empty.Digest, listed.Digest)
	}
}

func TestCompilePlace(t *testing.T) {
	wf := valid()
	plain, err := Compile(wf, 0)
	require.NoError(t, err)
	wf.Spec.Conversation = &v1alpha1.Conversation{Place: v1alpha1.PlaceWhenNeeded}
	quiet, err := Compile(wf, 0)
	require.NoError(t, err)
	require.Equal(t, [2]ir.Place{"", ir.PlaceWhenNeeded}, [2]ir.Place{plain.Place, quiet.Place})
	require.NotEqual(t, plain.Digest, quiet.Digest)
}

func TestCompileReportsAndResult(t *testing.T) {
	wf := valid()
	wf.Spec.Steps[0].Report = "${{ steps.analyze.output.text }}"
	wf.Spec.Conversation = &v1alpha1.Conversation{Result: &v1alpha1.ConversationResult{
		Text: "${{ steps.approve.status }}", Quote: "analyze", Links: []v1alpha1.ResultLink{{Text: "View", URL: "${{ input.url }}"}}}}
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := &ir.Result{Text: "${{ steps.approve.status }}", Quote: "analyze", Links: []ir.Link{{Text: "View", URL: "${{ input.url }}"}}}
	if def.Steps[0].Report != "${{ steps.analyze.output.text }}" || !reflect.DeepEqual(def.Result, want) {
		t.Errorf("report = %q, result = %+v, want the templates", def.Steps[0].Report, def.Result)
	}
}

func TestCompileAllowedStarters(t *testing.T) {
	def, err := Compile(valid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if def.Starters != nil {
		t.Errorf("starters = %+v, want nil, so nobody may start a run", def.Starters)
	}
	wf := valid()
	wf.Spec.AllowedStarters = &v1alpha1.Starters{Policies: []string{"reviewers"}, Users: []string{"alice"}, Groups: []string{"sre"}}
	// A wait's filter reads the event it waits for, which a run started through the inbox gets too.
	wf.Spec.Steps = append(wf.Spec.Steps, waitStep("ci", "${{ input.repo }}"))
	if def, err = Compile(wf, 0); err != nil {
		t.Fatal(err)
	}
	if want := (ir.Senders{Users: []string{"alice"}, Groups: []string{"sre", "team-a"}}); !reflect.DeepEqual(*def.Starters, want) {
		t.Errorf("starters = %+v, want %+v", *def.Starters, want)
	}
	wf.Spec.AllowedStarters = &v1alpha1.Starters{Agents: []string{"factory"}}
	if def, err = Compile(wf, 0); err != nil {
		t.Fatal(err)
	}
	if want := (ir.Senders{Agents: []string{"factory"}}); !reflect.DeepEqual(*def.Starters, want) {
		t.Errorf("starters = %+v, want %+v, so only the agent may start a run", *def.Starters, want)
	}
}

func TestCompiledDefinitionSharesNoStorageWithTheCR(t *testing.T) {
	wf := valid()
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	wf.Spec.HumanPolicies["reviewers"].Groups[0] = "changed"
	wf.Spec.Output["text"] = "changed"
	if def.Steps[0].Agent.Policy.Groups[0] != "team-a" || def.Output["text"] != "${{ steps.analyze.output.text }}" {
		t.Error("editing the CR after Compile changed the definition")
	}
}

func TestDigestIsStableAndSensitive(t *testing.T) {
	a, err := Compile(valid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Compile(valid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if a.Digest != b.Digest {
		t.Error("equal specs must have equal digests")
	}
	changed := valid()
	changed.Spec.Steps[0].Agent.Message = "something else"
	c, err := Compile(changed, 0)
	if err != nil {
		t.Fatal(err)
	}
	if a.Digest == c.Digest {
		t.Error("a changed spec must change the digest")
	}
}

func TestCheckApproved(t *testing.T) {
	marked := valid()
	marked.UID, marked.Generation = "wf-uid", 2
	marked.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
	unmarked := marked.DeepCopy()
	unmarked.Annotations = nil
	byAgent := func(wf *v1alpha1.Workflow, agent string) *v1alpha1.Workflow {
		wf = wf.DeepCopy()
		wf.Labels = map[string]string{v1alpha1.AuthoredByLabel: agent}
		return wf
	}
	pin := map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "wf-uid/2"}
	for _, tc := range []struct {
		name        string
		wf          *v1alpha1.Workflow
		annotations map[string]string
		suspend     bool
		labels      map[string]string
		refused     string
	}{
		{name: "an agent's trigger on its own Workflow", wf: byAgent(marked, "assistant"), annotations: pin, labels: map[string]string{v1alpha1.AuthoredByLabel: "assistant"}},
		{name: "an agent's trigger on a person's Workflow", wf: unmarked, labels: map[string]string{v1alpha1.AuthoredByLabel: "assistant"}, refused: "authored by agent \"assistant\""},
		{name: "an agent's trigger on another agent's Workflow", wf: byAgent(marked, "other"), annotations: pin, labels: map[string]string{v1alpha1.AuthoredByLabel: "assistant"}, refused: "authored by agent \"assistant\""},
		{name: "a trigger with an empty author on a person's Workflow", wf: unmarked, labels: map[string]string{v1alpha1.AuthoredByLabel: ""}, refused: "authored by agent \"\""},
		{name: "an agent's suspended trigger on a person's Workflow", wf: unmarked, labels: map[string]string{v1alpha1.AuthoredByLabel: "assistant"}, suspend: true},
		{name: "no pin on a marked Workflow", wf: marked, refused: "was applied by an agent"},
		{name: "this version", wf: marked, annotations: map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "wf-uid/2"}},
		{name: "an older generation", wf: marked, annotations: map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "wf-uid/1"}, refused: "approved for version wf-uid/1"},
		{name: "a Workflow of the same name deleted since", wf: marked, annotations: map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "old-uid/2"}, refused: "approved for version"},
		{name: "an empty pin", wf: marked, annotations: map[string]string{v1alpha1.ApprovedWorkflowAnnotation: ""}, refused: "no approval has pinned a version"},
		{name: "another version, while suspended", wf: marked, annotations: map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "wf-uid/1"}, suspend: true},
		{name: "no pin on an unmarked Workflow", wf: unmarked},
		{name: "another version of an unmarked Workflow", wf: unmarked, annotations: map[string]string{v1alpha1.ApprovedWorkflowAnnotation: "wf-uid/1"}},
	} {
		trig := &v1alpha1.WorkflowTrigger{Labels: tc.labels, Annotations: tc.annotations, Spec: v1alpha1.WorkflowTriggerSpec{Suspend: tc.suspend}}
		err := CheckApproved(trig, tc.wf)
		switch {
		case tc.refused == "" && err != nil:
			t.Errorf("%s: got %v, want it to run", tc.name, err)
		case tc.refused != "" && (err == nil || !strings.Contains(err.Error(), tc.refused)):
			t.Errorf("%s: got %v, want an error containing %q", tc.name, err, tc.refused)
		}
	}
}

func remind(w *v1alpha1.Workflow, every time.Duration) {
	p := w.Spec.HumanPolicies["reviewers"]
	p.Remind = &v1alpha1.Remind{Every: metav1.Duration{Duration: every}, AgentRef: v1alpha1.LocalRef{Name: "notifier"}}
	w.Spec.HumanPolicies["reviewers"] = p
}

func TestCompileRemind(t *testing.T) {
	plain, err := Compile(valid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	wf := valid()
	remind(wf, 20*time.Minute)
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := &ir.Remind{Every: 20 * time.Minute, Agent: "notifier"}
	if got := def.Steps[0].Agent.Policy.Remind; !reflect.DeepEqual(got, want) {
		t.Errorf("agent step remind = %+v, want %+v", got, want)
	}
	if got := def.Steps[1].Approval.Policy.Remind; !reflect.DeepEqual(got, want) {
		t.Errorf("approval remind = %+v, want %+v", got, want)
	}
	if def.Digest == plain.Digest {
		t.Error("adding a reminder must change the digest")
	}
}

func TestAgentPolicyDeadlineMustFitTheSessionIdleBudget(t *testing.T) {
	// reviewers has a 1h deadline, and both steps use it.
	_, err := Compile(valid(), 30*time.Minute)
	if err == nil || !strings.Contains(err.Error(), `step "analyze": policy "reviewers" has a 1h0m0s deadline, longer than the engine's 30m0s session idle budget`) {
		t.Errorf("err = %v", err)
	}

	// An approval step holds no kagent session, so its deadline may pass the budget.
	wf := valid()
	wf.Spec.Steps[0].Agent.Policy = ""
	def, err := Compile(wf, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if def.SessionIdleBudget != 30*time.Minute {
		t.Errorf("budget = %s, want the engine's pinned in the definition", def.SessionIdleBudget)
	}

	wf = valid()
	p := wf.Spec.HumanPolicies["reviewers"]
	p.Deadline.Duration = 7 * 24 * time.Hour
	wf.Spec.HumanPolicies["reviewers"] = p
	if _, err := Compile(wf, 0); err == nil || !strings.Contains(err.Error(), "144h0m0s session idle budget") {
		t.Errorf("an unset budget must check against the default: err = %v", err)
	}
}

func TestCompileTrigger(t *testing.T) {
	valid := func() *v1alpha1.WorkflowTrigger {
		return &v1alpha1.WorkflowTrigger{Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: "review"},
			Filter:      "event.type == 'pull_request.opened'",
			Input:       map[string]string{"pr": "${{ event.data.number }}", "title": "PR ${{ event.data.title }}"},
		}}
	}
	trig, err := CompileTrigger(valid())
	if err != nil {
		t.Fatal(err)
	}
	if trig.Workflow != "review" || trig.Filter != "event.type == 'pull_request.opened'" || trig.Input["pr"] != "${{ event.data.number }}" {
		t.Errorf("trigger = %+v", trig)
	}

	tests := []struct {
		name   string
		mutate func(*v1alpha1.WorkflowTriggerSpec)
		want   string
	}{
		{"filter in the template dialect", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "${{ event.type == 'x' }}" }, "filter: a condition is bare CEL"},
		{"filter syntax", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "((" }, "filter:"},
		{"filter reads input", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "input.pr == 1" }, "input is not available here"},
		{"input reads steps", func(s *v1alpha1.WorkflowTriggerSpec) { s.Input["pr"] = "${{ steps.a.output }}" }, `input "pr": `},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trigger := valid()
			tt.mutate(&trigger.Spec)
			_, err := CompileTrigger(trigger)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

func TestCompileTriggerConcurrency(t *testing.T) {
	trigger := func(c v1alpha1.TriggerConcurrency) *v1alpha1.WorkflowTrigger {
		return &v1alpha1.WorkflowTrigger{
			Name: "pr-review",
			Spec: v1alpha1.WorkflowTriggerSpec{
				WorkflowRef: v1alpha1.LocalRef{Name: "review"},
				Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "github"}}},
				Concurrency: &c,
			},
		}
	}
	key := "${{ event.data.repository.full_name + '#' + string(event.data.number) }}"
	trig, err := CompileTrigger(trigger(v1alpha1.TriggerConcurrency{Key: key, Group: "pr", Policy: v1alpha1.ConcurrencySkip}))
	if err != nil {
		t.Fatal(err)
	}
	if want := (&ir.Concurrency{Key: key, Group: "pr", Policy: ir.Skip}); !reflect.DeepEqual(trig.Concurrency, want) {
		t.Errorf("concurrency = %+v, want %+v", trig.Concurrency, want)
	}
	trig, err = CompileTrigger(trigger(v1alpha1.TriggerConcurrency{Key: key}))
	if err != nil {
		t.Fatal(err)
	}
	if want := (&ir.Concurrency{Key: key, Group: "pr-review", Policy: ir.Queue}); !reflect.DeepEqual(trig.Concurrency, want) {
		t.Errorf("defaults: concurrency = %+v, want the trigger's name and queue", trig.Concurrency)
	}
	// A key with no hole is one lane for every event of the trigger.
	trig, err = CompileTrigger(trigger(v1alpha1.TriggerConcurrency{Key: "all"}))
	if err != nil || trig.Concurrency.Key != "all" {
		t.Errorf("a constant key: %+v, %v", trig.Concurrency, err)
	}

	long := strings.Repeat("review-", 10) + "pull-requests"
	for name, want := range map[string]string{
		"pr.review": "pr-review-" + ids.Short("pr.review")[:8],
		"a.b.c":     "a-b-c-" + ids.Short("a.b.c")[:8],
		long:        long[:54] + "-" + ids.Short(long)[:8],
	} {
		tr := trigger(v1alpha1.TriggerConcurrency{Key: key})
		tr.Name = name
		trig, err := CompileTrigger(tr)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := trig.Concurrency.Group; got != want || len(got) > 63 || !regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`).MatchString(got) {
			t.Errorf("%s: group = %q, want %q, a DNS label", name, got, want)
		}
	}

	tests := []struct {
		name string
		conc v1alpha1.TriggerConcurrency
		want string
	}{
		{"empty key", v1alpha1.TriggerConcurrency{}, "concurrency: key is empty"},
		{"key reads input", v1alpha1.TriggerConcurrency{Key: "${{ input.pr }}"}, "concurrency: key: "},
		{"key syntax", v1alpha1.TriggerConcurrency{Key: "${{ (( }}"}, "concurrency: key: "},
		{"unknown policy", v1alpha1.TriggerConcurrency{Key: key, Policy: "cancel"}, `policy "cancel" is not queue, skip or replace`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := CompileTrigger(trigger(tt.conc))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

func TestCompileTriggerSchedules(t *testing.T) {
	trigger := func(s v1alpha1.ScheduleSource) *v1alpha1.WorkflowTrigger {
		return &v1alpha1.WorkflowTrigger{Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: "review"},
			Sources: []v1alpha1.TriggerSource{
				{EventSourceRef: &v1alpha1.LocalRef{Name: "github"}},
				{Schedule: &s},
			},
		}}
	}
	trig, err := CompileTrigger(trigger(v1alpha1.ScheduleSource{Cron: "0 9 * * MON-FRI", TimeZone: "Europe/Paris", Overlap: v1alpha1.OverlapAllow}))
	if err != nil {
		t.Fatal(err)
	}
	want := []ir.Schedule{{Cron: "0 9 * * MON-FRI", TimeZone: "Europe/Paris", AllowOverlap: true}}
	if !reflect.DeepEqual(trig.Schedules, want) {
		t.Errorf("schedules = %+v, want %+v", trig.Schedules, want)
	}
	trig, err = CompileTrigger(trigger(v1alpha1.ScheduleSource{Cron: "*/10 * * * *"}))
	if err != nil || trig.Schedules[0].AllowOverlap {
		t.Errorf("overlap defaults to skip: %+v, %v", trig.Schedules, err)
	}
	at := metav1.NewTime(time.Date(2026, 11, 19, 15, 0, 0, 0, time.FixedZone("PST", -8*3600)))
	trig, err = CompileTrigger(trigger(v1alpha1.ScheduleSource{At: &at}))
	if err != nil || !reflect.DeepEqual(trig.Schedules, []ir.Schedule{{At: time.Date(2026, 11, 19, 23, 0, 0, 0, time.UTC)}}) {
		t.Errorf("at compiles to its time in UTC: %+v, %v", trig.Schedules, err)
	}

	tests := []struct {
		name string
		src  v1alpha1.ScheduleSource
		want string
	}{
		{"six fields", v1alpha1.ScheduleSource{Cron: "0 0 0 * * *"}, "sources[1].schedule: cron:"},
		{"descriptor", v1alpha1.ScheduleSource{Cron: "@daily"}, "cron:"},
		{"day of week 7", v1alpha1.ScheduleSource{Cron: "0 0 * * 7"}, "cron:"},
		{"unknown zone", v1alpha1.ScheduleSource{Cron: "0 0 * * *", TimeZone: "Mars/Olympus"}, "timeZone:"},
		{"cron and at", v1alpha1.ScheduleSource{Cron: "0 0 * * *", At: &at}, "set exactly one of cron or at"},
		{"neither cron nor at", v1alpha1.ScheduleSource{}, "set exactly one of cron or at"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := CompileTrigger(trigger(tt.src))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

func TestTwoSchedulesThatFireTogetherDoNotCompile(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 11, 19, 23, 0, 0, 0, time.UTC))
	sameAt := metav1.NewTime(at.In(time.FixedZone("PST", -8*3600)))
	for name, tc := range map[string]struct {
		a, b v1alpha1.ScheduleSource
		want string
	}{
		"one at in two offsets":   {a: v1alpha1.ScheduleSource{At: &at}, b: v1alpha1.ScheduleSource{At: &sameAt, TimeZone: "Europe/Paris"}, want: "sources[2].schedule: fires at the same times as sources[0].schedule"},
		"one cron, other overlap": {a: v1alpha1.ScheduleSource{Cron: "0 9 * * *"}, b: v1alpha1.ScheduleSource{Cron: "0 9 * * *", Overlap: v1alpha1.OverlapAllow}, want: "sources[2].schedule: fires at the same times as sources[0].schedule"},
		"one cron in two zones":   {a: v1alpha1.ScheduleSource{Cron: "0 9 * * *"}, b: v1alpha1.ScheduleSource{Cron: "0 9 * * *", TimeZone: "Europe/Paris"}},
		"an at and a cron":        {a: v1alpha1.ScheduleSource{At: &at}, b: v1alpha1.ScheduleSource{Cron: "0 23 19 11 *"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := CompileTrigger(&v1alpha1.WorkflowTrigger{Spec: v1alpha1.WorkflowTriggerSpec{
				WorkflowRef: v1alpha1.LocalRef{Name: "review"},
				Sources:     []v1alpha1.TriggerSource{{Schedule: &tc.a}, {EventSourceRef: &v1alpha1.LocalRef{Name: "github"}}, {Schedule: &tc.b}},
			}})
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestAnAgentsGroupIsItsOwn(t *testing.T) {
	group := func(author, name, group string) string {
		t.Helper()
		tr := &v1alpha1.WorkflowTrigger{Name: name, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "github"}}},
			Concurrency: &v1alpha1.TriggerConcurrency{Key: "all", Group: group},
		}}
		if author != "" {
			tr.Labels = map[string]string{v1alpha1.AuthoredByLabel: author}
		}
		trig, err := CompileTrigger(tr)
		if err != nil {
			t.Fatal(err)
		}
		return trig.Concurrency.Group
	}
	mine := group("assistant", "watch", "pr")
	for name, theirs := range map[string]string{
		"a person's group":                      group("", "review", "pr"),
		"the name of a person's trigger":        group("", "pr", ""),
		"another agent's group":                 group("helper", "review", "pr"),
		"a person's group with the agent in it": group("", "review", "assistant-pr"),
	} {
		if mine == theirs {
			t.Errorf("%s: the agent's trigger shares %q", name, theirs)
		}
	}
	// The trigger's own name can be a group that a person chose, or the one derived from a
	// person's trigger with a dot in its name.
	if a, b := group("assistant", "pr", ""), group("", "review", "pr"); a == b {
		t.Errorf("a trigger named after a person's group shares %q", b)
	}
	derived := group("", "pr.review", "")
	if a := group("assistant", derived, ""); a == derived {
		t.Errorf("a trigger named after a derived group shares %q", derived)
	}
	if a := group("assistant", "reply", "pr"); a != mine {
		t.Errorf("two triggers of one agent have groups %q and %q, want one", a, mine)
	}
}

func TestCheckInterval(t *testing.T) {
	now := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
	// A source is a cron, a cron and a zone with a | between them, or an RFC 3339 time.
	for _, tc := range []struct {
		sources []string
		want    time.Duration // the shortest time between two fires
	}{
		{[]string{"* * * * *"}, time.Minute},
		{[]string{"*/10 * * * *"}, 10 * time.Minute},
		{[]string{"0,50 * * * *"}, 10 * time.Minute}, // 00:50 to 01:00
		{[]string{"5,55 9-17/4 * * *"}, 50 * time.Minute},
		{[]string{"0 9,17 * * *"}, 8 * time.Hour},
		{[]string{"0 9 * * MON-FRI"}, 24 * time.Hour},
		{[]string{"0 9 * * *|America/New_York"}, 24 * time.Hour},
		{[]string{"0 0,23 * * *"}, time.Hour}, // 23:00 to 00:00 the next day
		{[]string{"0 12 1 * *"}, 28 * 24 * time.Hour},
		{[]string{"30 0,23 * * MON"}, 23 * time.Hour},
		{[]string{"0 9 * * MON", "0 9 * * THU"}, 3 * 24 * time.Hour},
		{[]string{"0 * * * *|America/New_York"}, time.Hour},
		{[]string{"0-59/5 * * * *", "1-59/5 * * * *", "2-59/5 * * * *", "3-59/5 * * * *", "4-59/5 * * * *"}, time.Minute},
		{[]string{"0 9 * * *", "0 9 * * 0-6"}, 0},
		{[]string{"50 23 * * *", "10 0 * * *"}, 20 * time.Minute},
		{[]string{"0 9 * * *", "30 15 * * *|Asia/Kolkata"}, time.Hour}, // 10:00 UTC
		{[]string{"0 8 * * *", "0 9 * * *|Europe/London"}, 0},          // the same time in summer only
		{[]string{"2026-02-01T09:00:00Z", "2026-02-01T09:03:00Z"}, 3 * time.Minute},
		{[]string{"2026-02-01T09:03:00Z", "0 9 * * *"}, 3 * time.Minute},
		{[]string{"2026-02-01T08:57:00Z", "0 9 * * *"}, 3 * time.Minute},
		{[]string{"2026-07-01T08:02:00Z", "0 9 * * *|Europe/London"}, 2 * time.Minute},
		{[]string{"55,0 1,3 8 3 *|America/New_York"}, 5 * time.Minute},   // 02:00 to 03:00 is skipped
		{[]string{"51 1,3,5 * * *|Pacific/Chatham"}, time.Hour},          // 02:45 to 03:45 is skipped
		{[]string{"*/50 2,3 * * *|Pacific/Chatham"}, 10 * time.Minute},   // spec.Next goes back from 02:50
		{[]string{"0 19 * * *|Australia/Lord_Howe"}, 24 * time.Hour},     // moves by 30 minutes
		{[]string{"2027-01-09T23:58:00Z", "2 0 * * *"}, 4 * time.Minute}, // on both sides of the year's end
		{[]string{"2028-06-01T09:03:00Z", "0 9 * * *"}, 3 * time.Minute}, // after the year
		{[]string{"2028-06-01T09:00:00Z", "2028-06-01T09:00:10Z"}, 10 * time.Second},
	} {
		sources := schedules(t, tc.sources)
		if err := CheckInterval(sources, tc.want, now); err != nil {
			t.Errorf("%q refused at a limit of %s: %v", tc.sources, tc.want, err)
		}
		err := CheckInterval(sources, tc.want+time.Second, now)
		if want := fmt.Sprintf("can fire %s apart", tc.want); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: got %v, want %q", tc.sources, err, want)
		}
	}
	for name, sources := range map[string][]string{
		"one time":                          {"2026-02-01T09:00:00Z"},
		"one time a day":                    {"2026-02-01T09:00:00Z", "2026-02-02T09:00:00Z"},
		"a time that has passed":            {"2026-01-09T09:00:00Z", "2026-01-09T09:01:00Z"},
		"a time on a day the cron skips":    {"2026-02-01T09:00:00Z", "0 9 * * MON"},
		"a time beside a cron with no days": {"2026-02-01T09:00:00Z", "0 9 30 2 *"},
	} {
		if err := CheckInterval(schedules(t, sources), time.Hour, now); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func schedules(t *testing.T, specs []string) []v1alpha1.TriggerSource {
	t.Helper()
	var sources []v1alpha1.TriggerSource
	for _, s := range specs {
		var source v1alpha1.ScheduleSource
		if at, err := time.Parse(time.RFC3339, s); err == nil {
			source.At = &metav1.Time{Time: at}
		} else {
			source.Cron, source.TimeZone, _ = strings.Cut(s, "|")
		}
		sources = append(sources, v1alpha1.TriggerSource{Schedule: &source})
	}
	return sources
}

func waitStep(name, value string) v1alpha1.Step {
	return v1alpha1.Step{Name: name, WaitEvent: &v1alpha1.WaitEventStep{
		SourceRef:   v1alpha1.LocalRef{Name: "github"},
		Correlation: v1alpha1.WaitCorrelation{Key: "commit", Value: value},
		Filter:      "event.data.check_suite.conclusion == 'success' && input.pr != ''",
	}}
}

func TestCompileWaitEvent(t *testing.T) {
	wf := valid()
	late := waitStep("late", "${{ steps.analyze.output.data.sha }}")
	late.WaitEvent.OnTimeout = v1alpha1.OnTimeoutContinue
	wf.Spec.Steps = append(wf.Spec.Steps,
		waitStep("early", "${{ input.repo + '@' + run.workflow }}"),
		late,
		waitStep("literal", "kworkflow-dev/kworkflow@abc"),
	)
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	early, lateStep, literal := def.Steps[2], def.Steps[3], def.Steps[4]
	want := ir.WaitEventStep{Source: "github", Key: "commit", Value: "${{ input.repo + '@' + run.workflow }}", Filter: wf.Spec.Steps[2].WaitEvent.Filter, Early: true}
	if early.Kind != ir.KindWaitEvent || !reflect.DeepEqual(*early.WaitEvent, want) {
		t.Errorf("early = %+v %+v", early, early.WaitEvent)
	}
	if lateStep.WaitEvent.Early || !lateStep.WaitEvent.ContinueOnTimeout {
		t.Errorf("a value that reads steps subscribes when the step starts: %+v", lateStep.WaitEvent)
	}
	if !literal.WaitEvent.Early {
		t.Errorf("a literal value subscribes early: %+v", literal.WaitEvent)
	}

	tests := []struct {
		name   string
		mutate func(*v1alpha1.WaitEventStep)
		want   string
	}{
		{"value reads event", func(w *v1alpha1.WaitEventStep) { w.Correlation.Value = "${{ event.data.sha }}" }, "map what the wait needs into input"},
		{"value reads a later step", func(w *v1alpha1.WaitEventStep) { w.Correlation.Value = "${{ steps.after.output }}" }, "correlation.value: "},
		{"filter reads a later step", func(w *v1alpha1.WaitEventStep) { w.Filter = "steps.after.status == 'succeeded'" }, "filter: steps.after is not an earlier step"},
		{"filter in the template dialect", func(w *v1alpha1.WaitEventStep) { w.Filter = "${{ event.type == 'x' }}" }, "filter: a condition is bare CEL"},
		{"show without its author", func(w *v1alpha1.WaitEventStep) { w.Show = &v1alpha1.ShowEvent{Author: " ", Text: "a"} }, "show.author is blank"},
		{"show without its text", func(w *v1alpha1.WaitEventStep) { w.Show = &v1alpha1.ShowEvent{Author: "a"} }, "show.text is blank"},
		{"show's filter in the template dialect", func(w *v1alpha1.WaitEventStep) {
			w.Show = &v1alpha1.ShowEvent{Filter: "${{ true }}", Author: "a", Text: "b"}
		}, "show.filter: a condition is bare CEL"},
		{"show reads a later step", func(w *v1alpha1.WaitEventStep) {
			w.Show = &v1alpha1.ShowEvent{Author: "a", Text: "b", Link: "${{ steps.after.output }}"}
		}, "show.link: "},
		{"unknown onTimeout", func(w *v1alpha1.WaitEventStep) { w.OnTimeout = "retry" }, `unknown onTimeout "retry"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wf := valid()
			step := waitStep("ci", "${{ input.sha }}")
			tt.mutate(step.WaitEvent)
			wf.Spec.Steps = append(wf.Spec.Steps, step)
			_, err := Compile(wf, 0)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

// TestShowIsLowered with the event of a run that the inbox can start, whose own event isn't there.
func TestShowIsLowered(t *testing.T) {
	wf := valid()
	step := waitStep("ci", "${{ input.sha }}")
	step.WaitEvent.Show = &v1alpha1.ShowEvent{Filter: "event.a == input.a", Author: "${{ event.b }}", Text: "${{ event.c }}", Link: "${{ event.d }}", Group: "${{ event.e }}"}
	wf.Spec.Steps = append(wf.Spec.Steps, step)
	wf.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
	def, err := Compile(wf, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := ir.Show{Filter: "event.a == input.a", Author: "${{ event.b }}", Text: "${{ event.c }}", Link: "${{ event.d }}", Group: "${{ event.e }}"}
	if got := def.Steps[len(def.Steps)-1].WaitEvent.Show; got == nil || *got != want {
		t.Errorf("show = %+v, want %+v", got, want)
	}
}

func TestABodyTellsTheItemsApart(t *testing.T) {
	wf := fanOut()
	ask := wf.Spec.Steps[3].ForEach.Steps[1].Approval
	ask.Title, ask.Body = "Merge it?", "${{ item.number }}"
	if _, err := Compile(wf, 0); err != nil {
		t.Error(err)
	}
}

func leaf(name, message string) v1alpha1.LeafStep {
	return v1alpha1.LeafStep{Name: name, Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: message}}
}

func approval(name, title string) v1alpha1.LeafStep {
	return v1alpha1.LeafStep{Name: name, Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: title}}
}

// fanOut is valid() followed by a parallel, a forEach and a summary that reads both.
func fanOut() *v1alpha1.Workflow {
	wf := valid()
	ci := waitStep("ci", "${{ item.repo + '@' + item.sha }}").LeafStep
	late := waitStep("late", "${{ steps.review.output.data.sha }}").LeafStep
	wf.Spec.Steps = append(wf.Spec.Steps,
		v1alpha1.Step{Name: "checks", Parallel: &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{
			{Steps: []v1alpha1.LeafStep{leaf("security", "Review ${{ input.pr }}")}},
			{Steps: []v1alpha1.LeafStep{leaf("docs", "Review ${{ steps.analyze.output.text }}"), approval("docsSignoff", "Docs for ${{ steps.docs.output.text }} OK?")}},
		}}},
		v1alpha1.Step{Name: "each", ForEach: &v1alpha1.ForEachStep{
			Items:     "${{ input.prs }}",
			OnFailure: v1alpha1.OnFailureContinue,
			Steps: []v1alpha1.LeafStep{
				leaf("review", "Review ${{ item.number }} after ${{ steps.security.output.text }}"),
				approval("merge", "Merge ${{ steps.review.output.text }}?"),
				ci, late,
			},
		}},
		v1alpha1.Step{LeafStep: leaf("summary", "${{ steps.each.output.items }} ${{ steps.docsSignoff.status }}")},
	)
	return wf
}

func TestCompileFanOut(t *testing.T) {
	def, err := Compile(fanOut(), 0)
	if err != nil {
		t.Fatal(err)
	}
	checks, each := def.Steps[2], def.Steps[3]
	if checks.Kind != ir.KindParallel || len(checks.Parallel.Branches) != 2 || checks.Parallel.ContinueOnFailure || checks.Parallel.Branches[1][1].Kind != ir.KindApproval {
		t.Errorf("checks = %+v", checks.Parallel)
	}
	wf := fanOut()
	wf.Spec.Steps[2].Parallel.OnFailure = v1alpha1.OnFailureContinue
	if def, err := Compile(wf, 0); err != nil || !def.Steps[2].Parallel.ContinueOnFailure {
		t.Errorf("a parallel with onFailure continue: ContinueOnFailure is false, err %v", err)
	}
	f := each.ForEach
	if each.Kind != ir.KindForEach || f.Items != "${{ input.prs }}" || f.Concurrency != ir.DefaultConcurrency || !f.ContinueOnFailure || len(f.Steps) != 4 {
		t.Errorf("each = %+v", f)
	}
	if !f.Steps[2].WaitEvent.Early {
		t.Error("a wait whose key reads item and no step of the body subscribes when the forEach starts")
	}
	if f.Steps[3].WaitEvent.Early {
		t.Error("a wait whose key reads a step of the body subscribes when it starts")
	}
}

func TestCompileFanOutErrors(t *testing.T) {
	// s[2] is the parallel, s[3] the forEach and s[4] the summary after them.
	tests := []struct {
		name   string
		mutate func(s []v1alpha1.Step)
		want   string
	}{
		{"a name used in two bodies", func(s []v1alpha1.Step) { s[3].ForEach.Steps[0].Name = "security" }, `step "security": the name is used by another step`},
		{"a body step named like a top-level step", func(s []v1alpha1.Step) { s[3].ForEach.Steps[0].Name = "analyze" }, "the name is used by another step"},
		{"item outside a forEach", func(s []v1alpha1.Step) { s[2].Parallel.Branches[0].Steps[0].Agent.Message = "${{ item.number }}" }, "item is not available here"},
		{"items reads item", func(s []v1alpha1.Step) { s[3].ForEach.Items = "${{ item.prs }}" }, "items: "},
		{"a branch reads another branch", func(s []v1alpha1.Step) {
			s[2].Parallel.Branches[1].Steps[0].Agent.Message = "${{ steps.security.output.text }}"
		}, "steps.security is not an earlier step"},
		{"a step after a forEach reads a body step", func(s []v1alpha1.Step) { s[4].Agent.Message = "${{ steps.review.output.text }}" }, "steps.review is not an earlier step"},
		{"retry on a parallel", func(s []v1alpha1.Step) { s[2].Retry = &v1alpha1.RetryPolicy{MaxAttempts: 2} }, "retry is not allowed on a parallel or forEach"},
		{"retry on a forEach", func(s []v1alpha1.Step) { s[3].Retry = &v1alpha1.RetryPolicy{MaxAttempts: 2} }, "retry is not allowed on a parallel or forEach"},
		{"an approval title that is the same for every item", func(s []v1alpha1.Step) { s[3].ForEach.Steps[1].Approval.Title = "Merge ${{ input.pr }}?" }, "title and body read nothing that changes per item"},
		{"unknown onFailure", func(s []v1alpha1.Step) { s[3].ForEach.OnFailure = "wait" }, `unknown onFailure "wait"`},
		{"a negative concurrency", func(s []v1alpha1.Step) { s[3].ForEach.Concurrency = -1 }, "concurrency is -1, must be from 1 to 50"},
		{"a concurrency over the CRD's maximum", func(s []v1alpha1.Step) { s[3].ForEach.Concurrency = 51 }, "concurrency is 51"},
		{"a fan-out that is also an agent", func(s []v1alpha1.Step) { s[2].Agent = &v1alpha1.AgentStep{Message: "x"} }, "set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wf := fanOut()
			tt.mutate(wf.Spec.Steps)
			_, err := Compile(wf, 0)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

func TestCompileCorrelation(t *testing.T) {
	keys := map[string]string{"commit": "${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}"}
	c, bad := CompileCorrelation(&v1alpha1.Correlation{Keys: keys})
	if len(bad) != 0 || c.Retention != ir.MaxRetention || !reflect.DeepEqual(c.Keys, keys) {
		t.Errorf("correlation = %+v, bad = %v", c, bad)
	}
	c, _ = CompileCorrelation(&v1alpha1.Correlation{Keys: keys, Retention: metav1.Duration{Duration: time.Hour}})
	if c.Retention != time.Hour {
		t.Errorf("retention = %v", c.Retention)
	}
	// A broken key is left out on its own, and the others still compile.
	c, bad = CompileCorrelation(&v1alpha1.Correlation{Keys: map[string]string{"pr": "${{ input.pr }}", "commit": keys["commit"]}})
	if err := bad["pr"]; err == nil || !strings.Contains(err.Error(), "keys.pr: ") || !strings.Contains(err.Error(), "input is not available here") {
		t.Errorf("bad = %v", bad)
	}
	if len(bad) != 1 || !reflect.DeepEqual(c.Keys, keys) {
		t.Errorf("keys = %v, bad = %v", c.Keys, bad)
	}
}

// TestADescriptionIsInTheDigest wants a new revision for a changed description, and the old
// digest for a Workflow without one, as exampleDigests pins too.
func TestADescriptionIsInTheDigest(t *testing.T) {
	digest := func(description string) string {
		wf := loop(t)
		ci := wf.Spec.Stages["ci"]
		ci.Description = description
		wf.Spec.Stages["ci"] = ci
		def, err := Compile(wf, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := def.Descriptions()["ci"]; got != description {
			t.Errorf("the definition describes ci as %q, want %q", got, description)
		}
		return def.Digest
	}
	if none, one, other := digest(""), digest("Wait for CI"), digest("Wait for the checks"); none == one || one == other {
		t.Errorf("the digests are %s, %s and %s, want three", none, one, other)
	}
}

func resulting(r v1alpha1.ConversationResult) func(*v1alpha1.Workflow) {
	return func(wf *v1alpha1.Workflow) { wf.Spec.Conversation = &v1alpha1.Conversation{Result: &r} }
}

func TestCompileErrors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*v1alpha1.Workflow)
		want   string
	}{
		{"unknown policy", func(w *v1alpha1.Workflow) { w.Spec.Steps[1].Approval.Policy = "nope" }, "unknown policy"},
		{"agent step names an unknown policy", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Agent.Policy = "nope" }, `step "analyze": unknown policy "nope"`},
		{"bad data expression", func(w *v1alpha1.Workflow) {
			w.Spec.Steps[0].Agent.Data = map[string]string{"diff": "${{ steps.approve.output }}"}
		}, `step "analyze": data.diff: `},
		{"blank message", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Agent.Message = " \n" }, `step "analyze": message is blank`},
		{"bad message expression", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Agent.Message = "${{ input. }}" }, "analyze"},
		{"an expression in a description", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Description = "Fix ${{ input.issue }}" }, `step "analyze": description: it is plain text`},
		{"an unclosed expression in a description", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Description = "Fix ${{ input.issue" }, `step "analyze": description: it is plain text`},
		{"an unclosed expression in a message", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Agent.Message = "Fix ${{ input.issue" }, `step "analyze": message: "${{ input.issue": this ${{ has no }}`},
		{"a bad expression over two lines", func(w *v1alpha1.Workflow) {
			w.Spec.Steps[1].Approval.Title = "${{ steps.nope.output\n.text }} Approve?"
		}, `title: "steps.nope.output\n.text": steps.nope is not an earlier step`},
		{"bad if", func(w *v1alpha1.Workflow) { w.Spec.Steps[1].If = "((" }, "if"},
		{"bad output", func(w *v1alpha1.Workflow) { w.Spec.Output["x"] = "${{ nope.a }}" }, "output"},
		{"if reads a later step", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].If = "steps.approve.output.approved" }, "steps.approve is not an earlier step"},
		{"if reads visits on a step of a workflow without stages", func(w *v1alpha1.Workflow) { w.Spec.Steps[1].If = "steps.analyze.visits > 1" }, "steps.analyze.visits: only a stage has visits"},
		{"message reads a misspelled step", func(w *v1alpha1.Workflow) { w.Spec.Steps[1].Approval.Title = "${{ steps.analyse.output.text }}" }, "steps.analyse is not an earlier step"},
		{"body reads a misspelled step", func(w *v1alpha1.Workflow) { w.Spec.Steps[1].Approval.Body = "${{ steps.analyse.output.text }}" }, "body: "},
		{"output reads an unknown step", func(w *v1alpha1.Workflow) { w.Spec.Output["x"] = "${{ steps.nope.output }}" }, "steps.nope is not an earlier step"},
		{"unknown separationOfDuties", func(w *v1alpha1.Workflow) {
			p := w.Spec.HumanPolicies["reviewers"]
			p.SeparationOfDuties = "excludeEveryone"
			w.Spec.HumanPolicies["reviewers"] = p
		}, "unknown separationOfDuties"},
		{"unknown onDeadline", func(w *v1alpha1.Workflow) {
			p := w.Spec.HumanPolicies["reviewers"]
			p.OnDeadline = "shrug"
			w.Spec.HumanPolicies["reviewers"] = p
		}, "unknown onDeadline"},
		{"unknown onReject", func(w *v1alpha1.Workflow) { w.Spec.Steps[1].Approval.OnReject = "retry" }, "unknown onReject"},
		{"allowedSenders names an unknown policy", func(w *v1alpha1.Workflow) {
			w.Spec.Conversation = &v1alpha1.Conversation{AllowedSenders: &v1alpha1.Senders{Policies: []string{"nope"}}}
		}, `conversation.allowedSenders: unknown policy "nope"`},
		{"allowedSenders names no one", func(w *v1alpha1.Workflow) {
			w.Spec.Conversation = &v1alpha1.Conversation{AllowedSenders: &v1alpha1.Senders{}}
		}, "conversation.allowedSenders: name at least one person"},
		{"checklist names no step", func(wf *v1alpha1.Workflow) {
			wf.Spec.Conversation = &v1alpha1.Conversation{Checklist: []string{"analyze", "nope"}}
		}, `conversation.checklist: "nope" is not a top-level step or a stage`},
		{"a report reads a later step", func(wf *v1alpha1.Workflow) { wf.Spec.Steps[0].Report = "${{ steps.approve.status }}" }, `step "analyze": report: `},
		{"allowedStarters with a report that reads event", func(wf *v1alpha1.Workflow) {
			wf.Spec.Steps[0].Report = "${{ event.data.pr }}"
			wf.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
		}, `step "analyze": report: "event.data.pr": event is not available here`},
		{"a result reads no step", resulting(v1alpha1.ConversationResult{Text: "${{ steps.nope.status }}"}), "conversation.result.text: "},
		{"a link's address doesn't parse", resulting(v1alpha1.ConversationResult{Links: []v1alpha1.ResultLink{{Text: "View", URL: "${{ input. }}"}}}), "conversation.result.links[0].url: "},
		{"a link's text is an expression", resulting(v1alpha1.ConversationResult{Links: []v1alpha1.ResultLink{{Text: "${{ input.a }}", URL: "https://x.example"}}}), "conversation.result.links[0].text: it is plain text"},
		{"a quote of a step without a report", resulting(v1alpha1.ConversationResult{Quote: "analyze"}), `conversation.result.quote: "analyze" is not a top-level step or a stage with a report`},
		{"title doesn't parse", titled("${{ input. }}"), "conversation.title: "},
		{"title reads a step", titled("${{ steps.analyze.output.text }}"), "conversation.title: "},
		{"asks doesn't parse", askingWait("${{ input. }}"), `step "ci": asks: `},
		{"asks reads the event", askingWait("Look at ${{ event.data.pr }}"), `step "ci": asks cannot read event`},
		{"asks in a parallel", func(wf *v1alpha1.Workflow) {
			askingWait("Go.")(wf)
			inner := wf.Spec.Steps[len(wf.Spec.Steps)-1].LeafStep
			wf.Spec.Steps[len(wf.Spec.Steps)-1] = v1alpha1.Step{Name: "both", Parallel: &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{{Steps: []v1alpha1.LeafStep{inner}}}}}
		}, "asks is only for a top-level step or a stage"},
		{"now doesn't parse", waitingFor("${{ input. }}"), `step "ci": now: `},
		{"now reads the event", waitingFor("Look at ${{ event.data.pr }}"), `step "ci": now cannot read event`},
		{"now in a parallel", func(wf *v1alpha1.Workflow) {
			waitingFor("Waiting.")(wf)
			inner := wf.Spec.Steps[len(wf.Spec.Steps)-1].LeafStep
			wf.Spec.Steps[len(wf.Spec.Steps)-1] = v1alpha1.Step{Name: "both", Parallel: &v1alpha1.ParallelStep{Branches: []v1alpha1.Branch{{Steps: []v1alpha1.LeafStep{inner}}}}}
		}, "now is only for a top-level step or a stage"},
		{"a filter reads arrived", func(wf *v1alpha1.Workflow) {
			askingWait("Go.")(wf)
			wf.Spec.Steps[len(wf.Spec.Steps)-1].WaitEvent.Filter = "arrived.size() > 1"
		}, `step "ci": filter: arrived is not available here: only the asks and the now of a top-level waitEvent read it`},
		{"a message reads arrived", func(wf *v1alpha1.Workflow) { wf.Spec.Steps[0].Agent.Message = "${{ arrived }}" }, "arrived is not available here: only the asks and the now"},
		{"a forEach reads arrived", func(wf *v1alpha1.Workflow) {
			wf.Spec.Steps = append(wf.Spec.Steps, v1alpha1.Step{Name: "each", ForEach: &v1alpha1.ForEachStep{Items: "${{ [1] }}", Steps: []v1alpha1.LeafStep{
				{Name: "one", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "a"}, Message: "${{ string(item) + string(arrived.size()) }}"}}}}})
		}, "arrived is not available here: only the asks and the now"},
		{"about doesn't parse", telling("${{ input. }}"), "conversation.about: "},
		{"about reads no step", telling("${{ steps.nope.output.text }}"), "conversation.about: "},
		{"allowedStarters with an about that reads event", func(w *v1alpha1.Workflow) {
			telling("${{ event.data.pr }}")(w)
			w.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
		}, `conversation.about: "event.data.pr": event is not available here`},
		{"allowedStarters with a title that reads event", func(w *v1alpha1.Workflow) {
			titled("${{ event.data.pr }}")(w)
			w.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
		}, `conversation.title: "event.data.pr": event is not available here: allowedStarters is set`},
		{"allowedStarters names an unknown policy", func(w *v1alpha1.Workflow) {
			w.Spec.AllowedStarters = &v1alpha1.Starters{Policies: []string{"nope"}}
		}, `allowedStarters: unknown policy "nope"`},
		{"allowedStarters names no one", func(w *v1alpha1.Workflow) { w.Spec.AllowedStarters = &v1alpha1.Starters{} }, "allowedStarters: name at least one person"},
		{"a request that isn't a phrase", requested(nil, v1alpha1.StartRequest{Text: "<issue>"}), "allowedStarters.requests[0].text: a phrase starts with a word"},
		{"a request's input repeats a value", requested(nil, v1alpha1.StartRequest{Text: "fix <issue>", Input: map[string]string{"issue": "7"}}), `allowedStarters.requests[0].input: text sets "issue" too`},
		{"a request's input holds an expression", requested(nil, v1alpha1.StartRequest{Text: "fix <issue>", Input: map[string]string{"repo": "${{ input.repo }}"}}), `allowedStarters.requests[0].input: "repo" is a fixed text`},
		{"a button on a phrase with values", requested(nil, v1alpha1.StartRequest{Text: "fix <issue:number> in <repo>", Button: "Fix it"}), `allowedStarters.requests[0].button: the phrase has values (issue, repo) that only text can fill, so a button can't start it`},
		{"a threadInput that an expression can't read", requested(nil, v1alpha1.StartRequest{Text: "build this", ThreadInput: "the-talk"}), `allowedStarters.requests[0].threadInput: "the-talk" isn't a key that an expression can read as input.the-talk, so use letters, digits and _, starting with a letter`},
		{"a threadInput that a value of the phrase sets", requested(nil, v1alpha1.StartRequest{Text: "build <talk>", ThreadInput: "talk"}), `allowedStarters.requests[0].threadInput: text sets "talk" too, so pick a key that its values don't use`},
		{"a threadInput that the fixed input sets", requested(nil, v1alpha1.StartRequest{Text: "build this", Input: map[string]string{"talk": "none"}, ThreadInput: "talk"}), `allowedStarters.requests[0].threadInput: input sets "talk" too, so remove it there or pick another key`},
		{"a threadInput in a run without a thread", func(wf *v1alpha1.Workflow) {
			requested(nil, v1alpha1.StartRequest{Text: "build this", ThreadInput: "talk"})(wf)
			wf.Spec.Conversation = &v1alpha1.Conversation{Place: v1alpha1.PlaceNone}
		}, "conversation.place: none can't go with allowedStarters.requests"},
		{"a concurrency key that reads the event", func(w *v1alpha1.Workflow) {
			w.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}, ConcurrencyKey: "${{ event.id }}"}
		}, "allowedStarters.concurrencyKey: "},
		{"requests for a run without a thread", func(wf *v1alpha1.Workflow) {
			requested(nil, v1alpha1.StartRequest{Text: "fix <issue>"})(wf)
			wf.Spec.Conversation = &v1alpha1.Conversation{Place: v1alpha1.PlaceNone}
		}, "conversation.place: none can't go with allowedStarters.requests"},
		{"a channel for a run that nobody can ask for", func(wf *v1alpha1.Workflow) {
			wf.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
			wf.Spec.Conversation = &v1alpha1.Conversation{Place: v1alpha1.PlaceChannel}
		}, "conversation.place: channel needs allowedStarters.requests"},
		{"a channel for a run without allowedStarters", func(wf *v1alpha1.Workflow) {
			wf.Spec.Conversation = &v1alpha1.Conversation{Place: v1alpha1.PlaceChannel}
		}, "conversation.place: channel needs allowedStarters.requests"},
		{"requests for agents only", requested(&v1alpha1.Starters{Agents: []string{"factory"}}, v1alpha1.StartRequest{Text: "fix <issue>"}), "allowedStarters.requests: only a person asks this way"},
		{"allowedStarters with a step that reads event", func(w *v1alpha1.Workflow) {
			w.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
			w.Spec.Steps[0].Agent.Message = "Review ${{ event.data.pr }}"
		}, `step "analyze": message: "event.data.pr": event is not available here: allowedStarters is set, and a run started through the inbox or by another Workflow has no event`},
		{"allowedStarters with an output that reads event", func(w *v1alpha1.Workflow) {
			w.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"alice"}}
			w.Spec.Output = map[string]string{"pr": "${{ has(event.data) ? event.data.pr : input.pr }}"}
		}, `output "pr": `},
		{"data sets the messages key", func(w *v1alpha1.Workflow) { w.Spec.Steps[0].Agent.Data = map[string]string{"messages": "x"} }, `data.messages: the engine sets this key`},
		{"reminders too often", func(w *v1alpha1.Workflow) { remind(w, 30*time.Second) }, `policy "reviewers": remind.every is 30s, must be at least 1m0s`},
		{"no reminder before the deadline", func(w *v1alpha1.Workflow) { remind(w, time.Hour) }, "remind.every is 1h0m0s, must be shorter than the 1h0m0s deadline"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wf := valid()
			tt.mutate(wf)
			_, err := Compile(wf, 0)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

// TestConversationDetail has the compiled definition carry conversation.detail, and leave it out, so that no digest
// changes, when the Workflow sets none.
func TestConversationDetail(t *testing.T) {
	wf := valid()
	def, err := Compile(wf, 0)
	require.NoError(t, err)
	require.Empty(t, def.Detail)
	wf.Spec.Conversation = &v1alpha1.Conversation{Detail: v1alpha1.DetailFull}
	def, err = Compile(wf, 0)
	require.NoError(t, err)
	require.Equal(t, ir.DetailFull, def.Detail)
}
