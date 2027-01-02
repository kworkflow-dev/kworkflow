// Package compiler turns a Workflow CR into an immutable definition.
package compiler

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/phrase"
)

// defaultStepTimeout applies when a step doesn't set one. It has to outlast human waits.
const defaultStepTimeout = 6 * 24 * time.Hour

// defaultAskTimeout applies when askFirst doesn't set one.
const defaultAskTimeout = 5 * time.Minute

// minRemindEvery is the shortest interval between reminders.
const minRemindEvery = time.Minute

// Compile checks a Workflow's references and expressions and returns its definition.
// The CRD schema owns shape: required fields, enums, patterns and unique step names.
// Workflows reference agents by name only, so a workflow can't reach an agent outside
// its own namespace (TestCompile). idleBudget is the engine's sessionIdleBudget, and zero
// means ir.DefaultSessionIdleBudget.
func Compile(wf *v1alpha1.Workflow, idleBudget time.Duration) (*ir.Definition, error) {
	if err := budget(wf.Spec.Stages); err != nil {
		return nil, err
	}
	def := &ir.Definition{
		Version:           ir.Version,
		Namespace:         wf.Namespace,
		Name:              wf.Name,
		Output:            maps.Clone(wf.Spec.Output),
		SessionIdleBudget: idleBudget,
	}
	var errs []error
	inputs, err := lowerInputs(wf.Spec.Inputs)
	def.Inputs = inputs
	errs = append(errs, err)
	policies := map[string]ir.Policy{}
	for name, p := range wf.Spec.HumanPolicies {
		pol, err := lowerPolicy(p)
		if err != nil {
			errs = append(errs, fmt.Errorf("policy %q: %w", name, err))
		}
		policies[name] = pol
	}
	if c := wf.Spec.Conversation; c != nil && c.AllowedSenders != nil {
		var err error
		def.Senders, err = lowerSenders(c.AllowedSenders, policies)
		errs = append(errs, err)
	}
	if s := wf.Spec.AllowedStarters; s != nil {
		var err error
		def.Starters, err = lowerPeople("allowedStarters", starters(s), s.Policies, policies)
		errs = append(errs, err, checkStarters(s, inputs))
	}
	// A step may read only the steps before it, so a misspelled or later step name
	// fails here rather than mid-run. After a parallel, each inner step is read by its own
	// name. After a forEach, only the forEach is, because its steps ran once per item.
	l := &lowerer{inputs: inputNames(inputs), workflow: wf.Name, agentWritten: agentWritten(wf), policies: policies, names: map[string]bool{}, idleBudget: cmp.Or(idleBudget, ir.DefaultSessionIdleBudget)}
	if wf.Spec.AllowedStarters != nil {
		l.hidden = map[string]string{"event": "allowedStarters is set, and a run started through the inbox or by another Workflow has no event; read input instead, or read event only in a waitEvent filter"}
	}
	l.agents = map[string]bool{}
	l.documents, l.documentReads = withDocuments(wf.Spec.AllSteps()), map[string]bool{}
	errs = append(errs, checkDocuments(&wf.Spec))
	for _, s := range wf.Spec.AllSteps() {
		for _, leaf := range s.Leaves() {
			l.agents[leaf.Name] = leaf.Agent != nil
		}
	}
	seen := map[string]bool{}
	if len(wf.Spec.Steps) == 0 && len(wf.Spec.Stages) == 0 && wf.Spec.Start == "" {
		errs = append(errs, errors.New("set exactly one of steps or stages"))
	}
	if wf.Spec.Stages != nil || wf.Spec.Start != "" {
		var err error
		def.Version, def.Start = ir.GraphVersion, wf.Spec.Start
		def.Stages, seen, err = l.graph(&wf.Spec)
		errs = append(errs, err)
	}
	for _, s := range wf.Spec.Steps {
		step, err := l.step(s, seen)
		def.Steps = append(def.Steps, step)
		seen[s.Name] = true
		if s.Parallel != nil {
			for _, inner := range s.Leaves() {
				seen[inner.Name] = true
			}
		}
		if err := errors.Join(err, l.report(s.Report, seen), l.documentText(s.Document, seen)); err != nil {
			errs = append(errs, fmt.Errorf("step %q: %w", s.Name, err))
		}
	}
	for leaf := range ir.Leaves(def.Steps) {
		if leaf.Agent != nil && leaf.Agent.ContinueFrom != "" {
			errs = append(errs, fmt.Errorf("step %q: continueFrom is allowed only on a stage's agent step", leaf.Name))
		}
	}
	if c := wf.Spec.Conversation; c != nil && c.Title != "" {
		def.Title = c.Title
		if err := expr.CheckTemplate(c.Title, l.hide(expr.StepScope(nil))); err != nil {
			errs = append(errs, fmt.Errorf("conversation.title: %w", err))
		}
	}
	if c := wf.Spec.Conversation; c != nil {
		def.Place, def.Detail = ir.Place(c.Place), ir.Detail(c.Detail)
		if s := wf.Spec.AllowedStarters; c.Place == v1alpha1.PlaceNone && s != nil && len(s.Requests) > 0 {
			errs = append(errs, errors.New("conversation.place: none can't go with allowedStarters.requests, because the person who asks sees the run in their thread; use whenNeeded"))
		}
		if s := wf.Spec.AllowedStarters; c.Place == v1alpha1.PlaceChannel && (s == nil || len(s.Requests) == 0) {
			errs = append(errs, errors.New("conversation.place: channel needs allowedStarters.requests, because only a run that somebody asks for in a chat thread gets a channel of its own; use thread"))
		}
		def.Checklist = slices.Clone(c.Checklist)
		def.MessagesTo = slices.Clone(c.MessagesTo)
		errs = append(errs, checkMessagesTo(&wf.Spec))
		if c.Agent != nil {
			def.Agent = c.Agent.Name
		}
		top := def.AllSteps()
		for _, name := range c.Checklist {
			if !slices.ContainsFunc(top, func(s ir.Step) bool { return s.Name == name }) {
				errs = append(errs, fmt.Errorf("conversation.checklist: %q is not a top-level step or a stage", name))
			}
		}
		if c.About != "" {
			reads, err := expr.TemplateReads(c.About, l.hide(expr.StepScope(seen)))
			if err != nil {
				errs = append(errs, fmt.Errorf("conversation.about: %w", err))
			}
			def.About = &ir.About{Text: c.About}
			for _, read := range slices.Sorted(maps.Keys(reads)) {
				if step, ok := strings.CutPrefix(read, "steps."); ok {
					def.About.Reads = append(def.About.Reads, step)
				}
			}
		}
		if c.Result != nil {
			var err error
			def.Result, err = lowerResult(c.Result, top, l.hide(expr.StepScope(seen)))
			errs = append(errs, err)
		}
	}
	for name, v := range wf.Spec.Output {
		if err := expr.CheckTemplate(v, l.hide(expr.StepScope(seen))); err != nil {
			errs = append(errs, fmt.Errorf("output %q: %w", name, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	l.markDocumentReads(def)
	// encoding/json sorts map keys.
	canonical, err := json.Marshal(def)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(canonical)
	def.Digest = "sha256:" + hex.EncodeToString(sum[:])
	// Set after the digest, which covers the spec and not who wrote it.
	def.AgentWritten = agentWritten(wf)
	return def, nil
}

// checkMessagesTo refuses a list that no message could follow.
func checkMessagesTo(spec *v1alpha1.WorkflowSpec) error {
	to := spec.Conversation.MessagesTo
	switch {
	case to == nil:
		return nil
	case len(spec.Steps) > 0:
		return errors.New("conversation.messagesTo: only a Workflow with stages may set it, because a run of steps can't go back to an agent; leave it out, or write the steps as stages")
	case len(to) == 0:
		return errors.New("conversation.messagesTo: the list is empty; name the agent stages that take the run's messages, or leave it out so that the next agent step takes them")
	}
	var errs []error
	for _, name := range to {
		if spec.Stages[name].Agent == nil {
			errs = append(errs, fmt.Errorf("conversation.messagesTo: %q is not an agent stage; name a stage that sets agent, and not a step inside a parallel or forEach", name))
		}
	}
	return errors.Join(errs...)
}

func agentWritten(wf *v1alpha1.Workflow) bool {
	_, authored := wf.Labels[v1alpha1.AuthoredByLabel]
	_, gated := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]
	return authored || gated
}

// starters are the callers s names itself, without its policies.
func starters(s *v1alpha1.Starters) *ir.Senders {
	return &ir.Senders{Users: s.Users, Groups: s.Groups, Agents: s.Agents, Workflows: s.Workflows}
}

// checkStarters refuses a phrase that nobody could start a run with, and a key that can't be
// evaluated. They aren't in the definition, because a run doesn't read them.
func checkStarters(s *v1alpha1.Starters, inputs []ir.Input) error {
	var errs []error
	if err := expr.CheckTemplate(s.ConcurrencyKey, expr.Scope{Vars: []string{"input"}, Inputs: inputNames(inputs)}); err != nil {
		errs = append(errs, fmt.Errorf("allowedStarters.concurrencyKey: %w", err))
	}
	if len(s.Requests) > 0 && len(s.Policies)+len(s.Users)+len(s.Groups) == 0 {
		errs = append(errs, errors.New("allowedStarters.requests: only a person asks this way, so set policies, users or groups"))
	}
	for i, r := range s.Requests {
		p, err := phrase.Parse(r.Text)
		if err != nil {
			errs = append(errs, fmt.Errorf("allowedStarters.requests[%d].text: %w", i, err))
		}
		if err := checkThreadInput(i, r, p); err != nil {
			errs = append(errs, err)
		}
		if r.Button != "" && len(p.Names()) > 0 {
			errs = append(errs, fmt.Errorf("allowedStarters.requests[%d].button: the phrase has values (%s) that only text can fill, so a button can't start it", i, strings.Join(p.Names(), ", ")))
		}
		given := p.Types()
		for name := range r.Input {
			given[name] = string(v1alpha1.InputString)
		}
		if r.ThreadInput != "" {
			given[r.ThreadInput] = string(v1alpha1.InputObject)
		}
		if err := ir.CheckInputs(inputs, given); err != nil {
			errs = append(errs, fmt.Errorf("allowedStarters.requests[%d]: %w", i, err))
		}
		for _, name := range slices.Sorted(maps.Keys(r.Input)) {
			switch {
			case slices.Contains(p.Names(), name):
				errs = append(errs, fmt.Errorf("allowedStarters.requests[%d].input: text sets %q too", i, name))
			case expr.HasHole(r.Input[name]):
				errs = append(errs, fmt.Errorf("allowedStarters.requests[%d].input: %q is a fixed text and can't hold an expression", i, name))
			}
		}
	}
	return errors.Join(errs...)
}

var inputKey = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,62}$`)

// checkThreadInput refuses a threadInput key that an expression can't read, and one that a phrase's value or its
// fixed input also sets (TestCompileErrors).
func checkThreadInput(i int, r v1alpha1.StartRequest, p phrase.Phrase) error {
	at := fmt.Sprintf("allowedStarters.requests[%d].threadInput", i)
	switch _, fixed := r.Input[r.ThreadInput]; {
	case r.ThreadInput == "":
		return nil
	case !inputKey.MatchString(r.ThreadInput):
		return fmt.Errorf("%s: %q isn't a key that an expression can read as input.%s, so use letters, digits and _, starting with a letter", at, r.ThreadInput, r.ThreadInput)
	case slices.Contains(p.Names(), r.ThreadInput):
		return fmt.Errorf("%s: text sets %q too, so pick a key that its values don't use", at, r.ThreadInput)
	case fixed:
		return fmt.Errorf("%s: input sets %q too, so remove it there or pick another key", at, r.ThreadInput)
	}
	return nil
}

// Load reads the Workflow ns/name and compiles it. For one that doesn't compile, it returns
// the error and a definition with only what decides who may call it.
func Load(ctx context.Context, kube client.Reader, ns, name string, idleBudget time.Duration) (*ir.Definition, error) {
	var wf v1alpha1.Workflow
	if err := kube.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &wf); err != nil {
		return nil, err
	}
	def, err := Compile(&wf, idleBudget)
	if err != nil {
		def = &ir.Definition{Namespace: ns, Name: name, AgentWritten: agentWritten(&wf)}
		if s := wf.Spec.AllowedStarters; s != nil {
			def.Starters = starters(s)
		}
	}
	return def, err
}

func CompileRef(ctx context.Context, kube client.Reader, t *v1alpha1.WorkflowTrigger, idleBudget time.Duration) (*ir.Definition, error) {
	name := t.Spec.WorkflowRef.Name
	var wf v1alpha1.Workflow
	if err := kube.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: name}, &wf); err != nil {
		return nil, fmt.Errorf("workflow %q: %w", name, err)
	}
	return CompileApproved(t, &wf, idleBudget)
}

// CompileApproved compiles wf, the Workflow t names, if t may run it.
func CompileApproved(t *v1alpha1.WorkflowTrigger, wf *v1alpha1.Workflow, idleBudget time.Duration) (*ir.Definition, error) {
	if err := CheckApproved(t, wf); err != nil {
		return nil, err
	}
	def, err := Compile(wf, idleBudget)
	if err != nil {
		return nil, fmt.Errorf("workflow %q: %w", wf.Name, err)
	}
	if err := CheckInput(wf, t.Spec.Input); err != nil {
		return nil, err
	}
	return def, nil
}

// CheckInput compares the input that a trigger or a call gives to wf with the inputs that wf declares. Only a
// text without an expression has a known type before it runs.
func CheckInput(wf *v1alpha1.Workflow, templates map[string]string) error {
	given := map[string]string{}
	for name, tpl := range templates {
		if given[name] = ""; !expr.HasHole(tpl) {
			given[name] = string(v1alpha1.InputString)
		}
	}
	// The Workflow's own Compiled condition has the error.
	inputs, _ := lowerInputs(wf.Spec.Inputs)
	if err := ir.CheckInputs(inputs, given); err != nil {
		return fmt.Errorf("input for workflow %q: %w", wf.Name, err)
	}
	return nil
}

func lowerInputs(inputs []v1alpha1.WorkflowInput) ([]ir.Input, error) {
	var out []ir.Input
	var errs []error
	seen := map[string]bool{}
	for _, in := range inputs {
		if seen[in.Name] {
			errs = append(errs, fmt.Errorf("inputs: %q is there twice", in.Name))
		}
		seen[in.Name] = true
		low := ir.Input{Name: in.Name, Type: string(cmp.Or(in.Type, v1alpha1.InputString))}
		if in.Default != nil {
			if err := json.Unmarshal(in.Default.Raw, &low.Default); err != nil {
				errs = append(errs, fmt.Errorf("inputs: the default of %q: %w", in.Name, err))
			} else if got := ir.TypeOf(low.Default); got != low.Type {
				errs = append(errs, fmt.Errorf("inputs: the default of %q is of type %s, not %s", in.Name, got, low.Type))
			}
		}
		out = append(out, low)
	}
	return out, errors.Join(errs...)
}

func inputNames(inputs []ir.Input) map[string]bool {
	if len(inputs) == 0 {
		return nil
	}
	names := map[string]bool{}
	for _, in := range inputs {
		names[in.Name] = true
	}
	return names
}

// A Workflow deleted and created again gets a new UID, so it gets a new version.
func WorkflowVersion(wf *v1alpha1.Workflow) string {
	return string(wf.UID) + "/" + strconv.FormatInt(wf.Generation, 10)
}

func CheckApproved(t *v1alpha1.WorkflowTrigger, wf *v1alpha1.Workflow) error {
	_, marked := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]
	approved, pinned := t.Annotations[v1alpha1.ApprovedWorkflowAnnotation]
	author, labelled := t.Labels[v1alpha1.AuthoredByLabel]
	switch {
	case t.Spec.Suspend:
		return nil
	case labelled && (author == "" || wf.Labels[v1alpha1.AuthoredByLabel] != author):
		return fmt.Errorf("the trigger was authored by agent %q and workflow %q was not, so it starts no run; a person can delete the trigger, or remove its %s label to take it over",
			author, wf.Name, v1alpha1.AuthoredByLabel)
	case !marked || approved == WorkflowVersion(wf):
		return nil
	case !pinned:
		return fmt.Errorf("workflow %q was applied by an agent, so a trigger runs it only at a version it was approved for, and this trigger has no %s annotation; a person who vouches for version %s can pin the trigger to it, or remove the Workflow's %s annotation to take it over",
			wf.Name, v1alpha1.ApprovedWorkflowAnnotation, WorkflowVersion(wf), v1alpha1.ApprovalGatedAnnotation)
	case approved == "":
		return fmt.Errorf("workflow %q is version %s, and no approval has pinned a version for the trigger, so it starts no run; approve it in the inbox, or apply it again to ask for approval", wf.Name, WorkflowVersion(wf))
	}
	return fmt.Errorf("workflow %q is version %s, and the trigger was approved for version %s, so it starts no run; apply it again to ask for approval",
		wf.Name, WorkflowVersion(wf), approved)
}

// CompileTrigger checks a WorkflowTrigger's filter and inputs against the event scope.
func CompileTrigger(t *v1alpha1.WorkflowTrigger) (*ir.Trigger, error) {
	var errs []error
	if t.Spec.Filter != "" {
		if err := expr.Check(t.Spec.Filter, expr.TriggerScope); err != nil {
			errs = append(errs, fmt.Errorf("filter: %w", err))
		}
	}
	for name, v := range t.Spec.Input {
		if err := expr.CheckTemplate(v, expr.TriggerScope); err != nil {
			errs = append(errs, fmt.Errorf("input %q: %w", name, err))
		}
	}
	trig := &ir.Trigger{Workflow: t.Spec.WorkflowRef.Name, Filter: t.Spec.Filter, Input: maps.Clone(t.Spec.Input)}
	firstWith := map[string]int{}
	for i, s := range t.Spec.Sources {
		if s.Schedule == nil {
			continue
		}
		sched, err := lowerSchedule(s.Schedule)
		if err != nil {
			errs = append(errs, fmt.Errorf("sources[%d].schedule: %w", i, err))
		} else if first, ok := firstWith[sched.Key()]; ok {
			errs = append(errs, fmt.Errorf("sources[%d].schedule: fires at the same times as sources[%d].schedule", i, first))
		} else {
			firstWith[sched.Key()] = i
		}
		trig.Schedules = append(trig.Schedules, sched)
	}
	if c := t.Spec.Concurrency; c != nil {
		conc, err := lowerConcurrency(c, LaneGroup(t, c.Group))
		if err != nil {
			errs = append(errs, fmt.Errorf("concurrency: %w", err))
		}
		trig.Concurrency = conc
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return trig, nil
}

func lowerConcurrency(c *v1alpha1.TriggerConcurrency, group string) (*ir.Concurrency, error) {
	var errs []error
	if c.Key == "" {
		errs = append(errs, errors.New("key is empty"))
	} else if err := expr.CheckTemplate(c.Key, expr.TriggerScope); err != nil {
		errs = append(errs, fmt.Errorf("key: %w", err))
	}
	policy := cmp.Or(ir.ConcurrencyPolicy(c.Policy), ir.Queue)
	switch policy {
	case ir.Queue, ir.Skip, ir.Replace:
	default:
		errs = append(errs, fmt.Errorf("policy %q is not queue, skip or replace", c.Policy))
	}
	return &ir.Concurrency{Key: c.Key, Group: group, Policy: policy}, errors.Join(errs...)
}

const (
	groupHashLength = 8
	maxGroupPrefix  = validation.DNS1123LabelMaxLength - 1 - groupHashLength
)

// LaneGroup is the group whose lanes the runs of obj, a trigger or a Workflow, take turns in, where
// group is the one its spec names. An agent's object gets a group under the agent's name. The slash
// keeps it apart from every group a spec can name and from other agents' groups
// (TestAnAgentsGroupIsItsOwn for a trigger, TestStartRun for a Workflow).
func LaneGroup(obj metav1.Object, group string) string {
	if group == "" {
		group = defaultGroup(obj.GetName())
	}
	if author, authored := obj.GetLabels()[v1alpha1.AuthoredByLabel]; authored {
		return author + "/" + group
	}
	return group
}

// defaultGroup derives a concurrency group from a name. A name is a DNS subdomain, so it may have
// dots or run to 253 bytes, where a group must be a label.
func defaultGroup(name string) string {
	if len(validation.IsDNS1123Label(name)) == 0 {
		return name
	}
	prefix := strings.Trim(strings.ReplaceAll(name, ".", "-"), "-")
	if len(prefix) > maxGroupPrefix {
		prefix = strings.TrimRight(prefix[:maxGroupPrefix], "-")
	}
	return prefix + "-" + ids.Short(name)[:groupHashLength]
}

var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// CheckInterval refuses the sources of a compiled trigger when their schedules, taken together, fire
// less than limit apart in the year after now, or around a one-time schedule after that.
func CheckInterval(sources []v1alpha1.TriggerSource, limit time.Duration, now time.Time) error {
	year := now.AddDate(1, 0, 0)
	next := map[int]func(time.Time) time.Time{}
	var late []time.Time
	for i, s := range sources {
		switch {
		case s.Schedule == nil:
			continue
		case s.Schedule.At != nil:
			at := s.Schedule.At.Time
			next[i] = func(after time.Time) time.Time {
				if at.After(after) {
					return at
				}
				return time.Time{}
			}
			if at.After(year) {
				late = append(late, at)
			}
		default:
			spec, err := cronParser.Parse(s.Schedule.Cron)
			if err != nil {
				return fmt.Errorf("sources[%d].schedule: cron: %w", i, err)
			}
			zone, err := time.LoadLocation(s.Schedule.TimeZone)
			if err != nil {
				return fmt.Errorf("sources[%d].schedule: timeZone: %w", i, err)
			}
			next[i] = func(after time.Time) time.Time { return nextInZone(spec, zone, after) }
		}
	}
	if err := checkFires(sources, next, limit, now, year.Add(limit)); err != nil {
		return err
	}
	for _, at := range late {
		if err := checkFires(sources, next, limit, at.Add(-limit), at.Add(limit)); err != nil {
			return err
		}
	}
	return nil
}

// nextInZone is when spec fires next in zone. It runs spec on a clock without changes, because in a
// zone that changes its clock spec.Next can return a time before after (TestCheckInterval). An hour
// that the clock skips has no fires, and one that it repeats has them once.
func nextInZone(spec cron.Schedule, zone *time.Location, after time.Time) time.Time {
	local := after.In(zone)
	wall := time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), local.Second(), 0, time.UTC)
	for {
		if wall = spec.Next(wall); wall.IsZero() {
			return wall
		}
		at := time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), 0, 0, zone)
		if at.After(after) && sameClock(at, wall) {
			return at
		}
	}
}

func sameClock(a, b time.Time) bool { return a.Hour() == b.Hour() && a.Minute() == b.Minute() }

// checkFires refuses two fires in a row less than limit apart between from and to. next has each
// schedule's next fire after a time, by its source.
func checkFires(sources []v1alpha1.TriggerSource, next map[int]func(time.Time) time.Time, limit time.Duration, from, to time.Time) error {
	fires := map[int]time.Time{}
	for i, n := range next {
		fires[i] = n(from)
	}
	var last time.Time
	previous := 0
	for {
		source := -1
		for i := range sources {
			if at := fires[i]; !at.IsZero() && (source < 0 || at.Before(fires[source])) {
				source = i
			}
		}
		if source < 0 || fires[source].After(to) {
			return nil
		}
		at := fires[source]
		gap := at.Sub(last)
		if source == previous && sameClock(at, last) {
			// A daily cron is 23 hours apart when its zone moves the clock forward, and still daily.
			gap = gap.Round(24 * time.Hour)
		}
		switch {
		case last.IsZero() || gap >= limit:
		case source == previous:
			return fmt.Errorf("sources[%d].schedule: %q can fire %s apart, and a trigger's schedules together may fire at most once every %s; use a cron with fewer fire times",
				source, sources[source].Schedule.Cron, gap, limit)
		default:
			return fmt.Errorf("sources[%d].schedule and sources[%d].schedule can fire %s apart, and a trigger's schedules together may fire at most once every %s; move one further from the other, or remove one",
				min(source, previous), max(source, previous), gap, limit)
		}
		last, previous = at, source
		fires[source] = next[source](at)
	}
}

func lowerSchedule(s *v1alpha1.ScheduleSource) (ir.Schedule, error) {
	sched := ir.Schedule{Cron: s.Cron, TimeZone: s.TimeZone, AllowOverlap: s.Overlap == v1alpha1.OverlapAllow}
	var errs []error
	switch {
	case (s.Cron == "") == (s.At == nil):
		errs = append(errs, errors.New("set exactly one of cron or at"))
	case s.At != nil:
		sched.At = s.At.UTC().Truncate(time.Second) // the one-shot cron names whole seconds
	default:
		if _, err := cronParser.Parse(s.Cron); err != nil {
			errs = append(errs, fmt.Errorf("cron: %w", err))
		}
	}
	if _, err := time.LoadLocation(s.TimeZone); err != nil {
		errs = append(errs, fmt.Errorf("timeZone: %w", err))
	}
	return sched, errors.Join(errs...)
}

// lowerPolicy errors on an enum value the CRD doesn't allow rather than defaulting it.
func lowerPolicy(p v1alpha1.HumanPolicy) (ir.Policy, error) {
	pol := ir.Policy{Users: slices.Clone(p.Users), Groups: slices.Clone(p.Groups), Deadline: p.Deadline.Duration}
	var err error
	if pol.ExcludeInitiator, err = switchSetting("separationOfDuties", p.SeparationOfDuties, v1alpha1.SeparationNone, v1alpha1.SeparationExcludeInitiator); err != nil {
		return pol, err
	}
	if pol.FailOnDeadline, err = switchSetting("onDeadline", p.OnDeadline, v1alpha1.OnDeadlineReject, v1alpha1.OnDeadlineFail); err != nil {
		return pol, err
	}
	if r := p.Remind; r != nil {
		pol.Remind = &ir.Remind{Every: r.Every.Duration, Agent: r.AgentRef.Name}
		switch {
		case r.Every.Duration < minRemindEvery:
			return pol, fmt.Errorf("remind.every is %s, must be at least %s", r.Every.Duration, minRemindEvery)
		case pol.Deadline > 0 && r.Every.Duration >= pol.Deadline:
			return pol, fmt.Errorf("remind.every is %s, must be shorter than the %s deadline or no reminder would start", r.Every.Duration, pol.Deadline)
		}
	}
	return pol, nil
}

func lowerSenders(s *v1alpha1.Senders, policies map[string]ir.Policy) (*ir.Senders, error) {
	return lowerPeople("conversation.allowedSenders", &ir.Senders{Starter: s.Starter, Users: s.Users, Groups: s.Groups}, s.Policies, policies)
}

// lowerPeople adds the users and groups of each named policy to people, the field at path.
func lowerPeople(path string, people *ir.Senders, names []string, policies map[string]ir.Policy) (*ir.Senders, error) {
	if !people.Starter && len(names) == 0 && len(people.Users) == 0 && len(people.Groups) == 0 && len(people.Agents) == 0 && len(people.Workflows) == 0 {
		return nil, fmt.Errorf("%s: name at least one person, or leave it out", path)
	}
	out := &ir.Senders{Starter: people.Starter, Users: slices.Clone(people.Users), Groups: slices.Clone(people.Groups), Agents: slices.Clone(people.Agents), Workflows: slices.Clone(people.Workflows)}
	var errs []error
	for _, name := range names {
		pol, ok := policies[name]
		if !ok {
			errs = append(errs, fmt.Errorf("%s: unknown policy %q", path, name))
		}
		out.Users, out.Groups = append(out.Users, pol.Users...), append(out.Groups, pol.Groups...)
	}
	return out, errors.Join(errs...)
}

// lowerer lowers steps and checks that each step name is used once in the workflow, which
// the CRD checks only within one list.
type lowerer struct {
	// inputs are the names that the Workflow declares, or nil.
	inputs map[string]bool
	// workflow is the Workflow's name, and agentWritten its definition's AgentWritten.
	workflow     string
	agentWritten bool
	policies     map[string]ir.Policy
	names        map[string]bool
	idleBudget   time.Duration
	// hidden is the scope's Hidden for every expression but a waitEvent's filter.
	hidden map[string]string
	// stages are the steps that are stages, whose results also have visits.
	stages map[string]bool
	// agents are the agent steps, also those inside a parallel or forEach.
	agents map[string]bool
	// documents are the top-level steps and stages that have a document, and documentReads those that a template reads.
	documents, documentReads map[string]bool
}

func (l *lowerer) hide(s expr.Scope) expr.Scope {
	s.Hidden, s.Inputs = l.hidden, l.inputs
	s.Stages = l.stages
	s.Documents, s.DocumentReads = l.documents, l.documentReads
	return s
}

// step lowers a top-level step that may read the steps in seen.
func (l *lowerer) step(s v1alpha1.Step, seen map[string]bool) (ir.Step, error) {
	if s.Parallel == nil && s.ForEach == nil {
		step, err := l.leaf(s.LeafStep, l.hide(expr.StepScope(seen)), nil)
		step.Report, step.Document = s.Report, lowerDocument(s.Document)
		return step, err
	}
	step, errs := l.common(s.LeafStep, l.hide(expr.StepScope(seen)))
	step.Report = s.Report
	if s.Retry != nil {
		errs = append(errs, errors.New("retry is not allowed on a parallel or forEach; set it on the steps inside"))
	}
	if s.Agent != nil || s.Approval != nil || s.WaitEvent != nil || s.Workflow != nil || (s.Parallel != nil && s.ForEach != nil) {
		errs = append(errs, errors.New("set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"))
	}
	var err error
	switch {
	case s.Parallel != nil:
		step.Kind = ir.KindParallel
		step.Parallel = &ir.ParallelStep{}
		step.Parallel.ContinueOnFailure, err = switchSetting("onFailure", s.Parallel.OnFailure, v1alpha1.OnFailureFail, v1alpha1.OnFailureContinue)
		errs = append(errs, err)
		for i, b := range s.Parallel.Branches {
			branch, err := l.list(b.Steps, seen, false)
			if err != nil {
				errs = append(errs, fmt.Errorf("branches[%d]: %w", i, err))
			}
			step.Parallel.Branches = append(step.Parallel.Branches, branch)
		}
	case s.ForEach != nil:
		f := s.ForEach
		step.Kind = ir.KindForEach
		step.ForEach = &ir.ForEachStep{Items: f.Items, Concurrency: cmp.Or(f.Concurrency, ir.DefaultConcurrency)}
		if f.Concurrency < 0 || f.Concurrency > ir.MaxConcurrency {
			errs = append(errs, fmt.Errorf("concurrency is %d, must be from 1 to %d", f.Concurrency, ir.MaxConcurrency))
		}
		errs = append(errs, checkTemplate("items", f.Items, l.hide(expr.StepScope(seen))))
		step.ForEach.ContinueOnFailure, err = switchSetting("onFailure", f.OnFailure, v1alpha1.OnFailureFail, v1alpha1.OnFailureContinue)
		errs = append(errs, err)
		step.ForEach.Steps, err = l.list(f.Steps, seen, true)
		errs = append(errs, err)
	}
	return step, errors.Join(errs...)
}

// report checks a top-level step's report, which may read the steps in seen.
func (l *lowerer) report(report string, seen map[string]bool) error {
	return checkTemplate("report", report, l.hide(expr.StepScope(seen)))
}

func checkTemplate(field, template string, scope expr.Scope) error {
	if err := expr.CheckTemplate(template, scope); err != nil {
		return fmt.Errorf("%s: %w", field, err)
	}
	return nil
}

func lowerResult(r *v1alpha1.ConversationResult, top []ir.Step, scope expr.Scope) (*ir.Result, error) {
	out := &ir.Result{Text: r.Text, Quote: r.Quote}
	errs := []error{checkTemplate("conversation.result.text", r.Text, scope)}
	for i, link := range r.Links {
		if expr.HasHole(link.Text) {
			errs = append(errs, fmt.Errorf("conversation.result.links[%d].text: it is plain text, so it can't hold a ${{ }} expression; say what the link opens in every run", i))
		}
		errs = append(errs, checkTemplate(fmt.Sprintf("conversation.result.links[%d].url", i), link.URL, scope))
		out.Links = append(out.Links, ir.Link{Text: link.Text, URL: link.URL})
	}
	if r.Quote != "" && !slices.ContainsFunc(top, func(s ir.Step) bool { return s.Name == r.Quote && s.Report != "" }) {
		errs = append(errs, fmt.Errorf("conversation.result.quote: %q is not a top-level step or a stage with a report", r.Quote))
	}
	return out, errors.Join(errs...)
}

// list lowers the steps of a branch or a forEach body. Each reads the steps in before and
// the earlier steps of the list. In a body, it also reads item and index.
func (l *lowerer) list(steps []v1alpha1.LeafStep, before map[string]bool, forEach bool) ([]ir.Step, error) {
	seen := maps.Clone(before)
	scope := expr.StepScope
	var body map[string]bool
	if forEach {
		scope, body = expr.ItemScope, map[string]bool{}
	}
	var out []ir.Step
	var errs []error
	for _, s := range steps {
		step, err := l.leaf(s, l.hide(scope(seen)), body)
		if s.WaitEvent != nil && s.WaitEvent.Asks != "" {
			err = errors.Join(err, errors.New("asks is only for a top-level step or a stage, because the thread shows no row for a step inside another"))
		}
		if s.WaitEvent != nil && s.WaitEvent.Now != "" {
			err = errors.Join(err, errors.New("now is only for a top-level step or a stage, because the thread shows no row for a step inside another"))
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("step %q: %w", s.Name, err))
		}
		out = append(out, step)
		seen[s.Name] = true
		if forEach {
			body[s.Name] = true
		}
	}
	return out, errors.Join(errs...)
}

// common lowers the fields every step has.
func (l *lowerer) common(s v1alpha1.LeafStep, scope expr.Scope) (ir.Step, []error) {
	step := ir.Step{Name: s.Name, Description: s.Description, If: s.If, Timeout: cmp.Or(s.Timeout.Duration, defaultStepTimeout), MaxAttempts: 1}
	var errs []error
	if l.names[s.Name] {
		errs = append(errs, errors.New("the name is used by another step; step names are unique across the workflow"))
	}
	l.names[s.Name] = true
	if expr.HasHole(s.Description) {
		errs = append(errs, errors.New("description: it is plain text, so it can't hold a ${{ }} expression; describe what the step does in every run"))
	}
	if s.If != "" {
		if err := expr.Check(s.If, scope); err != nil {
			errs = append(errs, fmt.Errorf("if: %w", err))
		}
	}
	return step, errs
}

// leaf lowers an agent, approval, waitEvent or workflow step. body holds the earlier steps of
// the forEach body it is in, and is nil outside one.
func (l *lowerer) leaf(s v1alpha1.LeafStep, scope expr.Scope, body map[string]bool) (ir.Step, error) {
	step, errs := l.common(s, scope)
	if s.Retry != nil && s.Retry.MaxAttempts > 0 {
		step.MaxAttempts = s.Retry.MaxAttempts
	}
	var err error
	switch {
	case s.Agent != nil:
		step.Kind = ir.KindAgent
		step.Agent, err = lowerAgent(s.Agent, l.policies, scope, l.idleBudget)
		if ask := s.Agent.AskFirst; ask != nil {
			var aerr error
			step.Agent.AskFirst, aerr = l.askFirst(s.Agent, scope.Steps)
			err = errors.Join(err, aerr)
		}
	case s.Approval != nil:
		step.Kind = ir.KindApproval
		step.Approval, err = lowerApproval(s.Approval, l.policies, scope, body)
	case s.WaitEvent != nil:
		step.Kind = ir.KindWaitEvent
		step.WaitEvent, err = lowerWaitEvent(s.WaitEvent, scope, body)
	case s.Workflow != nil:
		step.Kind = ir.KindWorkflow
		if s.Retry != nil {
			errs = append(errs, errors.New("retry is not allowed on a workflow step, because a second run would repeat what the first one did; loop a stage instead"))
		}
		step.Workflow, err = l.lowerCall(s.Workflow, scope)
	default:
		err = errors.New("set exactly one of agent, approval, waitEvent or workflow")
	}
	return step, errors.Join(append(errs, err)...)
}

// askFirst lowers a's askFirst for a step that runs after the steps in before.
func (l *lowerer) askFirst(a *v1alpha1.AgentStep, before map[string]bool) (*ir.AskFirst, error) {
	ask := &ir.AskFirst{Step: a.AskFirst.Step, Timeout: cmp.Or(a.AskFirst.Timeout.Duration, defaultAskTimeout)}
	var errs []error
	switch {
	case !before[ask.Step] || !l.agents[ask.Step]:
		errs = append(errs, notBefore(ask.Step))
	case ask.Step == a.ContinueFrom:
		errs = append(errs, fmt.Errorf("askFirst %q is the step whose conversation this one continues, so the agent would ask itself", ask.Step))
	}
	if a.Policy == "" {
		errs = append(errs, errors.New("askFirst needs a policy, because a person gets each question that the other agent doesn't answer"))
	}
	if ask.Timeout < 0 {
		errs = append(errs, fmt.Errorf("askFirst.timeout is %s, must be positive", ask.Timeout))
	}
	return ask, errors.Join(errs...)
}

func notBefore(ask string) error {
	return fmt.Errorf("askFirst %q is not an agent step that can finish before this one", ask)
}

// lowerCall doesn't read the called Workflow, which can change before the call. The called run
// checks that it may run when it starts (TestWhoMayCall).
func (l *lowerer) lowerCall(w *v1alpha1.WorkflowStep, scope expr.Scope) (*ir.WorkflowStep, error) {
	var errs []error
	if l.agentWritten {
		errs = append(errs, fmt.Errorf("an agent wrote this Workflow, so it can't call another; remove the step, or a person can take the Workflow over by removing its %s label and %s annotation", v1alpha1.AuthoredByLabel, v1alpha1.ApprovalGatedAnnotation))
	}
	if w.WorkflowRef.Name == l.workflow {
		errs = append(errs, errors.New("workflowRef.name is this Workflow, and a Workflow can't run below itself; loop a stage instead"))
	}
	for _, name := range slices.Sorted(maps.Keys(w.Input)) {
		if err := expr.CheckTemplate(w.Input[name], scope); err != nil {
			errs = append(errs, fmt.Errorf("input.%s: %w", name, err))
		}
	}
	out := &ir.WorkflowStep{Workflow: w.WorkflowRef.Name, Input: maps.Clone(w.Input)}
	var err error
	out.ContinueOnFailure, err = switchSetting("onFailure", w.OnFailure, v1alpha1.OnFailureFail, v1alpha1.OnFailureContinue)
	return out, errors.Join(append(errs, err)...)
}

// switchSetting reads a setting with two values. The empty string means off.
func switchSetting[T ~string](field string, v, off, on T) (bool, error) {
	switch v {
	case "", off:
		return false, nil
	case on:
		return true, nil
	}
	return false, fmt.Errorf("unknown %s %q", field, v)
}

// readsStep says whether an expression's reads select any of steps.
func readsStep(reads, steps map[string]bool) bool {
	for name := range steps {
		if reads["steps."+name] {
			return true
		}
	}
	return false
}

// lowerWaitEvent marks the wait Early when its value reads no steps, or in a forEach body
// no step of the body. The EventSource is not read here, so Compile stays pure; the
// workflow reconciler checks the reference.
func lowerWaitEvent(w *v1alpha1.WaitEventStep, scope expr.Scope, body map[string]bool) (*ir.WaitEventStep, error) {
	var errs []error
	reads, err := expr.TemplateReads(w.Correlation.Value, scope)
	switch {
	case err != nil:
		errs = append(errs, fmt.Errorf("correlation.value: %w", err))
	case reads["event"]:
		errs = append(errs, errors.New("correlation.value cannot read event, which is the incoming event here; map what the wait needs into input in the trigger"))
	}
	live := false
	for _, text := range []struct{ field, template string }{{"asks", w.Asks}, {"now", w.Now}} {
		read, err := expr.TemplateReads(text.template, expr.WaitTextScope(scope))
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", text.field, err))
		case read["event"]:
			errs = append(errs, fmt.Errorf("%s cannot read event, because the run evaluates it before one comes; arrived has the events that came", text.field))
		}
		live = live || read[expr.Arrived]
	}
	// From here on, event is the incoming one, which a run started through the inbox gets too.
	scope.Hidden = nil
	if w.Filter != "" {
		if err := expr.Check(w.Filter, scope); err != nil {
			errs = append(errs, fmt.Errorf("filter: %w", err))
		}
	}
	early := !reads["steps"]
	if body != nil {
		early = !readsStep(reads, body)
	}
	out := &ir.WaitEventStep{
		Source: w.SourceRef.Name,
		Key:    w.Correlation.Key,
		Value:  w.Correlation.Value,
		Filter: w.Filter,
		Early:  early,

		CollectFor: w.CollectFor.Duration,
		Asks:       w.Asks,
		Now:        w.Now,
		Live:       live,
	}
	out.ContinueOnTimeout, err = switchSetting("onTimeout", w.OnTimeout, v1alpha1.OnTimeoutFail, v1alpha1.OnTimeoutContinue)
	errs = append(errs, err)
	if w.Show != nil {
		out.Show, err = lowerShow(w.Show, scope)
		errs = append(errs, err)
	}
	return out, errors.Join(errs...)
}

func lowerShow(s *v1alpha1.ShowEvent, scope expr.Scope) (*ir.Show, error) {
	var errs []error
	if s.Filter != "" {
		if err := expr.Check(s.Filter, scope); err != nil {
			errs = append(errs, fmt.Errorf("show.filter: %w", err))
		}
	}
	for _, f := range []struct {
		name, template string
		required       bool
	}{{"author", s.Author, true}, {"text", s.Text, true}, {"link", s.Link, false}, {"group", s.Group, false}} {
		if f.required && strings.TrimSpace(f.template) == "" {
			errs = append(errs, fmt.Errorf("show.%s is blank", f.name))
		} else if err := expr.CheckTemplate(f.template, scope); err != nil {
			errs = append(errs, fmt.Errorf("show.%s: %w", f.name, err))
		}
	}
	return &ir.Show{Filter: s.Filter, Author: s.Author, Text: s.Text, Link: s.Link, Group: s.Group}, errors.Join(errs...)
}

// CompileCorrelation checks each of an EventSource's correlation keys against the event
// scope and applies the default retention. A key that fails is left out and its error is
// in bad, keyed by name, so one broken key doesn't stop the others.
func CompileCorrelation(c *v1alpha1.Correlation) (corr *ir.Correlation, bad map[string]error) {
	corr = &ir.Correlation{Keys: map[string]string{}, Retention: cmp.Or(c.Retention.Duration, ir.MaxRetention)}
	bad = map[string]error{}
	for name, v := range c.Keys {
		if err := expr.CheckTemplate(v, expr.TriggerScope); err != nil {
			bad[name] = fmt.Errorf("keys.%s: %w", name, err)
			continue
		}
		corr.Keys[name] = v
	}
	return corr, bad
}

// lowerAgent rejects a policy deadline longer than the session idle budget. The budget caps
// every human wait in an agent step, so that deadline could never fire as written
// (TestAgentPolicyDeadlineMustFitTheSessionIdleBudget).
func lowerAgent(a *v1alpha1.AgentStep, policies map[string]ir.Policy, scope expr.Scope, idleBudget time.Duration) (*ir.AgentStep, error) {
	var errs []error
	if strings.TrimSpace(a.Message) == "" {
		errs = append(errs, errors.New("message is blank, so the agent has no prompt"))
	} else if err := expr.CheckTemplate(a.Message, scope); err != nil {
		errs = append(errs, fmt.Errorf("message: %w", err))
	}
	for k, v := range a.Data {
		if k == ir.MessagesKey {
			errs = append(errs, fmt.Errorf("data.%s: the engine sets this key to the messages people sent the run", k))
		}
		if err := expr.CheckTemplate(v, scope); err != nil {
			errs = append(errs, fmt.Errorf("data.%s: %w", k, err))
		}
	}
	if a.OnMissing != "" && a.ContinueFrom == "" {
		errs = append(errs, errors.New("onMissing applies only to a step with continueFrom"))
	}
	out := &ir.AgentStep{Agent: a.AgentRef.Name, Message: a.Message, Data: maps.Clone(a.Data), ContinueFrom: a.ContinueFrom, FailOnMissing: a.OnMissing == v1alpha1.OnMissingFail}
	if a.Policy != "" {
		pol, ok := policies[a.Policy]
		if !ok {
			errs = append(errs, fmt.Errorf("unknown policy %q", a.Policy))
		}
		if pol.Deadline > idleBudget {
			errs = append(errs, fmt.Errorf("policy %q has a %s deadline, longer than the engine's %s session idle budget", a.Policy, pol.Deadline, idleBudget))
		}
		out.Policy = &pol
	}
	return out, errors.Join(errs...)
}

// lowerApproval rejects an approval in a forEach whose title and body read nothing that varies per item,
// because an approver could not tell the items' tasks apart.
func lowerApproval(a *v1alpha1.ApprovalStep, policies map[string]ir.Policy, scope expr.Scope, body map[string]bool) (*ir.ApprovalStep, error) {
	var errs []error
	reads, err := expr.TemplateReads(a.Title, scope)
	if err != nil {
		errs = append(errs, fmt.Errorf("title: %w", err))
	}
	more, err := expr.TemplateReads(a.Body, scope)
	if err != nil {
		errs = append(errs, fmt.Errorf("body: %w", err))
	}
	varies := func(reads map[string]bool) bool { return reads["item"] || reads["index"] || readsStep(reads, body) }
	if len(errs) == 0 && body != nil && !varies(reads) && !varies(more) {
		errs = append(errs, errors.New("title and body read nothing that changes per item, so every item's approval looks the same; read item, index or an earlier step of the forEach"))
	}
	pol, ok := policies[a.Policy]
	if !ok {
		errs = append(errs, fmt.Errorf("unknown policy %q", a.Policy))
	}
	out := &ir.ApprovalStep{Policy: pol, Title: a.Title, Body: a.Body}
	out.ContinueOnReject, err = switchSetting("onReject", a.OnReject, v1alpha1.OnRejectFail, v1alpha1.OnRejectContinue)
	errs = append(errs, err)
	return out, errors.Join(errs...)
}
