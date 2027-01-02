// Package ir is the compiled workflow definition. The interpreter reads only this,
// never the CRD types, and each run carries its own copy. The compiler's copy shares no
// storage with the CR (TestCompiledDefinitionSharesNoStorageWithTheCR).
package ir

import (
	"iter"
	"slices"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

// Version is bumped for changes the current interpreter can't read.
const Version = 1

// GraphVersion is the version of a definition with stages. A worker refuses a version it
// doesn't know (TestUnknownDefinitionVersionIsRejected).
const GraphVersion = 2

// DefaultSessionIdleBudget is the longest an agent step waits for a person when the engine
// sets no budget. It sits under kagent's default 7-day sessions.idleTtl, after which kagent
// deletes a waiting session.
const DefaultSessionIdleBudget = 6 * 24 * time.Hour

// Definition is one immutable compiled workflow.
type Definition struct {
	Version   int
	Namespace string
	Name      string
	Digest    string
	Steps     []Step
	Output    map[string]string
	// Inputs are what the Workflow declares. Nil means that a run takes anything.
	Inputs []Input `json:",omitempty"`
	// SessionIdleBudget is the engine's limit on a human wait in an agent step, pinned here
	// so a run keeps the one it started with. Zero means DefaultSessionIdleBudget, and is
	// omitted so a definition compiled without one keeps its digest.
	SessionIdleBudget time.Duration `json:",omitempty"`
	// Start and Stages are set instead of Steps when the workflow runs as a graph. Stages
	// are sorted by name.
	Start  string  `json:",omitempty"`
	Stages []Stage `json:",omitempty"`
	// Title is a template that says what a run is about, or "".
	Title string `json:",omitempty"`
	// About says more of what a run is about, or is nil.
	About *About `json:",omitempty"`
	// Place says when a run gets a thread. "" and any value without a constant here mean at its start.
	Place Place `json:",omitempty"`
	// Detail says how much of an agent's work the run's thread shows. "" is short.
	Detail Detail `json:",omitempty"`
	// Checklist names the steps or stages a run's checklist shows, in its order. Nil means all of
	// them.
	Checklist []string `json:",omitempty"`
	// Agent is the agent that answers people in a run's thread, or "".
	Agent string `json:",omitempty"`
	// Result is what the last message of a run's thread adds, or nil.
	Result *Result `json:",omitempty"`
	// MessagesTo are the only stages whose agents take messages. Nil means that every agent step does.
	MessagesTo []string `json:",omitempty"`
	// Senders says who may send the run a message. Nil means the run's initiator and every
	// step policy's users and groups.
	Senders *Senders `json:",omitempty"`
	// Starters says who may start a run through the inbox or the startRun tool. Nil means
	// nobody.
	Starters *Senders `json:",omitempty"`
	// AgentWritten says that the Workflow carries the kworkflow.dev/authored-by label or the
	// kworkflow.dev/approval-gated annotation, so it can't call a Workflow or be called
	// (TestWhoMayCall).
	AgentWritten bool `json:",omitempty"`
}

// About is a Workflow's conversation.about. Reads names the steps that Text reads, sorted.
type About struct {
	Text  string
	Reads []string `json:",omitempty"`
}

// Place is a Workflow's conversation.place.
type Place string

const (
	// PlaceWhenNeeded gives a run a thread when it needs a person or fails.
	PlaceWhenNeeded Place = "whenNeeded"
	PlaceNone       Place = "none"
	// PlaceChannel shows a run that a person asked for in a channel of its own.
	PlaceChannel Place = "channel"
)

// Detail is a Workflow's conversation.detail.
type Detail string

// DetailFull has the thread show what each agent writes and which tools it calls.
const DetailFull Detail = "full"

// Result is what a run leaves for a person. A Definition has templates in Text and in each link's
// URL, and a run's status has what they gave. Quote names a step with a Report.
type Result struct {
	Text  string `json:"text,omitempty"`
	Links []Link `json:"links,omitempty"`
	Quote string `json:"quote,omitempty"`
}

// Link is a button that opens URL. Text is never a template.
type Link struct {
	Text string `json:"text"`
	URL  string `json:"url"`
}

// Senders are who may send a run a message. Starter is the run's initiator.
type Senders struct {
	Starter bool     `json:",omitempty"`
	Users   []string `json:",omitempty"`
	Groups  []string `json:",omitempty"`
	// Agents may start a run through the startRun tool. Only Starters sets it.
	Agents []string `json:",omitempty"`
	// Workflows may call the Workflow with a workflow step. Only Starters sets it.
	Workflows []string `json:",omitempty"`
}

// AllSteps returns the steps, then each stage's step.
func (d *Definition) AllSteps() []Step {
	out := slices.Clone(d.Steps)
	for _, s := range d.Stages {
		out = append(out, s.Step)
	}
	return out
}

// Descriptions are the steps' descriptions by step name, also of the steps inside a parallel
// or a forEach. A step without one is left out.
func (d *Definition) Descriptions() map[string]string {
	out := map[string]string{}
	top := d.AllSteps()
	for _, s := range append(top, slices.Collect(Leaves(top))...) {
		if s.Description != "" {
			out[s.Name] = s.Description
		}
	}
	return out
}

// ExcludesInitiator says whether a human task in d keeps the run's initiator from answering.
func (d *Definition) ExcludesInitiator() bool {
	for leaf := range Leaves(d.AllSteps()) {
		if leaf.Approval != nil && leaf.Approval.Policy.ExcludeInitiator || leaf.Agent != nil && leaf.Agent.Policy != nil && leaf.Agent.Policy.ExcludeInitiator {
			return true
		}
	}
	return false
}

// End is the transition target that ends a run.
const End = "end"

// MaxDocuments is how many steps and stages of a Workflow may have a document.
const MaxDocuments = 8

// DefaultMaxVisits is how many times a stage may run when it doesn't say, and
// MaxMaxVisits the most it may say, as the CRD allows.
const (
	DefaultMaxVisits = 10
	MaxMaxVisits     = 50
)

// Stage is a step that runs as part of a graph, and where the run goes after it.
type Stage struct {
	Step
	Next      []Transition
	MaxVisits int
}

// Transition is taken when When is empty or true. To is a stage or End.
type Transition struct {
	When string `json:",omitempty"`
	To   string
}

// Policy says who may answer a human task.
type Policy struct {
	Users            []string
	Groups           []string
	ExcludeInitiator bool
	Deadline         time.Duration
	FailOnDeadline   bool
	Remind           *Remind `json:",omitempty"`
}

// Remind starts Agent every interval while a human task is open.
type Remind struct {
	Every time.Duration
	Agent string
}

// StepKind says which of a Step's bodies is set.
type StepKind string

const (
	KindAgent     StepKind = "agent"
	KindApproval  StepKind = "approval"
	KindWaitEvent StepKind = "wait_event"
	KindParallel  StepKind = "parallel"
	KindForEach   StepKind = "for_each"
	KindWorkflow  StepKind = "workflow"
)

// Document is a template for the text that a top-level agent step makes, which the run counts versions of.
type Document struct {
	Name string
	Text string
	// Read says that a template reads the document in a way that may need its text, so the run keeps the text in the
	// input of every activity.
	Read bool `json:",omitempty"`
}

// Step is one compiled step. Kind names the one body that is set. The bodies added after
// the first release are omitted when empty, so definitions without one keep their digest.
type Step struct {
	Name        string
	Description string `json:",omitempty"`
	// Report is a template that says what came out of a top-level step, or "".
	Report string `json:",omitempty"`
	// Document is the text that an agent step makes for people, or nil.
	Document    *Document `json:",omitempty"`
	Kind        StepKind
	If          string
	Timeout     time.Duration
	MaxAttempts int
	Agent       *AgentStep
	Approval    *ApprovalStep
	WaitEvent   *WaitEventStep `json:",omitempty"`
	Parallel    *ParallelStep  `json:",omitempty"`
	ForEach     *ForEachStep   `json:",omitempty"`
	Workflow    *WorkflowStep  `json:",omitempty"`
}

// Leaves yields every agent, approval, waitEvent and workflow step, top-level or inside a
// parallel or forEach, in definition order.
func Leaves(steps []Step) iter.Seq[Step] {
	return func(yield func(Step) bool) {
		for _, s := range steps {
			lists := [][]Step{{s}}
			switch {
			case s.Parallel != nil:
				lists = s.Parallel.Branches
			case s.ForEach != nil:
				lists = [][]Step{s.ForEach.Steps}
			}
			for _, list := range lists {
				for _, leaf := range list {
					if !yield(leaf) {
						return
					}
				}
			}
		}
	}
}

// Reach is the names in from and every name that edges lead to from them.
func Reach(from []string, edges map[string][]string) map[string]bool {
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

// WorkflowStep calls the Workflow named Workflow: it starts a run of it in the same
// namespace and waits for the run to end.
type WorkflowStep struct {
	Workflow string
	Input    map[string]string
	// ContinueOnFailure makes a call that fails a result that later steps read.
	ContinueOnFailure bool
}

// ParallelStep runs each branch's steps in order, and the branches at the same time.
// Without ContinueOnFailure, a failed branch cancels the others.
type ParallelStep struct {
	Branches          [][]Step
	ContinueOnFailure bool
}

// MaxItems is the most elements a forEach runs. At up to 40 events per item of the release
// review's body, measured by TestFanOutRespectsLimits, it keeps a run's history about 20%
// under Temporal's 10,240-event warning.
const MaxItems = 200

// DefaultConcurrency is how many items a forEach runs at once when it doesn't say, and
// MaxConcurrency the most it may say, as the CRD allows.
const (
	DefaultConcurrency = 5
	MaxConcurrency     = 50
)

// ForEachStep runs Steps once per element of the list Items returns, at most Concurrency
// at once. Without ContinueOnFailure, a failed item cancels the others.
type ForEachStep struct {
	Items             string
	Concurrency       int
	Steps             []Step
	ContinueOnFailure bool
}

// AgentStep runs a task on a kagent agent. Policy is nil when the agent may not pause.
type AgentStep struct {
	Agent   string
	Message string
	Data    map[string]string
	Policy  *Policy
	// ContinueFrom is the agent stage whose conversation this step continues.
	ContinueFrom string `json:",omitempty"`
	// FailOnMissing fails the step when ContinueFrom's session is gone, instead of opening
	// a new one.
	FailOnMissing bool `json:",omitempty"`
	// AskFirst is the step whose agent gets this one's questions before a person, or nil.
	AskFirst *AskFirst `json:",omitempty"`
}

// AskFirst names the agent step Step and how long it has for an answer.
type AskFirst struct {
	Step    string
	Timeout time.Duration
}

// ApprovalStep waits for a human decision.
type ApprovalStep struct {
	Policy           Policy
	Title            string
	Body             string `json:",omitempty"`
	ContinueOnReject bool
}

// WaitEventStep waits for an event in one correlation key's mailbox. Early means Value
// reads no steps, so the run can subscribe when it starts. Inside a forEach, Early means
// Value reads no step of the body, so the forEach subscribes every item when it starts.
type WaitEventStep struct {
	Source            string
	Key               string
	Value             string
	Filter            string
	ContinueOnTimeout bool
	Early             bool
	CollectFor        time.Duration `json:",omitempty"`
	// Asks is a template that says what a person can do meanwhile, or "".
	Asks string `json:",omitempty"`
	// Now is a template that says what the run waits for now, or "".
	Now string `json:",omitempty"`
	// Live says that Asks or Now reads arrived, so the run evaluates both again when events come.
	Live bool  `json:",omitempty"`
	Show *Show `json:",omitempty"`
}

// Show is what the run's chat thread shows of an event. Filter is a condition over it, and the others are templates.
type Show struct {
	Filter string `json:",omitempty"`
	Author string
	Text   string
	Link   string `json:",omitempty"`
	Group  string `json:",omitempty"`
}

// MaxRetention is the default and the longest a mailbox keeps an event no run has
// subscribed to.
const MaxRetention = 24 * time.Hour

// Correlation is a compiled EventSource correlation. Its keys have been checked against
// the trigger scope, so the gateway only evaluates them.
type Correlation struct {
	Keys      map[string]string
	Retention time.Duration
}

// Trigger is one compiled WorkflowTrigger. Its filter, inputs and concurrency key have
// been checked against the trigger scope, so the gateway only evaluates them. Schedules
// are its schedule sources in spec order, with the cron and time zone already validated.
type Trigger struct {
	Workflow    string
	Filter      string
	Input       map[string]string
	Schedules   []Schedule
	Concurrency *Concurrency `json:",omitempty"`
}

// ConcurrencyPolicy says what an event does while a run with its key is running.
type ConcurrencyPolicy string

const (
	// Queue starts the event's run when the running one closes, keeping only the newest
	// waiting event per key.
	Queue ConcurrencyPolicy = "queue"
	// Skip drops the event.
	Skip ConcurrencyPolicy = "skip"
	// Replace cancels the running run and starts the event's run once it has closed.
	Replace ConcurrencyPolicy = "replace"
)

// Concurrency keys a trigger's runs. Key is a template over event. Group is the key
// space, as compiler.LaneGroup names it.
type Concurrency struct {
	Key    string
	Group  string
	Policy ConcurrencyPolicy
}

// Schedule is one schedule that starts the trigger's workflow: a cron, or once at At
// when At is set.
type Schedule struct {
	Cron         string
	At           time.Time
	TimeZone     string
	AllowOverlap bool
}

// Key identifies when a schedule fires: its at, or its cron and time zone. Two schedules
// with one key fire at the same times.
func (s Schedule) Key() string {
	if !s.At.IsZero() {
		return ids.Short(s.At.UTC().Format(time.RFC3339))
	}
	return ids.Short(s.Cron + "\x00" + s.TimeZone)
}

// MessagesKey is the data key an agent step receives the run's waiting messages under. The
// compiler refuses a step that sets it (TestCompileErrors).
const MessagesKey = "messages"
