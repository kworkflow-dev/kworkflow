// Package v1alpha1 holds the kworkflow CRD types.
//
// +kubebuilder:object:generate=true
// +groupName=kworkflow.dev
package v1alpha1

import (
	"maps"
	"slices"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// GroupVersion is the API group and version of these types.
var GroupVersion = schema.GroupVersion{Group: "kworkflow.dev", Version: "v1alpha1"}

// AddToScheme registers these types with s.
func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion,
		&Workflow{}, &WorkflowList{}, &EventSource{}, &EventSourceList{}, &WorkflowTrigger{}, &WorkflowTriggerList{}, &Person{}, &PersonList{}, &Group{}, &GroupList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}

// SeparationOfDuties says whether the run's initiator may respond.
// +kubebuilder:validation:Enum=none;excludeInitiator
type SeparationOfDuties string

const (
	SeparationNone             SeparationOfDuties = "none"
	SeparationExcludeInitiator SeparationOfDuties = "excludeInitiator"
)

// OnDeadline is what a missed deadline does.
// +kubebuilder:validation:Enum=reject;fail
type OnDeadline string

const (
	OnDeadlineReject OnDeadline = "reject"
	OnDeadlineFail   OnDeadline = "fail"
)

// OnReject is what a rejection does to the run.
// +kubebuilder:validation:Enum=fail;continue
type OnReject string

const (
	OnRejectFail     OnReject = "fail"
	OnRejectContinue OnReject = "continue"
)

// HumanPolicy says who may answer a human task and what happens if nobody does.
// +kubebuilder:validation:XValidation:rule="has(self.users) || has(self.groups)",message="set users or groups"
type HumanPolicy struct {
	// Users who may respond.
	// +optional
	Users []string `json:"users,omitempty"`
	// Groups whose members may respond.
	// +optional
	Groups []string `json:"groups,omitempty"`
	// SeparationOfDuties set to excludeInitiator stops the run's initiator responding. The
	// inbox matches the initiator by each responder's account in the initiator's system. For
	// GitHub it compares the numeric user IDs, or the logins when one side has no ID. A step
	// whose run has an initiator the inbox can't map fails when its task would open.
	// +optional
	SeparationOfDuties SeparationOfDuties `json:"separationOfDuties,omitempty"`
	// Deadline for a response, as a Go duration. On an agent step it may not exceed the engine's session idle budget.
	// +optional
	Deadline metav1.Duration `json:"deadline,omitzero"`
	// OnDeadline says what a missed deadline does. With reject, it denies an agent's tool call and
	// rejects an approval with onReject set to continue. Any other task fails its step. With fail,
	// every task does.
	// +optional
	OnDeadline OnDeadline `json:"onDeadline,omitempty"`
	// Remind starts a notifier agent on an interval while the task is open.
	// +optional
	Remind *Remind `json:"remind,omitempty"`
}

// Remind starts a notifier agent every interval while a human task is open. The agent
// decides who to tell; who may respond is still only the policy's users and groups.
type Remind struct {
	// Every is the interval between reminders, as a Go duration of at least 1m.
	// +required
	Every metav1.Duration `json:"every"`
	// AgentRef names an Agent in the workflow's namespace. Cross-namespace references are not allowed.
	// +required
	AgentRef LocalRef `json:"agentRef"`
}

// AgentStep runs one kagent agent task in its own session.
type AgentStep struct {
	// AgentRef names an Agent in the workflow's namespace. Cross-namespace references are not allowed.
	// +required
	AgentRef LocalRef `json:"agentRef"`
	// Message is the prompt. May contain ${{ }} expressions. A blank message doesn't
	// compile, and a message that renders blank fails the step.
	// +required
	Message string `json:"message"`
	// Data is sent after the message as a fenced JSON block labelled as content rather
	// than instructions. Put untrusted content here. When the worker sends a kagent token,
	// an agent on a kagent Harness gets it in a second text part. Any other agent gets it
	// in the message's text part.
	// +optional
	Data map[string]string `json:"data,omitempty"`
	// Policy answers the agent's questions and tool approvals. Without one, a pause fails the step.
	// +optional
	Policy string `json:"policy,omitempty"`
	// ContinueFrom names an agent stage that runs before this one, whose kagent session
	// this step continues. The agent gets the message as a new turn, with the earlier turns
	// in context. Only a stage's own agent step may set it, and only for a stage with the
	// same agentRef. The step continues the session of the named stage's latest successful
	// visit, and opens a new session when there is none or when it retries. The worker must
	// send as the identity that opened the session.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +optional
	ContinueFrom string `json:"continueFrom,omitempty"`
	// OnMissing is what the step does when the session ContinueFrom names is gone, or
	// belongs to another identity. fresh, the default, opens a new session, and fail fails
	// the step with ConversationLost. Only a step with continueFrom may set it.
	// +optional
	OnMissing OnMissing `json:"onMissing,omitempty"`
	// AskFirst asks the agent of an earlier step before a person when this step's agent pauses
	// with a question. Only a step with a policy may set it. A tool approval always goes to a
	// person.
	// +optional
	AskFirst *AskFirst `json:"askFirst,omitempty"`
}

// AskFirst names the agent that a question goes to before a person.
type AskFirst struct {
	// Step names an agent step that can have finished before this one. The question goes to the
	// session of that step's latest successful visit, and the step's result stays as it was. A
	// person gets the question when the step has not succeeded in this run, when its agent
	// fails, asks something itself or gives no answer, and after three questions in one attempt.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +required
	Step string `json:"step"`
	// Timeout is how long the question waits for that agent before a person gets it, as a Go
	// duration. It ends earlier when half of the time that this step has left has passed.
	// Defaults to 5m.
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
}

// OnMissing is what a continueFrom step does when its session is gone.
// +kubebuilder:validation:Enum=fresh;fail
type OnMissing string

const (
	OnMissingFresh OnMissing = "fresh"
	OnMissingFail  OnMissing = "fail"
)

// ApprovalStep waits for a human decision with no agent involved.
type ApprovalStep struct {
	// +required
	Policy string `json:"policy"`
	// Title is shown to the approver. May contain ${{ }} expressions.
	// +required
	Title string `json:"title"`
	// Body is Markdown shown under the title, such as the summary of a plan. May contain
	// ${{ }} expressions. A chat thread shows the start of a long one, and the inbox all of it.
	// +optional
	Body string `json:"body,omitempty"`
	// OnReject decides whether a rejection fails the run or lets it continue.
	// +optional
	OnReject OnReject `json:"onReject,omitempty"`
}

// OnTimeout is what a timed-out wait does to the run.
// +kubebuilder:validation:Enum=fail;continue
type OnTimeout string

const (
	OnTimeoutFail     OnTimeout = "fail"
	OnTimeoutContinue OnTimeout = "continue"
)

// WaitCorrelation names the mailbox a wait listens on.
type WaitCorrelation struct {
	// Key is a key name from the source's correlation.keys.
	// +required
	Key string `json:"key"`
	// Value is a template over input, run and earlier steps. It cannot read event.
	// +required
	Value string `json:"value"`
}

// WaitEventStep pauses the run until a correlated event arrives. Its output has every matching
// event that arrived by then as events, and the first as event. In a stage, an event that comes
// between two visits is there at the next.
// +kubebuilder:validation:XValidation:rule="!has(self.collectFor) || (duration(self.collectFor) >= duration('0s') && duration(self.collectFor) <= duration('10m'))",message="collectFor must be from 0s to 10m"
type WaitEventStep struct {
	// SourceRef names an EventSource in the workflow's namespace.
	// +required
	SourceRef LocalRef `json:"sourceRef"`
	// +required
	Correlation WaitCorrelation `json:"correlation"`
	// Filter is a CEL condition over each incoming event, read as event.
	// +optional
	Filter string `json:"filter,omitempty"`
	// CollectFor is how long the wait goes on after its first matching event, to return what comes
	// close behind it too, such as the comments of one review. At most 10m, and never past the
	// step's timeout. A message that ends the wait ends it at once. Defaults to 0s.
	// +optional
	CollectFor metav1.Duration `json:"collectFor,omitzero"`
	// Asks says what a person can do while the run waits, such as Review pull request
	// #${{ steps.opened.output.event.data.pull_request.number }}, or merge it. The run's chat thread
	// then says "Your turn: " and this text, and shows it in the checklist instead of the
	// description. It is a template that reads what correlation.value reads, and arrived, as now
	// does. It shows on one line, as plain text, up to 120 characters. When it is empty
	// or fails to evaluate, the thread shows the description and the run goes on. Everyone who can
	// read the thread or the run sees it. Only a top-level step or a stage can have it.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Asks string `json:"asks,omitempty"`
	// Now says what the run waits for at the moment, such as Waiting for a green CI. While it has a
	// text, the run's chat thread shows it instead of the description and of asks. Give it an empty
	// text once people can act. It is a template like asks. Both can read arrived, a list of every
	// event that has come for the wait's key value, oldest first, also those that the filter refused
	// and those that an earlier visit returned. The run evaluates a text that reads arrived when the
	// wait begins and again when events come. It shows on one line, as plain text, up to 120
	// characters. While it fails to evaluate, the thread shows the description and not asks, and
	// the run goes on. Only a top-level step or a stage can have it.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Now string `json:"now,omitempty"`
	// OnTimeout decides whether a timeout fails the step or lets the run continue.
	// +optional
	OnTimeout OnTimeout `json:"onTimeout,omitempty"`
	// Show has the run's chat thread show events, also those that the filter refuses.
	// +optional
	Show *ShowEvent `json:"show,omitempty"`
}

// ShowEvent is what the run's chat thread shows of an event. It is evaluated for each event with
// the wait's correlation value, soon after the event arrives, also while another step runs. It
// reads what the wait's filter reads. The thread says which events the run didn't pass on. No
// agent gets a shown event as a message or as a part of the thread. Everyone who can read the
// thread or the run sees it.
type ShowEvent struct {
	// Filter is a CEL condition over the event. An event that it refuses isn't shown. Leave out
	// your agents' own accounts and other bots here. Unset shows every event.
	// +optional
	Filter string `json:"filter,omitempty"`
	// Author is a template for who caused the event. At most 40 characters show. It can come
	// out empty, as with ${{ '' }}, for an event that no person wrote, such as a failed CI run.
	// The thread then names only the site.
	// +kubebuilder:validation:MinLength=1
	// +required
	Author string `json:"author"`
	// Text is a template for what they said. With an author it shows as Markdown in a quote, up to
	// about 2,000 characters, or 500 when it joins another comment's post, and fewer for many short lines. Without an author, or when
	// the wait refuses the event, it shows on one line, as plain text, up to 250 characters. An event
	// with an empty text isn't shown.
	// +kubebuilder:validation:MinLength=1
	// +required
	Text string `json:"text"`
	// Link is a template for the http or https address where people read all of it. A later event
	// with the same link replaces the one before it in its post, such as an edited comment. So give
	// each comment its own address, and not the pull request's.
	// +optional
	Link string `json:"link,omitempty"`
	// Group is a template for what belongs together, such as the ID of a review. Events with the
	// same group show in one post. An event with an empty group gets a post of its own.
	// +optional
	Group string `json:"group,omitempty"`
}

// WorkflowStep starts a run of another Workflow and waits for it to end. The run has its own
// ID, history, tasks and messages, and it keeps the calling run's initiator. The step's
// timeout bounds it. The step takes no retry, because a second run would repeat what the
// first one did.
type WorkflowStep struct {
	// WorkflowRef names a Workflow in this Workflow's namespace. Its allowedStarters.workflows
	// must list this Workflow, and an agent may have written neither. The run reads it when the
	// run starts, so an edit reaches the calls that start after it.
	// +required
	WorkflowRef LocalRef `json:"workflowRef"`
	// Input maps names to templates. The run reads them as input.
	// +optional
	Input map[string]string `json:"input,omitempty"`
	// OnFailure set to fail fails the step when the run fails, times out, is cancelled or is
	// refused. Set to continue, the step ends as failed or timed_out, with the reason in
	// output.failure.type, and the calling run goes on. Defaults to fail.
	// +optional
	OnFailure OnFailure `json:"onFailure,omitempty"`
}

// RetryPolicy retries a failed agent step in a new session.
type RetryPolicy struct {
	// MaxAttempts is how many attempts the step has in all. The step waits before each new one,
	// about 10 seconds after the first failure and up to 5 minutes after later ones. Defaults to 1.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxAttempts int `json:"maxAttempts,omitempty"`
}

// LeafStep is a step that holds no other steps, the only kind inside a parallel or forEach.
// Exactly one of agent, approval, waitEvent or workflow is set. The rule is on the lists that
// hold LeafSteps, because a rule on this type would also apply to Step, which embeds it.
type LeafStep struct {
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +required
	Name     string `json:"name"`
	LeafBody `json:",inline"`
}

// LeafBody is a LeafStep without its name. A Stage embeds it, because a stage's name is
// its key in stages.
type LeafBody struct {
	// Description says what the step does, such as "Write the fix". A run's Slack thread shows
	// it wherever it would show the step's name. It is one line of plain text and can't hold a
	// ${{ }} expression. A run keeps the descriptions it started with.
	// +kubebuilder:validation:MaxLength=80
	// +kubebuilder:validation:Pattern=`^\S([^\r\n]*\S)?$`
	// +optional
	Description string `json:"description,omitempty"`
	// If is a CEL condition. The step is skipped when it is false.
	// +optional
	If string `json:"if,omitempty"`
	// Timeout bounds the whole step attempt, as a Go duration.
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
	// +optional
	Retry *RetryPolicy `json:"retry,omitempty"`
	// +optional
	Agent *AgentStep `json:"agent,omitempty"`
	// +optional
	Approval *ApprovalStep `json:"approval,omitempty"`
	// +optional
	WaitEvent *WaitEventStep `json:"waitEvent,omitempty"`
	// +optional
	Workflow *WorkflowStep `json:"workflow,omitempty"`
}

// OnFailure is what a failed branch, item or called run does to the rest of the run.
// +kubebuilder:validation:Enum=fail;continue
type OnFailure string

const (
	OnFailureFail     OnFailure = "fail"
	OnFailureContinue OnFailure = "continue"
)

// Branch is one list of steps in a parallel, run in order.
type Branch struct {
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:items:XValidation:rule="(has(self.agent) ? 1 : 0) + (has(self.approval) ? 1 : 0) + (has(self.waitEvent) ? 1 : 0) + (has(self.workflow) ? 1 : 0) == 1",message="set exactly one of agent, approval, waitEvent or workflow"
	// +required
	Steps []LeafStep `json:"steps"`
}

// ParallelStep runs its branches at the same time.
type ParallelStep struct {
	// +kubebuilder:validation:MinItems=2
	// +kubebuilder:validation:MaxItems=50
	// +required
	Branches []Branch `json:"branches"`
	// OnFailure set to fail cancels the other branches when one fails, and fails the step
	// when it times out. Set to continue, it lets the others finish, and a timeout ends the
	// step as timed_out with the results so far. Defaults to fail.
	// +optional
	OnFailure OnFailure `json:"onFailure,omitempty"`
}

// ForEachStep runs its steps once per element of a list, read in them as item and index.
type ForEachStep struct {
	// Items is a template that returns a list of at most 200 elements, evaluated when the step starts.
	// +required
	Items string `json:"items"`
	// Concurrency is how many items run at once. Defaults to 5.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	// +optional
	Concurrency int `json:"concurrency,omitempty"`
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:items:XValidation:rule="(has(self.agent) ? 1 : 0) + (has(self.approval) ? 1 : 0) + (has(self.waitEvent) ? 1 : 0) + (has(self.workflow) ? 1 : 0) == 1",message="set exactly one of agent, approval, waitEvent or workflow"
	// +required
	Steps []LeafStep `json:"steps"`
	// OnFailure set to fail cancels the other items when one fails, and fails the step when
	// it times out. Set to continue, it lets the others finish, and a timeout ends the step
	// as timed_out with every item in its output. Defaults to fail.
	// +optional
	OnFailure OnFailure `json:"onFailure,omitempty"`
}

// Document is the text that an agent step makes for people, such as a plan. The run counts a
// version each time the text changes, and an approval that discusses the step shows it.
type Document struct {
	// Name says what the text is, such as "Plan". It is one line of at most 40 characters, and
	// unique in the Workflow.
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^\S([^\r\n]*\S)?$`
	// +required
	Name string `json:"name"`
	// Text is a template for the document's text, such as ${{ steps.plan.output.data.?plan.orValue('') }}.
	// It reads what the step's report reads. The run evaluates it after each visit of the step that
	// succeeds, and counts a new version when the text differs from the last version, even when only an
	// indent or a line break does. Spaces at the ends of lines, extra blank lines and white space
	// around the whole text don't count. An empty text, or one that fails to evaluate, keeps the last
	// version, and the run goes on. The run keeps up to 64 KiB of a text and ends a longer one with a line
	// that says so. Temporal's history holds every version, and expressions read the latest. The text may
	// read its own document as it was before the visit.
	// Read the latest as steps.<name>.document.text and its number as steps.<name>.document.version,
	// which are empty and 0 before the first version. An approval can show the text and Temporal
	// stores it, so leave out secrets.
	// +required
	Text string `json:"text"`
}

// Step is one workflow step. Exactly one of agent, approval, waitEvent, workflow, parallel or
// forEach is set. Steps inside a parallel or forEach are LeafSteps, so nesting is one level.
// +kubebuilder:validation:XValidation:rule="(has(self.agent) ? 1 : 0) + (has(self.approval) ? 1 : 0) + (has(self.waitEvent) ? 1 : 0) + (has(self.workflow) ? 1 : 0) + (has(self.parallel) ? 1 : 0) + (has(self.forEach) ? 1 : 0) == 1",message="set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"
// +kubebuilder:validation:XValidation:rule="!has(self.document) || has(self.agent)",message="document is only for an agent step"
type Step struct {
	LeafStep `json:",inline"`
	// Report says what came out of the step, such as ${{ steps.review.output.data.verdict }}. May
	// contain ${{ }} expressions over input, run and steps, evaluated each time the step ends, except
	// when it was skipped or its failure ends the run. The report can be Markdown. The engine drops
	// invisible format characters, and cuts a report of over 500 characters to its first paragraphs
	// or sentences, 350 characters at most. The run's Slack thread shows
	// it in a message when the step ends, if conversation.checklist has the step. When
	// people send messages while the step's agent works, the thread also shows the report on each of
	// its replies to them alone, unless the reply is blank or changes nothing in the report. Everyone
	// who may read the run and everyone in its Slack channel sees it, and Temporal stores it. When a
	// report fails to evaluate or comes out empty, the run goes on without it. But when the agent
	// answered a person's message, the prose in its reply shows in place of the report. So a
	// typo here can show the agent's words. To prevent that, set conversation.checklist and leave the
	// step out of it. Without a checklist, every step counts as listed.
	// +optional
	Report string `json:"report,omitempty"`
	// Document is the text that the step makes for people. Only an agent step may have one, and a
	// Workflow at most 8.
	// +optional
	Document *Document `json:"document,omitempty"`
	// +optional
	Parallel *ParallelStep `json:"parallel,omitempty"`
	// +optional
	ForEach *ForEachStep `json:"forEach,omitempty"`
}

// Leaves returns the steps inside a parallel or forEach, or else the step itself.
func (s *Step) Leaves() []LeafStep {
	switch {
	case s.Parallel != nil:
		var out []LeafStep
		for _, b := range s.Parallel.Branches {
			out = append(out, b.Steps...)
		}
		return out
	case s.ForEach != nil:
		return s.ForEach.Steps
	}
	return []LeafStep{s.LeafStep}
}

// Transition is one way out of a stage.
type Transition struct {
	// When is a CEL condition. The first transition whose condition is true is taken. The
	// last transition leaves it out, and only the last.
	// +kubebuilder:validation:MinLength=1
	// +optional
	When string `json:"when,omitempty"`
	// To names the next stage, or is end to end the run.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +required
	To string `json:"to"`
}

// Stage is one step of a workflow that runs as a graph, and the transitions after it. Its
// name is its key in stages. Exactly one of agent, approval, waitEvent, workflow, parallel or
// forEach is set.
// +kubebuilder:validation:XValidation:rule="(has(self.agent) ? 1 : 0) + (has(self.approval) ? 1 : 0) + (has(self.waitEvent) ? 1 : 0) + (has(self.workflow) ? 1 : 0) + (has(self.parallel) ? 1 : 0) + (has(self.forEach) ? 1 : 0) == 1",message="set exactly one of agent, approval, waitEvent, workflow, parallel or forEach"
// +kubebuilder:validation:XValidation:rule="!has(self.document) || has(self.agent)",message="document is only for an agent step"
type Stage struct {
	LeafBody `json:",inline"`
	// Report says what came out of the step, such as ${{ steps.review.output.data.verdict }}. May
	// contain ${{ }} expressions over input, run and steps, evaluated each time the step ends, except
	// when it was skipped or its failure ends the run. The report can be Markdown. The engine drops
	// invisible format characters, and cuts a report of over 500 characters to its first paragraphs
	// or sentences, 350 characters at most. The run's Slack thread shows
	// it in a message when the step ends, if conversation.checklist has the step. When
	// people send messages while the step's agent works, the thread also shows the report on each of
	// its replies to them alone, unless the reply is blank or changes nothing in the report. Everyone
	// who may read the run and everyone in its Slack channel sees it, and Temporal stores it. When a
	// report fails to evaluate or comes out empty, the run goes on without it. But when the agent
	// answered a person's message, the prose in its reply shows in place of the report. So a
	// typo here can show the agent's words. To prevent that, set conversation.checklist and leave the
	// step out of it. Without a checklist, every step counts as listed.
	// +optional
	Report string `json:"report,omitempty"`
	// Document is the text that the step makes for people. Only an agent step may have one, and a
	// Workflow at most 8.
	// +optional
	Document *Document `json:"document,omitempty"`
	// +optional
	Parallel *ParallelStep `json:"parallel,omitempty"`
	// +optional
	ForEach *ForEachStep `json:"forEach,omitempty"`
	// Next lists the transitions after the stage, tried in order. The last has no when.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +kubebuilder:validation:XValidation:rule="size(self) == 0 || !has(self[size(self)-1].when)",message="the last transition must leave out when"
	// +required
	Next []Transition `json:"next"`
	// MaxVisits is how many times the stage may run in one run. Defaults to 10. A
	// transition into a stage that has run maxVisits times fails the run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50
	// +optional
	MaxVisits int `json:"maxVisits,omitempty"`
}

// Step returns the stage as a step with the given name.
func (s *Stage) Step(name string) Step {
	return Step{Name: name, LeafBody: s.LeafBody, Report: s.Report, Document: s.Document, Parallel: s.Parallel, ForEach: s.ForEach}
}

// WorkflowSpec defines a workflow. It sets steps, which run in order, or stages, which run
// as a graph from start.
// +kubebuilder:validation:XValidation:rule="(has(self.steps) ? 1 : 0) + (has(self.stages) ? 1 : 0) == 1",message="set exactly one of steps or stages"
// +kubebuilder:validation:XValidation:rule="has(self.start) == has(self.stages)",message="set start with stages, and only with stages"
type WorkflowSpec struct {
	// Inputs are the values that a run takes, which expressions read as input.<name>. When it is set, a
	// run starts only with these, each of its type, and the compiler refuses an input.<name> that
	// isn't here. When it is unset, a run takes any input and nothing checks it.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=name
	// +optional
	Inputs []WorkflowInput `json:"inputs,omitempty"`
	// HumanPolicies names the policies that approval and agent steps refer to.
	// +optional
	HumanPolicies map[string]HumanPolicy `json:"humanPolicies,omitempty"` //nolint:kubeapilinter // nomaps: a list keyed by name is on the roadmap
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=name
	// +optional
	Steps []Step `json:"steps,omitempty"`
	// Start names the first stage.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +optional
	Start string `json:"start,omitempty"`
	// Stages are the workflow's steps as a graph, keyed by name. A run starts at start and
	// runs one stage at a time, then follows the stage's next.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=200
	// +optional
	Stages map[string]Stage `json:"stages,omitempty"` //nolint:kubeapilinter // nomaps: stages are keyed by name, as #66 proposes
	// Output maps result names to expressions.
	// +optional
	Output map[string]string `json:"output,omitempty"`
	// Conversation says what a run is about and who may send it messages. The agent of a running
	// agent step receives them in the data of another turn when it finishes its own. Otherwise
	// the next agent step to start receives them in its data.
	// +optional
	Conversation *Conversation `json:"conversation,omitempty"`
	// AllowedStarters says who may start a run. People start one through the inbox, with
	// POST /v1/runs/{namespace}/{workflow}, and agents through the authoring server's
	// startRun tool. Another Workflow starts one with a workflow step. When it is unset, nobody
	// may. Such a run has no event, so with this set, expressions may read event only in a
	// waitEvent's filter.
	// +optional
	AllowedStarters *Starters `json:"allowedStarters,omitempty"`
}

// InputType is what an input holds. Nothing checks what is inside a list or an object.
// +kubebuilder:validation:Enum=string;number;boolean;list;object
type InputType string

const (
	InputString  InputType = "string"
	InputNumber  InputType = "number"
	InputBoolean InputType = "boolean"
	InputList    InputType = "list"
	InputObject  InputType = "object"
)

// WorkflowInput is a value that a run takes.
type WorkflowInput struct {
	// Name is how expressions read the value, as input.<name>.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +kubebuilder:validation:MaxLength=63
	// +required
	Name string `json:"name"`
	// Type defaults to string. A value of another type is refused and never converted.
	// +optional
	Type InputType `json:"type,omitempty"`
	// Default is the value for a run that gets none or null. It has to be of the input's type. An input
	// without a default is required.
	// +optional
	Default *apiextensionsv1.JSON `json:"default,omitempty"`
	// Description says what the input is for, for the people and agents that start runs.
	// +kubebuilder:validation:MaxLength=500
	// +optional
	Description string `json:"description,omitempty"`
}

// Conversation configures a run's thread and the messages people send to the run.
type Conversation struct {
	// Place says where people see the run's work. thread, the default, gives the run a thread when it
	// starts. whenNeeded gives it one when it first waits for a person, or when it fails, and none if it
	// ends well before that. none gives it no thread, so its human tasks show only in the inbox. When
	// someone asks for the run in a chat, whenNeeded uses their thread at once, and none can't go with
	// allowedStarters.requests. channel shows a run that someone asked for in a Slack thread in a channel of
	// its own, which the bridge opens from that thread, and needs allowedStarters.requests. Such a run stays
	// in the thread where it was asked when the bridge can't open the channel within 5 minutes, and a run that
	// nobody asked for in a chat gets a thread as with thread. With none, conversation.agent answers only
	// messages sent through the inbox API.
	// +optional
	Place ConversationPlace `json:"place,omitempty"`
	// Detail says how much of an agent's work the run's Slack thread shows. short, the default, shows
	// none of it: the first message counts the agent's tool calls and says when the latest was. full
	// also posts what the agent writes between tool calls, and for each tool call its name, whether
	// it failed, and one line of one input (command, file_path, pattern, query, path or url) that is
	// cut to 150 characters. Never a result, reasoning or another input. The same people read the
	// run's thread, so with full they read the commands that an agent runs. kworkflow hides secrets
	// of known shapes, such as tokens, keys, passwords in a URL and Authorization headers, in the
	// words, the tool names and the inputs. It can't hide a secret that looks like any other word,
	// and may not hide one that the agent spreads over two texts, so don't use full with agents
	// whose commands or words can hold one.
	// +optional
	Detail ConversationDetail `json:"detail,omitempty"`
	// Title says what a run is about, such as "issue #12: Fix the login page". The run's Slack
	// thread opens with it. May contain ${{ }} expressions over input, run and event, evaluated
	// once when the run starts. The engine drops invisible format characters, folds the title to
	// one line and cuts it to 200 characters. Everyone who may read the run sees it. When it
	// fails to evaluate, the run goes on without a title.
	// +optional
	Title string `json:"title,omitempty"`
	// About says in a sentence or two what the run is about, such as a summary of the issue it works
	// on. It is Markdown, and the first message of the run's Slack thread quotes it under the title.
	// May contain ${{ }} expressions over input, run, event and any step. The engine evaluates it
	// each time that a top-level step it reads has succeeded, and at the start when it reads none. A
	// step that hasn't run yet has the status pending, so check steps.<name>.status before you read
	// the output of a later one. When the text fails to evaluate or comes out empty, the thread shows
	// what it had before, and the run goes on. A text over 500 characters is cut to 350 or fewer.
	// Everyone who may read the run and everyone in its Slack channel sees it.
	// +optional
	About string `json:"about,omitempty"`
	// Checklist names the top-level steps or stages that the checklist in the run's Slack thread
	// shows, in the order it shows them. Put a stage after the stages that lead to it, because
	// when the run returns to a stage, the ones listed after it are to do again. A step left out
	// has no row, and its questions and failures are still posted. When it is unset, the
	// checklist shows every step, each after the ones that lead to it.
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +kubebuilder:validation:items:MaxLength=63
	// +optional
	Checklist []string `json:"checklist,omitempty"`
	// Agent names an Agent in the Workflow's namespace that answers in the run's Slack thread.
	// Everyone who may send the run a message may talk to it. With each message it gets where the
	// run is: its title, what it is about, what each step does, did and waits for, the steps' reports and the run's
	// result. It also gets what the thread shows, such as the title of each approval, and nothing
	// else of what a step produced.
	// The message still goes to the run. When it ends an approval or a waitEvent, as messagesTo says,
	// the agent there gets the message, and this one doesn't answer it. Name an agent without tools,
	// because it does what the people in the thread ask of it. When it is unset, or doesn't answer
	// within a minute, the thread gets a fixed answer.
	// +optional
	Agent *LocalRef `json:"agent,omitempty"`
	// Result is what the last message in the run's Slack thread adds to how the run ended.
	// +optional
	Result *ConversationResult `json:"result,omitempty"`
	// MessagesTo names the agent stages that take the run's messages, such as the one that writes the
	// change. No other agent gets one. A message goes to the listed stage that started last. While
	// that stage works, its agent gets the message when it finishes its turn. A stage that is one
	// approval or one waitEvent ends at once with the status replied, and the run goes to the listed
	// stage whatever next says. Any other stage ends first, and the run goes to the listed stage
	// before the next stage starts or the run ends. The visits that
	// a message causes on the way back count toward no maxVisits. Once the run's history is half full, messages
	// wait until a listed stage starts again. When it is unset, the next agent step
	// to start gets the messages, and they end nothing. Only a Workflow with stages may set it.
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +kubebuilder:validation:items:MaxLength=63
	// +optional
	MessagesTo []string `json:"messagesTo,omitempty"`
	// AllowedSenders says who may send a run a message. When it is unset, the run's
	// initiator and the users and groups of every humanPolicy a step uses may.
	// +optional
	AllowedSenders *Senders `json:"allowedSenders,omitempty"`
}

// ConversationPlace is where people see a run's work.
// +kubebuilder:validation:Enum=thread;whenNeeded;none;channel
type ConversationPlace string

const (
	PlaceThread     ConversationPlace = "thread"
	PlaceWhenNeeded ConversationPlace = "whenNeeded"
	PlaceNone       ConversationPlace = "none"
	PlaceChannel    ConversationPlace = "channel"
)

// ConversationDetail is how much of an agent's work a run's thread shows.
// +kubebuilder:validation:Enum=short;full
type ConversationDetail string

const (
	DetailShort ConversationDetail = "short"
	DetailFull  ConversationDetail = "full"
)

// ConversationResult says what a run leaves for a person. The engine evaluates it once, after the
// last step, also when the run failed or was cancelled. A step that never ran has the status pending
// there. Everyone who may read the run and everyone in its Slack channel sees it, and Temporal
// stores it. A template that fails to evaluate is left out, and the run ends as it would have.
// +kubebuilder:validation:MinProperties=1
type ConversationResult struct {
	// Text says what there is now and what the person can do next, such as "Pull request 45 is
	// ready to merge." It follows a sentence from kworkflow that says how the run ended. May
	// contain ${{ }} expressions over input, run and steps. The engine cleans it as it cleans a
	// step's report.
	// +optional
	Text string `json:"text,omitempty"`
	// Links are buttons that open a page, such as the pull request.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=5
	// +listType=atomic
	// +optional
	Links []ResultLink `json:"links,omitempty"`
	// Quote names a top-level step or a stage whose latest report the message quotes, such as the
	// agent step that wrote the fix. The message leaves the quote out when the thread has shown that
	// report already.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Quote string `json:"quote,omitempty"`
}

// ResultLink is a button that opens a page.
type ResultLink struct {
	// Text is what the button says, such as "View the pull request". It is plain text and can't
	// hold a ${{ }} expression. The button also shows the host that the link goes to.
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^\S([^\r\n]*\S)?$`
	// +required
	Text string `json:"text"`
	// URL is the page's address. May contain ${{ }} expressions over input, run and steps. The
	// button is left out when the URL is empty or over 1,000 characters, is no http or https
	// address, has a user name or a host with other characters than letters, digits, dots and
	// hyphens, or has a space, a * or another character that an address must escape.
	// +kubebuilder:validation:MinLength=1
	// +required
	URL string `json:"url"`
}

// Senders are the people who may send a run a message. A person may send when any field
// names them. The compiler refuses a Senders with no field set.
type Senders struct {
	// Starter lets the run's initiator send, when a system such as GitHub or Kubernetes
	// verified them. It matches the sender's account in that system exactly, ignoring case
	// only for GitHub. An initiator named only in the event's body never matches.
	// +optional
	Starter bool `json:"starter,omitempty"`
	// Policies names humanPolicies whose users and groups may send.
	// +listType=set
	// +optional
	Policies []string `json:"policies,omitempty"`
	// Users who may send.
	// +listType=set
	// +optional
	Users []string `json:"users,omitempty"`
	// Groups whose members may send.
	// +listType=set
	// +optional
	Groups []string `json:"groups,omitempty"`
}

// Starters are the people, agents and Workflows that may start a run. A person may start one
// through the inbox when policies, users or groups name them. An agent may start one through
// the authoring server's startRun tool only when agents names it. A Workflow may start one with
// a workflow step only when workflows names it. The compiler refuses a Starters with no field
// set.
type Starters struct {
	// Policies names humanPolicies whose users and groups may start a run.
	// +listType=set
	// +optional
	Policies []string `json:"policies,omitempty"`
	// Users who may start a run.
	// +listType=set
	// +optional
	Users []string `json:"users,omitempty"`
	// Groups whose members may start a run.
	// +listType=set
	// +optional
	Groups []string `json:"groups,omitempty"`
	// Agents in the Workflow's namespace that may start a run with the authoring server's
	// startRun tool.
	// +listType=set
	// +optional
	Agents []string `json:"agents,omitempty"`
	// Workflows in this Workflow's namespace that may call it with a workflow step. Naming one
	// trusts everyone who can edit it, start it, answer its tasks, send it messages or send the
	// events it reads, and the same for each Workflow that calls it. Such a call isn't checked
	// against policies, users, groups or agents.
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +listType=set
	// +optional
	Workflows []string `json:"workflows,omitempty"`
	// Requests are the phrases by which the people in policies, users and groups ask for a run
	// in Slack, in the channel that shows this Workflow's runs. A message that is one of them
	// and nothing more starts a run at once. A message that begins with one and says more, or that
	// has a question mark, a strikethrough, quotes, parentheses or a link in place of a number, gets a
	// card to confirm. No model reads them.
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=10
	// +optional
	Requests []StartRequest `json:"requests,omitempty"`
	// ConcurrencyKey is a template over input, such as
	// ${{ input.repo + '#' + string(input.issue) }}. While a run with the same key is running, a
	// person or an agent who asks for another gets that run instead of a new one. A trigger shares the
	// keys only when its concurrency group is this Workflow's name, which is the default for a
	// trigger with that name, and both have the same kworkflow.dev/authored-by label or none. A call
	// from another Workflow has no key.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	ConcurrencyKey string `json:"concurrencyKey,omitempty"`
}

// StartRequest is a way to ask for a run, and the input that the run gets.
type StartRequest struct {
	// Text is the phrase, such as "fix issue <issue:number>". It starts with a word. Each value
	// in angle brackets becomes a key of the run's input. <name> takes one word, <name:number> a
	// whole number with or without a # before it, or a link that ends in one, and <name:text> the rest of the message, so it
	// goes last. Case doesn't matter.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=200
	// +required
	Text string `json:"text"`
	// Input is the rest of the run's input: a fixed text for each key that no value in text sets.
	// It can't hold a ${{ }} expression.
	// +optional
	Input map[string]string `json:"input,omitempty"`
	// ThreadInput names the key of the run's input that gets what the Slack thread said, where the
	// person wrote the phrase. In a channel without a thread, it gets that message alone. The value
	// is an object with a list of messages, each with its author, kind, time and text, oldest first,
	// and the number that the bridge left out when the thread is too long. It holds what people and bots
	// wrote there, up to the click on the card, and the messages of the same channel that they linked,
	// at most 32 KiB in all. A forwarded message can carry text from another channel. The run
	// starts only when the bridge can read the thread. Everyone who can read the run can read it.
	// The key can't be one that text or input sets.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z][a-zA-Z0-9_]*$`
	// +kubebuilder:validation:MaxLength=63
	// +optional
	ThreadInput string `json:"threadInput,omitempty"`
	// Button is the text of a button that the bot shows under its newest reply in a Slack conversation
	// where nobody has started a run. Whoever presses it asks for this run as if they had written the
	// phrase in that thread, by the same checks, and it takes the same input and threadInput. Only a
	// phrase without values can have one. At most three buttons show under a reply. It has at
	// least one visible character, no line break and at most 75 characters.
	// +kubebuilder:validation:Pattern=`^\S([^\r\n]*\S)?$`
	// +kubebuilder:validation:MaxLength=75
	// +optional
	Button string `json:"button,omitempty"`
}

// AllSteps returns the steps, then each stage as a step, sorted by name.
func (s *WorkflowSpec) AllSteps() []Step {
	out := slices.Clone(s.Steps)
	for _, name := range slices.Sorted(maps.Keys(s.Stages)) {
		st := s.Stages[name]
		out = append(out, st.Step(name))
	}
	return out
}

// WorkflowStatus reports compilation results.
type WorkflowStatus struct {
	// LatestRevision is the digest of the compiled definition. Runs carry their own copy.
	// +optional
	LatestRevision string `json:"latestRevision,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Revision",type=string,JSONPath=`.status.latestRevision`
// +kubebuilder:printcolumn:name="Compiled",type=string,JSONPath=`.status.conditions[?(@.type=="Compiled")].status`

// Workflow is a declarative multi-step workflow across agents and humans.
type Workflow struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +optional
	Spec WorkflowSpec `json:"spec,omitempty"`
	// +optional
	Status WorkflowStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// WorkflowList is a list of Workflows.
type WorkflowList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Workflow `json:"items"`
}

// SecretRef names a Secret in the source's namespace and the keys to accept, for rotation.
type SecretRef struct {
	// +required
	Name string `json:"name"`
	// +kubebuilder:validation:MinItems=1
	// +required
	Keys []string `json:"keys"`
}

// WebhookProfile selects a sender's conventions: how a delivery is authenticated, and how
// it becomes an event. github deliveries carry an HMAC-SHA256 signature of the body.
// genericHMAC deliveries are signed as Standard Webhooks specifies, over the delivery ID,
// a timestamp and the body. alertmanager deliveries carry a bearer token, checked as a
// direct source's is.
// +kubebuilder:validation:Enum=github;genericHMAC;alertmanager
type WebhookProfile string

const (
	ProfileGitHub       WebhookProfile = "github"
	ProfileGenericHMAC  WebhookProfile = "genericHMAC"
	ProfileAlertmanager WebhookProfile = "alertmanager"
)

// WebhookSource receives HTTP deliveries in a sender's own format.
// +kubebuilder:validation:XValidation:rule="self.profile == 'alertmanager' || has(self.secretRef)",message="the github and genericHMAC profiles need secretRef to check signatures"
type WebhookSource struct {
	// +required
	Profile WebhookProfile `json:"profile"`
	// SecretRef holds the signing keys, or for alertmanager the shared bearer tokens. The
	// Secret's kworkflow.dev/event-sources annotation must list this source. Without one,
	// an alertmanager source takes only Kubernetes identities.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`
	// MaxBodyBytes defaults to 1 MiB. It is at most 25 MiB, as GitHub sends no payload over
	// 25 MB. An event whose durable start is over 2 MiB needs external storage.
	// +kubebuilder:validation:Maximum=26214400
	// +optional
	MaxBodyBytes int64 `json:"maxBodyBytes,omitempty"`
}

// DirectSource accepts structured CloudEvents authenticated by bearer token: one of the
// Secret's keys, or a token the cluster's ServiceAccount issuer signed for an identity
// allowed to create eventsources/events on this source.
type DirectSource struct {
	// SecretRef holds shared bearer tokens. The Secret's kworkflow.dev/event-sources
	// annotation must list this source. Without one, only Kubernetes identities may send.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`
}

// NATSSource consumes a JetStream stream through a durable pull consumer with explicit
// acks. Core NATS subjects have no acks or redelivery, so a stream is required.
type NATSSource struct {
	// URL of the NATS server, such as nats://nats.nats.svc:4222.
	// +kubebuilder:validation:Pattern=`^(nats|tls|wss?)://`
	// +required
	URL string `json:"url"`
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_-]+$`
	// +required
	Stream string `json:"stream"`
	// Consumer names the durable consumer. The server creates it, or updates it to match.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_-]+$`
	// +required
	Consumer string `json:"consumer"`
	// FilterSubject limits the consumer to the stream's messages on matching subjects.
	// +optional
	FilterSubject string `json:"filterSubject,omitempty"`
	// CredentialsRef names a Secret with key creds holding a .creds file, or keys
	// username and password.
	// +optional
	CredentialsRef *LocalRef `json:"credentialsRef,omitempty"`
	// MaxDeliver is how many failed deliveries a message gets before it is dead-lettered.
	// A malformed message is dead-lettered at once. When the server can't reach Temporal or
	// Kubernetes, it redelivers the message for an hour and at least MaxDeliver times. With
	// a DeadLetterSubject, it dead-letters such a message sooner if its next delivery would
	// come after the message is half the stream's MaxAge old. It reads MaxAge from the
	// stream's info. When the login may not read it, the server dead-letters the message on
	// delivery MaxDeliver. Defaults to 5.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxDeliver int `json:"maxDeliver,omitempty"`
	// DeadLetterSubject receives malformed messages and messages out of deliveries, with a
	// Kw-Error header. A stream must capture it. Without one, those messages are dropped.
	// +optional
	DeadLetterSubject string `json:"deadLetterSubject,omitempty"`
}

// SASLMechanism selects how a Kafka source authenticates with its credentials.
// +kubebuilder:validation:Enum=SCRAM-SHA-512;SCRAM-SHA-256;PLAIN
type SASLMechanism string

const (
	SASLScramSHA512 SASLMechanism = "SCRAM-SHA-512"
	SASLScramSHA256 SASLMechanism = "SCRAM-SHA-256"
	SASLPlain       SASLMechanism = "PLAIN"
)

// KafkaSource consumes a topic as a consumer group, and commits a message's offset once
// the message is settled.
// +kubebuilder:validation:XValidation:rule="!has(self.deadLetterTopic) || self.deadLetterTopic != self.topic",message="deadLetterTopic must differ from topic"
type KafkaSource struct {
	// Brokers to bootstrap from, as host:port.
	// +kubebuilder:validation:MinItems=1
	// +required
	Brokers []string `json:"brokers"`
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._-]+$`
	// +required
	Topic string `json:"topic"`
	// Group names the consumer group. A new group starts at the earliest offset.
	// +kubebuilder:validation:MinLength=1
	// +required
	Group string `json:"group"`
	// CredentialsRef names a Secret with keys username and password for SASL.
	// +optional
	CredentialsRef *LocalRef `json:"credentialsRef,omitempty"`
	// SASLMechanism applies with CredentialsRef. Defaults to SCRAM-SHA-512.
	// +optional
	SASLMechanism SASLMechanism `json:"saslMechanism,omitempty"`
	// TLS connects to the brokers over TLS, verified against the system roots.
	// +optional
	TLS bool `json:"tls,omitempty"`
	// MaxDeliver is how many failed attempts a message gets before it is dead-lettered.
	// A malformed message is dead-lettered at once. When the server can't reach Temporal or
	// Kubernetes, it retries the message for an hour first. Defaults to 5.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxDeliver int `json:"maxDeliver,omitempty"`
	// DeadLetterTopic receives malformed messages and messages out of attempts, with a
	// kw-error header. Without one, those messages are dropped.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._-]+$`
	// +optional
	DeadLetterTopic string `json:"deadLetterTopic,omitempty"`
}

// Correlation routes a source's events to the runs that wait on them.
// +kubebuilder:validation:XValidation:rule="self.keys.all(k, k.matches('^[a-zA-Z][a-zA-Z0-9_]*$'))",message="key names must match ^[a-zA-Z][a-zA-Z0-9_]*$"
// +kubebuilder:validation:XValidation:rule="!has(self.retention) || (duration(self.retention) >= duration('0s') && duration(self.retention) <= duration('24h'))",message="retention must be from 0s to 24h, where 0s means the 24h default"
type Correlation struct {
	// Keys maps a key name to a template over event. A list result gives one value per
	// element, and a failed or empty result gives no key.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=64
	// +required
	Keys map[string]string `json:"keys"`
	// Retention is how long an event no run has subscribed to is kept. Default and maximum
	// 24h. 0s means the default, as a typed client sends it when the field is unset. A
	// change applies to events that arrive after it.
	// +optional
	Retention metav1.Duration `json:"retention,omitzero"`
}

// EventSourceSpec defines one shared ingress. Exactly one of webhook, direct, nats or kafka is set.
// +kubebuilder:validation:XValidation:rule="[has(self.webhook), has(self.direct), has(self.nats), has(self.kafka)].filter(x, x).size() == 1",message="set exactly one of webhook, direct, nats or kafka"
type EventSourceSpec struct {
	// +optional
	Webhook *WebhookSource `json:"webhook,omitempty"`
	// +optional
	Direct *DirectSource `json:"direct,omitempty"`
	// +optional
	NATS *NATSSource `json:"nats,omitempty"`
	// +optional
	Kafka *KafkaSource `json:"kafka,omitempty"`
	// +optional
	Correlation *Correlation `json:"correlation,omitempty"`
}

// EventSourceStatus reports whether the server consumes a nats or kafka source.
type EventSourceStatus struct {
	// Conditions holds Ready on a nats or kafka source: True once the server consumes it,
	// False with the reason it could not start.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`

// EventSource is an ingress for events, shared by any number of triggers.
type EventSource struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +optional
	Spec EventSourceSpec `json:"spec,omitempty"`
	// +optional
	Status EventSourceStatus `json:"status,omitempty"`
}

// SharedWithAnnotation on a Secret lists the EventSources in its namespace that may use it as
// credentialsRef or secretRef, separated by commas or whitespace.
const SharedWithAnnotation = "kworkflow.dev/event-sources"

// +kubebuilder:object:root=true

// EventSourceList is a list of EventSources.
type EventSourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EventSource `json:"items"`
}

// LocalRef names an object in the same namespace.
type LocalRef struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +required
	Name string `json:"name"`
}

// ScheduleOverlap says what a tick does while the previous run is still running.
// +kubebuilder:validation:Enum=skip;allow
type ScheduleOverlap string

const (
	OverlapSkip  ScheduleOverlap = "skip"
	OverlapAllow ScheduleOverlap = "allow"
)

// ScheduleSource starts a run on a cron schedule, or once at a time, fired by Temporal.
// The run's event is {type: schedule.tick, source: <trigger>, data: {cron: <cron>}} or
// data: {at: <at>}, fixed when the trigger is reconciled, so input expressions can't read
// the fire time; a step reads run.scheduledTime instead. The trigger's filter doesn't
// apply to ticks. Two schedule sources on one trigger can't share an at, or a cron and
// timeZone.
// +kubebuilder:validation:XValidation:rule="has(self.cron) != has(self.at)",message="set exactly one of cron or at"
type ScheduleSource struct {
	// Cron in the 5-field form: minute, hour, day of month, month, day of week (0-6).
	// +optional
	Cron string `json:"cron,omitempty"`
	// At is an RFC 3339 time with an offset. The schedule fires once then. It never fires
	// if it is created after that time or Temporal can't fire it within a minute of it.
	// +optional
	At *metav1.Time `json:"at,omitempty"`
	// Overlap set to skip drops a tick while the previous run is running.
	// +kubebuilder:default=skip
	// +optional
	Overlap ScheduleOverlap `json:"overlap,omitempty"`
	// TimeZone is an IANA name for cron. Empty means UTC.
	// +optional
	TimeZone string `json:"timeZone,omitempty"`
}

// TriggerSource names an EventSource or a schedule. Exactly one is set.
// +kubebuilder:validation:XValidation:rule="has(self.eventSourceRef) != has(self.schedule)",message="set exactly one of eventSourceRef or schedule"
type TriggerSource struct {
	// +optional
	EventSourceRef *LocalRef `json:"eventSourceRef,omitempty"`
	// +optional
	Schedule *ScheduleSource `json:"schedule,omitempty"`
}

// ConcurrencyPolicy says what an event does while a run with the same concurrency key
// is running.
// +kubebuilder:validation:Enum=queue;skip;replace
type ConcurrencyPolicy string

const (
	// ConcurrencyQueue starts the event's run when the running one ends. Only the newest
	// waiting event per key is kept.
	ConcurrencyQueue ConcurrencyPolicy = "queue"
	// ConcurrencySkip drops the event.
	ConcurrencySkip ConcurrencyPolicy = "skip"
	// ConcurrencyReplace cancels the running run and starts the event's run once it has
	// closed.
	ConcurrencyReplace ConcurrencyPolicy = "replace"
)

// TriggerConcurrency keeps runs about the same thing from overlapping. Events whose keys
// are equal, in one namespace and group, share one lane that runs them one at a time.
type TriggerConcurrency struct {
	// Key is a template over event, such as
	// ${{ event.data.repository.full_name + '#' + string(event.data.number) }}. An event
	// whose key fails to evaluate or is empty starts no run.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +required
	Key string `json:"key"`
	// Group names the key space. Triggers in one namespace that name the same group
	// share keys, so their runs take turns. Empty means a group derived from the
	// trigger's name: the name itself when it is a DNS label, and otherwise the name's
	// label characters cut short plus a hash of the name. A trigger with the
	// kworkflow.dev/authored-by label shares keys only with objects of the same author.
	// +kubebuilder:validation:Pattern=`^$|^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Group string `json:"group,omitempty"`
	// Policy is what an event does while a run with its key is running: queue, skip or
	// replace.
	// +kubebuilder:default=queue
	// +optional
	Policy ConcurrencyPolicy `json:"policy,omitempty"`
}

// WorkflowTriggerSpec connects sources to a workflow.
// +kubebuilder:validation:XValidation:rule="!has(self.concurrency) || !self.sources.exists(s, has(s.schedule))",message="concurrency is not allowed on a trigger with a schedule source; a schedule has overlap"
type WorkflowTriggerSpec struct {
	// +required
	WorkflowRef LocalRef `json:"workflowRef"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +required
	Sources []TriggerSource `json:"sources"`
	// Filter is a CEL condition over event.
	// +optional
	Filter string `json:"filter,omitempty"`
	// Input maps workflow input names to expressions over event.
	// +optional
	Input map[string]string `json:"input,omitempty"`
	// Concurrency keeps the runs of events that share a key from overlapping. Without it,
	// every event starts its own run.
	// +optional
	Concurrency *TriggerConcurrency `json:"concurrency,omitempty"`
	// Suspend stops the trigger starting runs.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
}

// AuthoredByLabel names the agent that authored a Workflow, WorkflowTrigger or
// RemoteMCPServer. A live WorkflowTrigger with it runs only a Workflow with the same value, and
// nothing when the value is empty, as TestCheckApproved in internal/compiler shows.
const AuthoredByLabel = "kworkflow.dev/authored-by"

// ApprovalGatedAnnotation marks a Workflow the direct-mode authoring server wrote. A live
// WorkflowTrigger runs a marked Workflow only when its ApprovedWorkflowAnnotation names the
// Workflow's version. An unmarked Workflow needs no pin. AuthoredByLabel limits both, as
// TestCheckApproved in internal/compiler shows.
const ApprovalGatedAnnotation = "kworkflow.dev/approval-gated"

// ApprovedWorkflowAnnotation on a WorkflowTrigger is the version of a marked Workflow that it
// may run, as "<uid>/<generation>".
const ApprovedWorkflowAnnotation = "kworkflow.dev/approved-workflow"

// WorkflowTriggerStatus reports compilation results and the Temporal Schedules held.
type WorkflowTriggerStatus struct {
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Schedules lists the IDs of the Temporal Schedules the controller holds for this
	// trigger, so it can pause and delete exactly those.
	// +optional
	Schedules []string `json:"schedules,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Compiled",type=string,JSONPath=`.status.conditions[?(@.type=="Compiled")].status`

// WorkflowTrigger starts a workflow when matching events arrive.
type WorkflowTrigger struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +optional
	Spec WorkflowTriggerSpec `json:"spec,omitempty"`
	// +optional
	Status WorkflowTriggerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// WorkflowTriggerList is a list of WorkflowTriggers.
type WorkflowTriggerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WorkflowTrigger `json:"items"`
}

// PrincipalName is the name of a person or a group, as policies and RBAC use it. The
// prefixes system:, kworkflow: and machine: are reserved.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=1024
// +kubebuilder:validation:XValidation:rule="!self.startsWith('system:') && !self.startsWith('kworkflow:') && !self.startsWith('machine:')",message="a name can't start with system:, kworkflow: or machine:"
type PrincipalName string

// AccountSystem is a system outside kworkflow in which a person has an account.
// +kubebuilder:validation:Enum=slack;github;oidc
type AccountSystem string

const (
	AccountSlack  AccountSystem = "slack"
	AccountGitHub AccountSystem = "github"
	AccountOIDC   AccountSystem = "oidc"
)

// Account is a person's account in another system.
// +kubebuilder:validation:XValidation:rule="self.system != 'github' || self.id.matches('^[1-9][0-9]{0,18}$')",message="a github id is the numeric user ID of at most 19 digits, not the login"
// +kubebuilder:validation:XValidation:rule="self.system != 'slack' || self.id.matches('^[TE][A-Z0-9]+/[UW][A-Z0-9]+$')",message="a slack id is <team ID>/<user ID>, such as T0123/U0456"
// +kubebuilder:validation:XValidation:rule="self.system != 'oidc' || self.id.matches('^https?://[^#?[:space:][:cntrl:]]+#[^[:space:][:cntrl:]]([^[:cntrl:]]*[^[:space:][:cntrl:]])?$')",message="an oidc id is <issuer>#<subject>, such as https://id.example.com#a1b2c3"
type Account struct {
	// System is slack, github or oidc.
	// +required
	System AccountSystem `json:"system"`
	// ID is the account in that system. For slack it is the team and user as "T0123/U0456".
	// The team is the ID of the person's own workspace, which starts with T or E. The user is
	// their member ID, which starts with U or W.
	// For github it is the numeric user ID, which stays when the person renames their login.
	// For oidc it is the sign-in at an identity provider, as the issuer, # and the ID token's
	// sub claim, such as "https://id.example.com#a1b2c3". Whoever signs in with it is this person.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +required
	ID string `json:"id"`
}

// PersonSpec says who a person is.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.scim) || has(self.scim)",message="scim can't be taken out of a record. Delete the Person to take it back"
type PersonSpec struct {
	// User is the person's name, as Workflows, policies and the audit log use it. It can't
	// change. The server matches it exactly, with no case folding, and it can't start or end
	// with white space. The object's name is this name when it is a valid object name, and u-
	// plus the first 32 hex digits of its SHA-256 otherwise.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="user can't change. Delete the Person and create another"
	// +kubebuilder:validation:XValidation:rule="self == self.trim()",message="user can't start or end with white space"
	// +required
	User PrincipalName `json:"user"`
	// Groups are the person's groups, at most 32. They count for a person who signs in or acts
	// in Slack from an account in accounts. A sign-in keeps the token's groups too.
	// +kubebuilder:validation:MaxItems=32
	// +listType=set
	// +optional
	Groups []PrincipalName `json:"groups,omitempty"`
	// Accounts are the person's accounts in other systems. An account belongs to one person.
	// When two Persons list the same account, it stands for neither and both get the
	// Conflict condition. List one github account. The server refuses a person whose Slack
	// account or sign-in is in a record with two.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=system
	// +listMapKey=id
	// +optional
	Accounts []Account `json:"accounts,omitempty"`
	// Suspended refuses the person at every sign-in, with a static token, and for every bridge
	// that acts for them.
	// +optional
	Suspended bool `json:"suspended,omitempty"`
	// SCIM is what an identity provider pushed about the person. A push writes this block and
	// nothing else in the record. A record made by hand has none, and an operator may add the
	// block to such a record, with source and externalID, to hand it to a push. Once there, the
	// block can't be taken out, and source and externalID can't change. Delete the record instead.
	// +optional
	SCIM *PersonSCIM `json:"scim,omitempty"`
}

// PersonInactive says why an identity provider made a person inactive.
// +kubebuilder:validation:Enum=Disabled;Removed
type PersonInactive string

const (
	// InactiveDisabled means the provider disabled the person.
	InactiveDisabled PersonInactive = "Disabled"
	// InactiveRemoved means the provider removed the person.
	InactiveRemoved PersonInactive = "Removed"
)

// PersonSCIM is what one identity provider said of a person.
type PersonSCIM struct {
	// Source names the provider, as the token that pushes for it does. It is a short name,
	// not system, kworkflow, machine, oidc or kubeadm, and it can't change.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source can't change. Delete the Person and create another"
	// +kubebuilder:validation:XValidation:rule="!(self in ['system', 'kworkflow', 'machine', 'oidc', 'kubeadm'])",message="source can't be system, kworkflow, machine, oidc or kubeadm"
	// +required
	Source string `json:"source"`
	// ExternalID is the provider's ID of the person. It can't change.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="externalID can't change. Delete the Person and create another"
	// +required
	ExternalID string `json:"externalID"`
	// Inactive refuses the person where suspended does, and a push can't lift suspended. Without it
	// the provider has the person active. Disabled means the provider disabled them, and Removed
	// that it removed them.
	// +optional
	Inactive PersonInactive `json:"inactive,omitempty"`
	// Email is the person's address at the provider.
	// +kubebuilder:validation:MaxLength=320
	// +optional
	Email string `json:"email,omitempty"`
	// UserName is the person's user name at the provider.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	UserName string `json:"userName,omitempty"`
	// DisplayName is the name that the provider shows for the person.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// GivenName is the person's given name at the provider.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	GivenName string `json:"givenName,omitempty"`
	// FamilyName is the person's family name at the provider.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	FamilyName string `json:"familyName,omitempty"`
}

// PersonStatus reports what the server found wrong with the record.
type PersonStatus struct {
	// Conditions holds NameMismatch, True when the object's name isn't the one its user gives,
	// and Conflict, True when another Person lists one of its accounts or has its scim source and externalID.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=people
// +kubebuilder:printcolumn:name="User",type=string,JSONPath=`.spec.user`
// +kubebuilder:printcolumn:name="Suspended",type=boolean,JSONPath=`.spec.suspended`
// +kubebuilder:printcolumn:name="Source",type=string,JSONPath=`.spec.scim.source`
// +kubebuilder:printcolumn:name="Inactive",type=string,JSONPath=`.spec.scim.inactive`
// +kubebuilder:validation:XValidation:rule="self.spec.user.size() <= 253 && self.spec.user.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$') ? self.metadata.name == self.spec.user : self.metadata.name.matches('^u-[0-9a-f]{32}$')",message="metadata.name must be spec.user when that is a valid object name, and u- plus the first 32 hex digits of its SHA-256 otherwise. https://github.com/kworkflow-dev/kworkflow/blob/main/docs/auth.md#people-and-their-records shows how to compute it"

// Person is the record of one person: their name, groups and accounts in other systems.
// The server reads the Persons in its own namespace.
type Person struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +required
	Spec PersonSpec `json:"spec"`
	// +optional
	Status PersonStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PersonList is a list of Persons.
type PersonList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Person `json:"items"`
}

// GroupSpec is a group of people. It has users, a group that an operator wrote by hand, or
// scim, a group that an identity provider pushed.
// +kubebuilder:validation:XValidation:rule="has(self.users) != has(self.scim)",message="a Group has either users or scim"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.scim) == has(self.scim)",message="a Group can't change between users and scim. Delete it and create another"
type GroupSpec struct {
	// Users are the people in a group that an operator wrote by hand, each the spec.user of a
	// Person, at most 10,000. The group's name is the name of the Group object. Each listed Person in
	// good order has that group (TestAHandMadeGroupGivesItsNameToAListedPerson), and a name that no
	// Person has gets nothing. On the web the group reaches only a person whose Person lists their
	// oidc sign-in. Write an empty list for a group that nobody is in yet.
	// +kubebuilder:validation:MaxItems=10000
	// +kubebuilder:validation:items:XValidation:rule="self == self.trim()",message="a user can't start or end with white space"
	// +listType=set
	// +optional
	Users []PrincipalName `json:"users,omitempty"`
	// SCIM is what an identity provider pushed about the group. With SCIM on, the server keeps the
	// Groups that have this block and leaves the others alone.
	// +optional
	SCIM *GroupSCIM `json:"scim,omitempty"`
}

// GroupSCIM is one group of an identity provider.
type GroupSCIM struct {
	// Source names the identity provider that the group comes from, as the source of a Person's
	// scim block does. Only a Person with the same source counts as a member. It is a short name,
	// not system, kworkflow, machine, oidc or kubeadm, and it can't change.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source can't change. Delete the Group and create another"
	// +kubebuilder:validation:XValidation:rule="!(self in ['system', 'kworkflow', 'machine', 'oidc', 'kubeadm'])",message="source can't be system, kworkflow, machine, oidc or kubeadm"
	// +required
	Source string `json:"source"`
	// ExternalID is the provider's ID of the group. It can't change.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="externalID can't change. Delete the Group and create another"
	// +required
	ExternalID string `json:"externalID"`
	// DisplayName is the group's name at the provider. A member has the group <source>:<displayName>.
	// Two Groups with one source and displayName stand for nobody.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self == self.trim() && !self.matches('[[:cntrl:]]')",message="displayName can't have control characters or start or end with white space"
	// +required
	DisplayName string `json:"displayName"`
	// Members are the UIDs of the Persons in the group, at most 10,000. A UID that no Person has,
	// or that a Person with another source has, counts for nobody.
	// +kubebuilder:validation:MaxItems=10000
	// +listType=set
	// +optional
	Members []types.UID `json:"members,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:path=groups
// +kubebuilder:printcolumn:name="Source",type=string,JSONPath=`.spec.scim.source`
// +kubebuilder:printcolumn:name="Display name",type=string,JSONPath=`.spec.scim.displayName`
// +kubebuilder:printcolumn:name="Users",type=string,JSONPath=`.spec.users`
// +kubebuilder:validation:XValidation:rule="!has(self.spec.scim) || self.metadata.name.matches('^g-[0-9a-f]{32}$')",message="metadata.name of a pushed Group must be g- plus the first 32 hex digits of the SHA-256 of the source, a NUL byte and the externalID. https://github.com/kworkflow-dev/kworkflow/blob/main/docs/auth.md#groups-of-people shows how to compute it"

// Group is a group of people. An operator writes one by hand with users, and then the name of the
// object is the group's name, which every listed person in good order has. An identity provider
// pushes one with scim, and a member has the group <source>:<displayName>. Both count beside the
// groups of the record. The name of a pushed Group must be g- and the first 32 hex digits of the SHA-256
// of the source, a NUL byte and the externalID. The API server can't hash, so it accepts any g- name
// of the right shape, and the server ignores a pushed Group with another name without a sign.
type Group struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +required
	Spec GroupSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// GroupList is a list of Groups.
type GroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Group `json:"items"`
}
