// Package engine holds the Temporal workflows and activities. Nothing outside the
// compiler output and this package knows how a run executes.
package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// TaskQueue is the Temporal task queue for all workflows and activities. It keeps the name
// the product had before 0.22.0.
const TaskQueue = "kagent-workflows"

// Workflow type names.
const (
	RunWorkflowName       = "WorkflowRun_v1"
	AgentStepWorkflowName = "AgentStep_v1"
	HumanTaskWorkflowName = "HumanTask_v1"
	DispatchWorkflowName  = "EventDispatch_v2"
	MailboxWorkflowName   = "EventMailbox_v1"
	LaneWorkflowName      = "RunLane_v1"
)

// RespondUpdate is the Temporal update a human task is answered with.
const RespondUpdate = "respond"

// RepliedSignal ends an open human task that has DiscussWith, unless it is decided already.
// It carries a Message without its text (TestADiscussionOnTheDevServer).
const RepliedSignal = "replied"

// StepStatus is how a step ended, as later steps see it in steps.<name>.status.
type StepStatus string

const (
	StatusSucceeded StepStatus = "succeeded"
	StatusSkipped   StepStatus = "skipped"
	StatusRejected  StepStatus = "rejected"
	StatusTimedOut  StepStatus = "timed_out"
	// StatusReplied is a stage that a message to the run ended, or kept from starting.
	StatusReplied StepStatus = "replied"
	// A step reads as failed or canceled only inside a parallel or forEach with
	// onFailure: continue. Elsewhere its failure ends the run.
	StatusFailed   StepStatus = "failed"
	StatusCanceled StepStatus = "canceled"
	// StatusPending is a stage that hasn't run yet in a graph run.
	StatusPending StepStatus = "pending"
	// StatusRunning is a StepState's while its step runs. Expressions never read it, because a
	// step that runs has no result yet.
	StatusRunning StepStatus = "running"
)

// Human task kinds.
const (
	KindApproval     = "approval"
	KindQuestion     = "question"
	KindToolApproval = "tool_approval"
)

const (
	ErrExpression     = "ExpressionError"
	ErrStepFailed     = "StepFailed"
	ErrAgentFailed    = "AgentFailed"
	ErrSessionLost    = "SessionLost"
	ErrSessionLocked  = "SessionLocked"
	ErrTimedOut       = "StepTimedOut"
	ErrNoPolicy       = "HumanInputNotConfigured"
	ErrNested         = "NestedRequestUnsupported"
	ErrUnanswerable   = "UnanswerablePause"
	ErrRequestChanged = "RequestChanged"
	ErrTaskEnded      = "TaskEnded"
	ErrRejected       = "ApprovalRejected"
	ErrHumanDeadline  = "HumanDeadlineExceeded"
	ErrTooManyItems   = "TooManyItems"
	// ErrConversationLost fails a step with onMissing: fail whose continueFrom session is
	// gone or belongs to another identity.
	ErrConversationLost = "ConversationLost"
	// ErrSessionBusy fails a continueFrom step whose session refused the new turn for the
	// whole send window, because another turn ran in it.
	ErrSessionBusy = "SessionBusy"
	// ErrMaxVisits fails a run whose transition enters a stage that has run maxVisits times.
	ErrMaxVisits = "MaxVisitsExceeded"
	// ErrInitiatorUnmapped fails a human task whose policy excludes the run's initiator
	// when the inbox can't tell whether a responder is that initiator.
	ErrInitiatorUnmapped = "InitiatorUnmapped"
	// ErrOutputTooLarge fails a step whose agent replied, or asked for input, with more
	// than MaxReplyBytes.
	ErrOutputTooLarge = "OutputTooLarge"
	// ErrInputTooLarge fails a step whose rendered message, title and body, data or forEach items
	// exceed maxValueBytes, an approval's title a third of it, or a correlation value maxWaitValue.
	ErrInputTooLarge = "InputTooLarge"
	// ErrResultTooLarge fails a run whose declared output exceeds maxValueBytes.
	ErrResultTooLarge = "ResultTooLarge"
	// ErrCallRefused fails a called run that its caller may not start.
	ErrCallRefused = "CallRefused"
	// ErrRunTooLarge fails a step or a call that a run's history, or the tree of runs it is in,
	// has no room for.
	ErrRunTooLarge = "RunTooLarge"
	// ErrWorkflowUnavailable fails a called run whose Workflow could not be read or compiled.
	ErrWorkflowUnavailable = "WorkflowUnavailable"
	// ErrCalledRunFailed fails a workflow step whose run failed.
	ErrCalledRunFailed = "CalledRunFailed"
	// ErrCallConflict fails a run whose call has the ID of a run that already exists, which
	// a reset of the calling run causes.
	ErrCallConflict = "CallConflict"
	// ErrCanceled and ErrTerminated are how a called run ended when someone else stopped it.
	ErrCanceled   = "Canceled"
	ErrTerminated = "Terminated"
)

// MaxReplyBytes is the longest agent reply or request a step keeps when payloads stay in
// history.
const MaxReplyBytes = 256 << 10

// maxValueBytes bounds the JSON of every value a run makes and keeps in history: a rendered
// step, the declared output and the result.
// shortcut: Temporal's default 2 MiB blob limit less room for codecs. The SDK reads the
// namespace's limit but doesn't expose it; read it here once it does.
const maxValueBytes = 1536 << 10

// maxWaitValue bounds a wait's correlation value, which the subscription repeats.
const maxWaitValue = 8 << 10

// maxRequest is what a run sends in one workflow task, a render of maxValueBytes and some short ones.
// shortRender is what a step may render before the run looks for more room.
const (
	maxRequest  = 1920 << 10
	shortRender = 8 << 10
)

// maxStoredValueBytes is maxValueBytes for a rendered step and the declared output with external
// storage. The SDK refuses a local activity's result over 2 MiB before the bucket gets it, and
// 16 KiB are room for the envelope (TestAValueOverTheLimitFailsTheRunWithExternalStorage).
const maxStoredValueBytes = 2<<20 - 16<<10

const ErrOpeningRefused = "OpeningRefused"

// ErrForwardsToken fails a step whose agent would forward our kagent token to an MCP server or a model.
const ErrForwardsToken = "AgentForwardsToken"

// failures holds every type a step or a run fails with. TestFailureTypesAreListed checks it. retry
// says that a step with attempts left tries again, and atOnce that it doesn't wait first, because the
// agent answered and only the answer was no good.
var failures = map[string]struct {
	retry  bool
	atOnce bool
	status string
}{
	ErrAgentFailed:    {retry: true},
	ErrSessionLost:    {retry: true},
	ErrSessionLocked:  {retry: true},
	ErrSessionBusy:    {retry: true},
	ErrTaskEnded:      {retry: true},
	ErrRequestChanged: {retry: true},
	ErrOpeningRefused: {retry: true},
	ErrOutputTooLarge: {retry: true, atOnce: true},
	ErrTimedOut:       {retry: true, status: "timed_out"},
	ErrHumanDeadline:  {status: "timed_out"},
	ErrRejected:       {status: "rejected"},

	ErrCallConflict:        {},
	ErrCallRefused:         {},
	ErrCalledRunFailed:     {},
	ErrCanceled:            {},
	ErrConversationLost:    {},
	ErrExpression:          {},
	ErrForwardsToken:       {},
	ErrInitiatorUnmapped:   {},
	ErrInputTooLarge:       {},
	ErrMaxVisits:           {},
	ErrNested:              {},
	ErrNoPolicy:            {},
	ErrResultTooLarge:      {},
	ErrRunTooLarge:         {},
	ErrStepFailed:          {},
	ErrTerminated:          {},
	ErrTooManyItems:        {},
	ErrUnanswerable:        {},
	ErrWorkflowUnavailable: {},
}

// failureType is err's type for a metric label or a span. An error of any other type, such as
// a Go error's, is StepFailed.
func failureType(err error) string {
	return knownFailure(ErrorType(err))
}

func knownFailure(kind string) string {
	if _, ok := failures[kind]; ok {
		return kind
	}
	return ErrStepFailed
}

// ErrorType is the type of the first application error in err's chain, or "".
func ErrorType(err error) string {
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		return app.Type()
	}
	return ""
}

// Response rejection types, built with rejection. They refuse one update and leave the
// task open; the inbox maps them to HTTP statuses.
const (
	ErrIneligible      = "Ineligible"
	ErrAlreadyDecided  = "AlreadyDecided"
	ErrInvalidResponse = "InvalidResponse"
	// ErrNoMoreMessages refuses a message to a run that has accepted MaxMessages.
	ErrNoMoreMessages = "NoMoreMessages"
	// ErrQueueFull refuses a message that doesn't fit beside those that wait for an agent step.
	ErrQueueFull = "QueueFull"
	// ErrNothingToInterrupt refuses an interrupt for a message that no agent would get when its turn ends.
	ErrNothingToInterrupt = "NothingToInterrupt"
	// ErrInterrupting refuses an interrupt that comes while another one ends the same turn. A refused
	// update adds nothing to the run's history.
	ErrInterrupting = "Interrupting"
	// ErrUnsigned refuses a response without the inbox's signature by a key the worker
	// trusts.
	ErrUnsigned = "Unsigned"
)

// The systems that verify an initiator, as RunInput.InitiatorSystem names them. The
// gateway verifies github and kubernetes names. SystemInbox marks a run that a person the
// inbox authenticated started by API, and the initiator is their inbox user name.
// SystemAgent marks a run an agent started with the authoring server's startRun tool, and
// the initiator is the agent's name. No person matches an agent initiator, and a task that
// excludes the initiator refuses everyone on such a run, as
// TestAllowedSendersFollowTheRunsDefinition and
// TestTheInitiatorIsTheResponderWithTheirAccountInItsSystem show.
const (
	SystemGitHub     = "github"
	SystemKubernetes = "kubernetes"
	SystemInbox      = "inbox"
	SystemAgent      = "agent"
)

// Starter is who started a run. DispatchInput and LoadInput have the fields themselves, because their
// JSON leaves out an empty Initiator. TestTheJSONOfAStarterStaysTheSame shows it for DispatchInput.
type Starter struct {
	Initiator string
	// InitiatorSystem is the system Initiator is a name in, such as github or kubernetes,
	// when the gateway verified the name. It is empty when the sender chose the name.
	// InitiatorUnmapped says someone sent the event but the inbox can't tell a responder
	// is not them. Both are zero on a run nobody caused.
	InitiatorSystem   string `json:",omitempty"`
	InitiatorUnmapped bool   `json:",omitempty"`
	// InitiatorAccounts are the initiator's accounts that a rename keeps, as AccountIDs gives them:
	// the GitHub user ID of an event's sender, or the accounts of a person who started the run
	// through the inbox.
	InitiatorAccounts []string `json:",omitempty"`
}

// RunInput starts a workflow run. It carries the whole definition, so history is the
// revision pin. The compiler's copy shares no storage with the CR
// (TestCompiledDefinitionSharesNoStorageWithTheCR).
type RunInput struct {
	Definition ir.Definition
	Input      map[string]any
	Event      map[string]any
	Starter
	// Via is the caller that started the run for Initiator through the inbox, or "".
	Via string `json:",omitempty"`
	// Lane is the workflow ID of the lane that started the run, which the run tells when it
	// closes. It is empty on a run no lane started.
	Lane string `json:",omitempty"`
	// Traceparent is the span that queued the run in its lane, as a W3C traceparent.
	Traceparent string `json:",omitempty"`
	// Call is set on a run that a workflow step started. Its Definition starts with only a
	// namespace, a name and a session idle budget, and the run loads the rest.
	Call *Call `json:",omitempty"`
}

// Call is what a called run gets from the run that called it.
type Call struct {
	// Ancestors are the Workflows running above this run, from the root to the caller.
	Ancestors []string
	// CallerAgentWritten is the calling definition's AgentWritten.
	CallerAgentWritten bool `json:",omitempty"`
	// Timeout is the calling step's. The run ends itself when it passes.
	Timeout time.Duration
	// EndsBy is when the fan-out or the called run that the calling step is in times out, or zero.
	EndsBy time.Time `json:",omitzero"`
	// MaxOutput is the most bytes of output the caller keeps.
	MaxOutput int
}

// StepResult is what later steps see as steps.<name>.
type StepResult struct {
	Status StepStatus     `json:"status"`
	Output map[string]any `json:"output"`
	// Visits is how many visits of a stage have started. It is 0 outside a graph run.
	Visits int `json:"visits,omitempty"`
	// said is the agent's own reply in a visit that a message caused, or nil in any other. Output also has the replies
	// from before.
	said *AgentStepResult
	// answers is the number of the last message that said is for, or 0 when that has its MessageReport or needs none.
	answers int
	// asked is the approval visit that this result ends, for the visit that follows a message to use again.
	asked *askedVisit
}

// askedVisit is an approval's visit: the visit number in its task's ID, and the text that its task showed.
type askedVisit struct {
	stage string
	visit int
	text  string
}

// StepEnd is how a step ended. The history has its output.
type StepEnd struct {
	Status StepStatus `json:"status"`
	Visits int        `json:"visits,omitempty"`
}

// RunResult is the outcome of a run.
type RunResult struct {
	Digest string             `json:"digest"`
	Steps  map[string]StepEnd `json:"steps"`
	Output map[string]any     `json:"output,omitempty"`
	// OutputDropped says that the output was too large to keep, for a called run over its
	// caller's MaxOutput. Only a run that is called or made calls drops it.
	OutputDropped bool `json:"outputDropped,omitempty"`
	// Calls lists the calls that ended, when the result has room for them.
	Calls []CallEnd `json:"calls,omitempty"`
}

// AgentStepInput runs one attempt of an agent step. Policy is nil when the agent may
// not pause for a human.
type AgentStepInput struct {
	Namespace string
	Workflow  string
	Step      string
	Agent     string
	Message   string
	Data      map[string]any
	Policy    *ir.Policy
	// Starter is the run's.
	Starter
	Timeout time.Duration
	// Item is the index of the forEach item the step runs for, and nil outside a forEach.
	Item *int `json:",omitempty"`
	// SessionIdleBudget is the definition's.
	SessionIdleBudget time.Duration `json:",omitempty"`
	// ContextID is the session a continueFrom continues, opened as the namespace's invoker
	// when Tenant is set. FailOnMissing fails the step when the session is gone, where
	// otherwise it opens a new one.
	ContextID     string `json:",omitempty"`
	Tenant        bool   `json:",omitempty"`
	FailOnMissing bool   `json:",omitempty"`
	// Run, Visit and Attempt name the step's place in its run on its span. Run is empty for a
	// conversation's turn, and Visit is 0 outside a graph run.
	Run     string `json:",omitempty"`
	Visit   int    `json:",omitempty"`
	Attempt int    `json:",omitempty"`
	// Turn is the turn's place in its attempt's session, from 2, and 0 for the first. DeadlineAt
	// is when a later turn's attempt times out. Without it the step has Timeout from its start.
	Turn       int       `json:",omitempty"`
	DeadlineAt time.Time `json:",omitzero"`
	// AskFirst gets the agent's questions before a person, and Asked counts those it got in the
	// attempt's earlier turns. Description is the step's, for it to read.
	AskFirst    *Colleague `json:",omitempty"`
	Asked       int        `json:",omitempty"`
	Description string     `json:",omitempty"`
	// Watcher is the workflow that hears when a person's task of this turn opens or closes: the opener of
	// Run, or the chat thread that a conversation's message came from. It is empty without a chat thread.
	Watcher string `json:",omitempty"`
	// AskedBy is the step whose question this turn answers, on a colleague's turn.
	AskedBy string `json:",omitempty"`
	// Left has the workflow only end the task that an earlier run with this ID left. It is empty, and not
	// nil, when that run didn't say what it left.
	Left *Left `json:",omitempty"`
}

// Left is the task that a failed AgentStep couldn't end. Without a TaskID, kagent may have one for Opening,
// whose Text and Data are left out when they are the step's own.
type Left struct {
	Opening SendOpeningInput
	Task    TaskRef
}

// AgentStepResult is a completed agent task, or with Interrupted one that an interrupt cut off. Asked is
// how many questions went to the agent of AskFirst, and Answered how many of them it answered.
type AgentStepResult struct {
	Asked       int  `json:",omitempty"`
	Answered    int  `json:",omitempty"`
	Interrupted bool `json:",omitempty"`

	TaskID    string
	ContextID string
	Text      string
	Tenant    bool `json:",omitempty"`
}

// TaskInput creates a human task.
type TaskInput struct {
	Namespace string
	Workflow  string
	Step      string
	Kind      string
	Title     string
	// Body is Markdown under the title, or "".
	Body      string `json:",omitempty"`
	Questions []kagent.Question
	Tools     []kagent.Tool
	Policy    ir.Policy
	Deadline  time.Duration
	// DeadlineAt is when the task times out, the time the inbox shows. It is zero in tasks
	// started before it existed, which time out Deadline after they start.
	DeadlineAt time.Time `json:",omitzero"`
	// Starter is the run's.
	Starter
	// Item is the index of the forEach item the task is for, and nil outside a forEach.
	Item *int `json:",omitempty"`
	// DiscussWith is the agent stage that answers a message sent while the task is open, or
	// "" when a message leaves the task open.
	DiscussWith string `json:",omitempty"`
	// Document is the document that Body shows, or nil.
	Document *TaskDocument `json:",omitempty"`
}

// Response is a human's submission, with identity set by the inbox after authentication.
// A task refuses one without the inbox's signature, made by SignResponse.
type Response struct {
	Responder string `json:"responder"`
	// Via is the caller that answered for Responder, or "" when Responder answered.
	Via    string   `json:"via,omitempty"`
	Groups []string `json:"groups,omitempty"`
	// Accounts names the responder in other systems, by system, as the inbox knows them.
	Accounts map[string]string `json:"accounts,omitempty"`
	// CheckedAccounts are the responder's chat accounts and sign-ins that the inbox checked, each as system:id.
	CheckedAccounts []string `json:"chats,omitempty"`
	// Approved answers an approval or tool approval.
	Approved bool `json:"approved"`
	// Answers holds one list per question.
	Answers [][]string `json:"answers,omitempty"`
	Reason  string     `json:"reason,omitempty"`
	// At is when the inbox received the response. A response counts only if At is before
	// the deadline.
	At time.Time `json:"at,omitzero"`
	// Signature is the inbox's Ed25519 signature over the task's IDs and every other field.
	Signature []byte `json:"signature,omitempty"`
}

// MaxResponseSize bounds a response's JSON. The JSON encoder escapes characters such as
// "<" to six bytes, so a reason that fits in the inbox's 1 MiB body can encode past
// Temporal's 2 MiB payload limit. The inbox refuses a larger response
// (TestRespondRefusesAResponseOverItsEncodedLimit).
const MaxResponseSize = 64 << 10

// Size is the length of r's JSON, which MaxResponseSize limits.
func (r Response) Size() int {
	b, _ := json.Marshal(r)
	return len(b)
}

// Decision is the single outcome of a human task.
type Decision struct {
	Responder string     `json:"responder,omitempty"`
	Via       string     `json:"via,omitempty"`
	Approved  bool       `json:"approved"`
	Answers   [][]string `json:"answers,omitempty"`
	Reason    string     `json:"reason,omitempty"`
	TimedOut  bool       `json:"timedOut,omitempty"`
	// Replied says a message from Responder ended the task, and nobody decided it.
	Replied   bool      `json:"replied,omitempty"`
	DecidedAt time.Time `json:"decidedAt"`
}

// DispatchInput fans one accepted event out to its matched targets and its correlation
// keys' mailboxes. Both are a snapshot from accept time, and each run starts with the input
// recorded here (TestEventDispatchStartsEveryRunWithItsWholeInput). The event, its initiator and each Definition are here once,
// and each target refers to them, so a target adds only its own Input and names. Event
// also goes to each of Mailboxes with the source's Retention.
type DispatchInput struct {
	EventID string
	Event   map[string]any `json:",omitempty"`
	// Initiator, InitiatorAccounts, InitiatorSystem and InitiatorUnmapped are every run's, as in RunInput.
	Initiator         string          `json:",omitempty"`
	InitiatorAccounts []string        `json:",omitempty"`
	InitiatorSystem   string          `json:",omitempty"`
	InitiatorUnmapped bool            `json:",omitempty"`
	Definitions       []ir.Definition `json:",omitempty"`
	Targets           []Target        `json:",omitempty"`
	Retention         time.Duration   `json:",omitempty"`
	Mailboxes         []MailboxKey    `json:",omitempty"`
	// Accepted is MailboxEvent's. EventDispatch sets it.
	Accepted time.Time `json:",omitzero"`
}

// Target is one run to start, with its Definition's index in DispatchInput.Definitions.
type Target struct {
	Trigger    string
	WorkflowID string
	Definition int
	Input      map[string]any
	Lane       *Lane `json:",omitempty"`
}

// Add appends t, which runs def. Targets that run the same Definition share one copy.
func (in *DispatchInput) Add(t Target, def ir.Definition) {
	i := slices.IndexFunc(in.Definitions, func(d ir.Definition) bool {
		return d.Namespace == def.Namespace && d.Name == def.Name && d.Digest == def.Digest && d.SessionIdleBudget == def.SessionIdleBudget && d.AgentWritten == def.AgentWritten
	})
	if i < 0 {
		i = len(in.Definitions)
		in.Definitions = append(in.Definitions, def)
	}
	t.Definition = i
	in.Targets = append(in.Targets, t)
}

// Target is the run target i starts.
func (in *DispatchInput) Target(i int) DispatchTarget {
	t := in.Targets[i]
	return DispatchTarget{Trigger: t.Trigger, WorkflowID: t.WorkflowID, Lane: t.Lane, Run: RunInput{
		Definition:        in.Definitions[t.Definition],
		Input:             t.Input,
		Event:             in.Event,
		Initiator:         in.Initiator,
		InitiatorAccounts: in.InitiatorAccounts,
		InitiatorSystem:   in.InitiatorSystem,
		InitiatorUnmapped: in.InitiatorUnmapped,
	}}
}

// MailboxKey names one correlation key value's mailbox.
type MailboxKey struct {
	Namespace string
	Source    string
	Key       string
	Value     string
}

// ID is the mailbox's workflow ID. The value is hashed, so any value makes a safe ID.
func (k MailboxKey) ID() string {
	return fmt.Sprintf("mbx/%s/%s/%s/%s", k.Namespace, k.Source, k.Key, ids.Short(k.Value))
}

// DispatchTarget is one run to start, whole, as a lane receives it. With a Lane, the run
// goes through the lane, which starts it when no run with its key is running.
type DispatchTarget struct {
	Trigger    string
	WorkflowID string
	Run        RunInput
	Lane       *Lane `json:",omitempty"`
	// Memo is set on a run that a caller of the inbox or of startRun asked for.
	Memo *RunMemo `json:",omitempty"`
}

// Lane is a target's concurrency lane and the policy its event brings to it.
type Lane struct {
	LaneKey
	Policy ir.ConcurrencyPolicy
}

// LaneKey names one concurrency key value's lane.
type LaneKey struct {
	Namespace string
	Group     string
	Key       string
}

// ID is the lane's workflow ID. The key is hashed, so any value makes a safe ID.
func (k LaneKey) ID() string {
	return fmt.Sprintf("lane/%s/%s/%s", k.Namespace, k.Group, ids.Short(k.Key))
}

// DispatchResult reports each target and delivery independently. Failed is keyed by
// trigger name for a target and by mailbox ID for a delivery.
type DispatchResult struct {
	Started   []string
	Delivered []string `json:",omitempty"`
	Failed    map[string]string
}
