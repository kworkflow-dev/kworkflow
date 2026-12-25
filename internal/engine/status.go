package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// StatusQuery is the query a run answers with its RunStatus.
const StatusQuery = "kw-status"

// MaxTransitions is how many of a graph run's latest transitions RunStatus holds.
const MaxTransitions = 20

// MaxDecisions is how many of a run's latest approval decisions it keeps.
const MaxDecisions = 20

// MaxSkipped is how many of a run's latest skips it keeps.
const MaxSkipped = 20

// maxTasks is how many of a run's open human tasks OpenTasks lists.
const maxTasks = 20

// ReadTimeout is how long a caller gives ReadRun and its task listing together. A query
// waits for a worker, and none may be running.
const ReadTimeout = 10 * time.Second

// RunStatus is where an open run is.
type RunStatus struct {
	// Workflow is the name of the run's Workflow.
	Workflow string `json:"workflow,omitempty"`
	// Title says what the run is about, from its Workflow's conversation.title.
	Title string `json:"title,omitempty"`
	// Stage is the stage a graph run is in, and Step the top-level step a linear run is in.
	Stage string `json:"stage,omitempty"`
	Step  string `json:"step,omitempty"`
	// Kind is the kind of that stage or step.
	Kind ir.StepKind `json:"kind,omitempty"`
	// DiscussWith is the agent stage that a message sends the run back to from the approval it is
	// in, or "" when a message leaves the approval open.
	DiscussWith string `json:"discussWith,omitempty"`
	// Visits counts each stage's visits. A stage not yet visited is left out.
	Visits map[string]int `json:"visits,omitempty"`
	// Transitions are the latest MaxTransitions transitions, oldest first.
	Transitions []Transition `json:"transitions,omitempty"`
	// Decisions are how the latest MaxDecisions of the run's approvals ended, oldest first.
	Decisions []TaskDecision `json:"decisions,omitempty"`
	// Skipped are the latest MaxSkipped top-level steps or stage visits whose if was false,
	// oldest first. A step skipped inside a parallel or a forEach isn't one.
	Skipped []Skip `json:"skipped,omitempty"`
	// Descriptions are what the Workflow's author says its steps do, by step name. A step without
	// one is left out.
	Descriptions map[string]string `json:"descriptions,omitempty"`
	// Messages is how many messages the run has accepted, and Unread how many of those no agent
	// step took. A closed run has only Unread.
	Messages int `json:"messages,omitempty"`
	Unread   int `json:"unread,omitempty"`
	// Stopping says that someone or something canceled the run and it hasn't closed yet.
	Stopping bool `json:"stopping,omitempty"`
}

// Skip is a top-level step, or one visit of a stage, that didn't run because its if was false.
type Skip struct {
	Step string `json:"step"`
	// Visit is the stage's visit, from 1, and 0 for a step of a linear run.
	Visit int `json:"visit,omitempty"`
}

// The outcomes of a TaskDecision.
const (
	OutcomeApproved = "approved"
	OutcomeRejected = "rejected"
	OutcomeTimedOut = "timed_out"
)

// TaskDecision is how an approval of a run ended. It leaves out who decided and why, which
// are step output.
type TaskDecision struct {
	Task    string `json:"task"`
	Step    string `json:"step"`
	Outcome string `json:"outcome"`
	// Bridged says that a bridge answered for the person.
	Bridged bool `json:"bridged,omitempty"`
}

// Transition is one move from a stage to the next stage, or to end.
type Transition struct {
	From string `json:"from"`
	To   string `json:"to"`
	// RepliedTask is the ID of the human task that a message to the run closed, when that is
	// what moved the run.
	RepliedTask string `json:"repliedTask,omitempty"`
}

// setStatusQuery answers StatusQuery from r. A query handler issues no command, so it adds
// no history event and replays the same on runs that started without it
// (TestTheStatusQueryAddsNoHistoryEvents, TestReplayRecordedHistories).
func (r *runner) setStatusQuery(ctx workflow.Context) error {
	return workflow.SetQueryHandler(ctx, StatusQuery, func() (RunStatus, error) {
		def := &r.in.Definition
		s := RunStatus{Workflow: def.Name, Title: r.title, Decisions: slices.Clone(r.decisions), Skipped: slices.Clone(r.skipped), Descriptions: def.Descriptions(),
			Messages: r.messages.accepted, Unread: len(r.messages.queued), Stopping: ctx.Err() != nil}
		steps := def.AllSteps()
		if i := slices.IndexFunc(steps, func(st ir.Step) bool { return st.Name == r.at }); i >= 0 {
			s.Kind, s.DiscussWith = steps[i].Kind, r.discussWith(steps[i])
		}
		if len(def.Stages) == 0 {
			s.Step = r.at
			return s, nil
		}
		s.Stage, s.Visits, s.Transitions = r.at, map[string]int{}, slices.Clone(r.transitions)
		for name, sr := range r.top.steps {
			if sr.Visits > 0 {
				s.Visits[name] = sr.Visits
			}
		}
		return s, nil
	})
}

func (r *runner) moved(t Transition) {
	r.transitions = latest(r.transitions, t, MaxTransitions)
}

// latest is list with v added and at most n elements, the oldest dropped first.
func latest[T any](list []T, v T, n int) []T {
	list = append(list, v)
	return slices.Delete(list, 0, max(0, len(list)-n))
}

// decided records how the approval task of step ended. A message that ends an approval
// decides nothing.
func (r *runner) decided(task, step string, d Decision) {
	if d.Replied {
		return
	}
	outcome := OutcomeRejected
	switch {
	case d.TimedOut:
		outcome = OutcomeTimedOut
	case d.Approved:
		outcome = OutcomeApproved
	}
	r.decisions = latest(r.decisions, TaskDecision{Task: task, Step: step, Outcome: outcome, Bridged: d.Via != ""}, MaxDecisions)
}

// RunClient is the part of the Temporal client ReadRun uses.
type RunClient interface {
	DescribeWorkflow(ctx context.Context, workflowID, runID string) (*client.WorkflowExecutionDescription, error)
	QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args ...any) (converter.EncodedValue, error)
	GetWorkflow(ctx context.Context, workflowID, runID string) client.WorkflowRun
	GetWorkflowHistory(ctx context.Context, workflowID, runID string, isLongPoll bool, filterType enumspb.HistoryEventFilterType) client.HistoryEventIterator
	ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
}

// ExecutionStatus is a run's Temporal execution status by its short name, such as Running
// or Completed, as ReadRun and the inbox's runs list report it.
type ExecutionStatus string

// StatusOf is s's short name.
func StatusOf(s enumspb.WorkflowExecutionStatus) ExecutionStatus {
	return ExecutionStatus(strings.TrimPrefix(s.String(), "WORKFLOW_EXECUTION_STATUS_"))
}

// ExecutionRunning is an open run's ExecutionStatus.
var ExecutionRunning = StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)

// RunView is where a run stands: an open run's RunStatus, a completed run's visits,
// decisions, skips and descriptions, or how a failed run failed and the same without the visits.
// A closed run also has the messages no agent step took.
// It holds no step input or output, except what the Workflow's author puts in Title.
type RunView struct {
	ID     string     `json:"id"`
	Status string     `json:"status"`
	Start  time.Time  `json:"start"`
	Close  *time.Time `json:"close,omitempty"`
	// Parent is the ID of the run that called this one.
	Parent string `json:"parent,omitempty"`
	RunStatus
	// Declined says that a completed run ended because nobody approved its last decision.
	Declined    bool   `json:"declined,omitempty"`
	FailedStep  string `json:"failedStep,omitempty"`
	FailureType string `json:"failureType,omitempty"`
	Failure     string `json:"failure,omitempty"`
}

// OpenTask is a human task waiting in a run, from an approval step or an agent's question.
type OpenTask struct {
	ID         string     `json:"id"`
	Kind       string     `json:"kind"`
	Step       string     `json:"step"`
	Item       *int       `json:"item,omitempty"`
	DeadlineAt *time.Time `json:"deadlineAt,omitempty"`
	// Assignees are the policy's users and groups, as user:<name> and group:<name>.
	Assignees []string `json:"assignees"`
}

// ReadRun reads the run with workflow ID id. It returns a *serviceerror.NotFound when no run
// has that ID, when the ID names one of a run's child workflows (TestGetRun), and when the
// run started before since, which it decides before it asks the run anything
// (TestDirectMode).
func ReadRun(ctx context.Context, c RunClient, id string, since time.Time) (RunView, error) {
	d, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		return RunView{}, err
	}
	if d.WorkflowType.Name != RunWorkflowName || d.WorkflowStartTime.Before(since) {
		return RunView{}, serviceerror.NewNotFound("no run " + id)
	}
	run := d.WorkflowExecution.RunID
	v := RunView{ID: id, Status: string(StatusOf(d.Status)), Start: d.WorkflowStartTime, Close: d.WorkflowCloseTime}
	if d.ParentWorkflowExecution != nil {
		v.Parent = d.ParentWorkflowExecution.ID
	}
	switch d.Status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		q, err := c.QueryWorkflow(ctx, id, run, StatusQuery)
		if err != nil {
			return RunView{}, err
		}
		if err := q.Get(&v.RunStatus); err != nil {
			return RunView{}, err
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		var res RunResult
		if err := c.GetWorkflow(ctx, id, run).Get(ctx, &res); err != nil {
			return RunView{}, err
		}
		v.Decisions, v.Declined, v.Skipped, v.Descriptions, v.Unread = res.Decisions, res.Declined, res.Skipped, res.Descriptions, res.Unread
		v.Visits = map[string]int{}
		for name, sr := range res.Steps {
			if sr.Visits > 0 {
				v.Visits[name] = sr.Visits
			}
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		f, err := CloseFailure(ctx, c, id, run)
		if err != nil {
			return RunView{}, err
		}
		v.FailedStep, v.FailureType, v.Failure = FailedStep(f), f.GetApplicationFailureInfo().GetType(), FailureMessage(f)
		// The client decodes the details that withRecord adds.
		err = c.GetWorkflow(ctx, id, run).Get(ctx, nil)
		if _, ended := errors.AsType[*temporal.WorkflowExecutionError](err); !ended {
			return RunView{}, err
		}
		if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && app.HasDetails() {
			record := []any{new([]CallEnd), &v.Decisions, &v.Skipped, &v.Unread, &v.Descriptions}
			// A called run leaves out the last details that don't fit.
			for len(record) > 0 && app.Details(record...) != nil {
				record = record[:len(record)-1]
			}
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		err := c.GetWorkflow(ctx, id, run).Get(ctx, nil)
		canceled, ok := errors.AsType[*temporal.CanceledError](err)
		if !ok {
			return RunView{}, err
		}
		if canceled.HasDetails() {
			if err := canceled.Details(&v.Unread); err != nil {
				return RunView{}, err
			}
		}
	}
	return v, nil
}

// OpenTasks lists up to 20 open human tasks under a run, whoever they are assigned to. Each
// task's ID starts with its run's.
func OpenTasks(ctx context.Context, c RunClient, run string) ([]OpenTask, error) {
	query := fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = 'Running' AND WorkflowId STARTS_WITH %s", HumanTaskWorkflowName, Quote(run+"/"))
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{PageSize: maxTasks, Query: query})
	if err != nil {
		return nil, err
	}
	var tasks []OpenTask
	for _, e := range resp.GetExecutions() {
		// Describe resolves a memo kept in external storage, which a list leaves as a reference.
		d, err := c.DescribeWorkflow(ctx, e.GetExecution().GetWorkflowId(), e.GetExecution().GetRunId())
		if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
			continue
		}
		if err != nil {
			return nil, err
		}
		var m TaskMemo
		if err := d.GetMemoValue(TaskMemoField, &m); err != nil {
			return nil, err
		}
		assignees, _ := d.TypedSearchAttributes.GetKeywordList(AssigneesKey)
		tasks = append(tasks, OpenTask{
			ID: e.GetExecution().GetWorkflowId(), Kind: m.Kind, Step: m.Step, Item: m.Item,
			DeadlineAt: m.DeadlineAt, Assignees: assignees,
		})
	}
	slices.SortFunc(tasks, func(a, b OpenTask) int { return strings.Compare(a.ID, b.ID) })
	return tasks, nil
}

// CloseFailure reads a failed run's close event, and nothing else of its history.
func CloseFailure(ctx context.Context, c RunClient, workflowID, runID string) (*failurepb.Failure, error) {
	events := c.GetWorkflowHistory(ctx, workflowID, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !events.HasNext() {
		return nil, nil
	}
	ev, err := events.Next()
	if err != nil {
		return nil, err
	}
	return ev.GetWorkflowExecutionFailedEventAttributes().GetFailure(), nil
}

// FailureMessage joins the messages down a failure's causes. A failure's details are
// payloads, so they stay out.
func FailureMessage(f *failurepb.Failure) string {
	var messages []string
	for ; f != nil; f = f.GetCause() {
		if f.GetMessage() != "" {
			messages = append(messages, f.GetMessage())
		}
	}
	return strings.Join(messages, ": ")
}

// Quote quotes s as a string in a visibility query, as the SQL visibility stores read it.
func Quote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}
