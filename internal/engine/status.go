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
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/sync/errgroup"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// StatusQuery is the query a run answers with its RunStatus.
const StatusQuery = "kw-status"

// MaxDecisions is how many of a run's latest approval decisions it keeps.
const MaxDecisions = 20

// maxMessageReports is how many of a run's latest MessageReports it keeps. shortcut: a bridge that
// is down for more turns than this never shows the oldest; let it page them then.
const maxMessageReports = 20

// maxEarlier is how many of a run's latest Earlier visits it keeps, each with up to two reports. A reader that
// misses more loses the oldest.
const maxEarlier = 10

// maxAgentAnswers is how many of a run's latest AgentAnswers it keeps. Like maxMessageReports, it
// bounds what a bridge that was down can still show.
const maxAgentAnswers = 20

// maxTasks is how many of a run's open human tasks OpenTasks lists.
const maxTasks = 20

// ReadTimeout is how long a caller gives ReadRun and its task listing together. A query
// waits for a worker, and none may be running.
const ReadTimeout = 10 * time.Second

// RunStatus is where a run is, or was when it closed.
type RunStatus struct {
	// Workflow is the name of the run's Workflow.
	Workflow string `json:"workflow,omitempty"`
	// Title says what the run is about, from its Workflow's conversation.title.
	Title string `json:"title,omitempty"`
	// About is Markdown that says more of it, from conversation.about, or "" until a step it reads succeeded.
	About string `json:"about,omitempty"`
	// Place says when the run gets a thread, from its Workflow's conversation.place. A called run
	// lacks it, and Steps, until it has loaded its Workflow.
	Place ir.Place `json:"place,omitempty"`
	// Detail is the Workflow's conversation.detail.
	Detail ir.Detail `json:"detail,omitempty"`
	// Agent answers people in the run's thread, or "" when its Workflow names none.
	Agent string `json:"agent,omitempty"`
	// Steps are the run's top-level steps or stages, in the order a reader sees them.
	Steps []StepState `json:"steps,omitempty"`
	// Earlier are the latest visits of steps that a later round replaced in Steps, in the order they ran. It has
	// only visits with a report or a Back, and those that didn't end well.
	Earlier []StepState `json:"earlier,omitempty"`
	// Documents are the run's documents that have a version, without their texts.
	Documents []RunDocument `json:"documents,omitempty"`
	// Decisions are how the latest MaxDecisions of the run's approvals ended, oldest first.
	Decisions []TaskDecision `json:"decisions,omitempty"`
	// Reading is the approval with a document whose task a message ended and whose agent answers, until the run reaches the approval
	// again. The approval then asks again, under the same task ID for the same text and under a new one for a new text.
	Reading string `json:"reading,omitempty"`
	// Declined says that nobody approved the last approval and that the run did nothing after it.
	Declined bool `json:"declined,omitempty"`
	// Descriptions are what the Workflow's author says its steps do, by step name. A step without
	// one is left out.
	Descriptions map[string]string `json:"descriptions,omitempty"`
	// Result is what the Workflow's author says the run leaves, once its last step ended.
	Result *ir.Result `json:"result,omitempty"`
	// Messages is how many messages the run has accepted. Waiting has the numbers of those that
	// wait for an agent, or did when the run closed, lowest first. They needn't be the last ones
	// (TestTheStatusNamesTheMessagesThatWait).
	Messages int   `json:"messages,omitempty"`
	Waiting  []int `json:"waiting,omitempty"`
	// Discussed is the number of the last message that the run had when a message last sent it back to
	// an agent. Those up to it don't do that again.
	Discussed int `json:"discussed,omitempty"`
	// MessagesTo are the only stages whose agents take messages, or nil when every agent step does.
	// HistoryFull says that the run has no room to go back to one for a message.
	MessagesTo  []string `json:"messagesTo,omitempty"`
	HistoryFull bool     `json:"historyFull,omitempty"`
	// MessageReports are what came of the latest turns that agents had for messages, oldest first.
	MessageReports []MessageReport `json:"messageReports,omitempty"`
	// AgentAnswers count the questions that agents answered in place of a person, oldest first.
	AgentAnswers []AgentAnswers `json:"agentAnswers,omitempty"`
	// Shown are the latest posts about events that the author of a wait has the run's thread show, oldest first.
	Shown []ShownPost `json:"shown,omitempty"`
	// Stopping says that someone or something canceled the run and it hasn't closed yet.
	Stopping bool `json:"stopping,omitempty"`
}

// MessageReport is the step's report on what its agent replied to messages, and on that reply alone
// (TestTheReportOnAReplyToAMessage).
type MessageReport struct {
	Step string `json:"step"`
	// Number is the MessageReceipt's of the last message that the agent had in that turn.
	Number int       `json:"number"`
	At     time.Time `json:"at"`
	Report string    `json:"report"`
}

// AgentAnswers is how many questions of Step's agent the agent of By answered during Visit, the
// top-level step's that Step is or is in. It holds no question and no answer.
type AgentAnswers struct {
	Step  string `json:"step"`
	By    string `json:"by"`
	Count int    `json:"count"`
	Visit string `json:"visit"`
	// At is when the turn with the last of them ended.
	At time.Time `json:"at"`
}

// The outcomes of a TaskDecision.
const (
	OutcomeApproved = "approved"
	OutcomeRejected = "rejected"
	OutcomeTimedOut = "timed_out"
	// OutcomeReplied says that a message to the run ended the approval, for the agent of a messagesTo
	// stage to answer.
	OutcomeReplied = "replied"
)

// TaskDecision is how an approval of a run ended. It leaves out who decided and why, which
// are step output.
type TaskDecision struct {
	Task    string `json:"task"`
	Step    string `json:"step"`
	Outcome string `json:"outcome"`
	// Bridged says that a bridge answered for the person.
	Bridged bool `json:"bridged,omitempty"`
	// At is when the run took the decision.
	At time.Time `json:"at,omitzero"`
	// Version is the version of the document that the approval showed, or 0 without one.
	Version int `json:"version,omitempty"`
}

// reading is the approval whose message the run is answering, or "".
func (r *runner) reading() string {
	if r.asked == nil {
		return ""
	}
	return r.asked.stage
}

// setStatusQuery answers StatusQuery from r. A query handler issues no command, so it adds
// no history event and replays the same on runs that started without it
// (TestTheStatusQueryAddsNoHistoryEvents, TestReplayRecordedHistories).
func (r *runner) setStatusQuery(ctx workflow.Context) error {
	return workflow.SetQueryHandler(ctx, StatusQuery, func() (RunStatus, error) {
		def := &r.in.Definition
		s := RunStatus{Workflow: def.Name, Title: r.title, About: r.about, Place: def.Place, Detail: def.Detail, Agent: def.Agent, Steps: slices.Clone(r.rows), Earlier: slices.Clone(r.earlier), Decisions: slices.Clone(r.decisions), Reading: r.reading(), Documents: r.documentList(false), Declined: r.declined,
			Descriptions: def.Descriptions(), Result: r.result, Messages: r.messages.accepted, Waiting: r.messages.numbers(), Discussed: r.messages.discussed, MessagesTo: def.MessagesTo, HistoryFull: r.historyFull, MessageReports: slices.Clone(r.messageReports), AgentAnswers: slices.Clone(r.agentAnswers), Shown: r.shownPosts(), Stopping: r.stopping()}
		if now := s.Current(); now != nil {
			// workflow.Now stands still between the run's own events, and a test's clock runs ahead
			// of time.Now. No history records what a query reads.
			now.TakesMessages = workflow.Now(ctx).Before(now.messagesUntil) && time.Now().Before(now.messagesUntil)
			if len(r.retries) > 0 {
				first := slices.MinFunc(r.retries, func(a, b *wait) int { return a.next.Compare(b.next) })
				now.Retries = &Retries{Count: len(r.retries), Next: first.next}
			}
		}
		return s, nil
	})
}

// latest is list with v added and at most n elements, the oldest dropped first.
func latest[T any](list []T, v T, n int) []T {
	list = append(list, v)
	return slices.Delete(list, 0, max(0, len(list)-n))
}

// decided records how the approval task of step ended, and when, for the version of doc that it showed.
func (r *runner) decided(ctx workflow.Context, task, step string, doc *TaskDocument, d Decision) {
	outcome := OutcomeRejected
	switch {
	case d.Replied:
		outcome = OutcomeReplied
	case d.TimedOut:
		outcome = OutcomeTimedOut
	case d.Approved:
		outcome = OutcomeApproved
	}
	decision := TaskDecision{Task: task, Step: step, Outcome: outcome, Bridged: d.Via != "", At: workflow.Now(ctx)}
	if doc != nil {
		decision.Version = doc.Version
	}
	r.decisions = latest(r.decisions, decision, MaxDecisions)
}

// RunClient is the part of the Temporal client ReadRun uses.
type RunClient interface {
	DescribeWorkflow(ctx context.Context, workflowID, runID string) (*client.WorkflowExecutionDescription, error)
	QueryWorkflow(ctx context.Context, workflowID, runID, queryType string, args ...any) (converter.EncodedValue, error)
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

// RunView is a run's RunStatus with when it ran, and how it failed. It holds no step input or
// output, except what the Workflow's author puts in Title or About, or has the thread show. A closed run whose worker can't
// replay it has no RunStatus.
type RunView struct {
	ID     string     `json:"id"`
	Status string     `json:"status"`
	Start  time.Time  `json:"start"`
	Close  *time.Time `json:"close,omitempty"`
	// Parent is the ID of the run that called this one.
	Parent string `json:"parent,omitempty"`
	RunStatus
	FailedStep  string `json:"failedStep,omitempty"`
	FailureType string `json:"failureType,omitempty"`
	Failure     string `json:"failure,omitempty"`
	// AskedIn is where a bridge's person asked for the run, as RunMemo.Thread has it. Only the inbox
	// passes it on.
	AskedIn string `json:"-"`
	// turns are the open child workflows that each run an agent's turn, and approvals the IDs of those
	// that are an approval's task.
	turns     []*workflowpb.PendingChildExecutionInfo
	approvals []string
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
//
// It reads which approvals the run waits for before it asks the run how they ended. So one that ends in
// between is among the first, and one that isn't has its end in the run's history, which the run handles
// before it answers (TestGetRun).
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
	var by RunMemo
	// A run that a trigger started has no memo.
	_ = d.GetMemoValue(RunMemoField, &by)
	v.AskedIn = by.Thread
	for _, child := range d.RawResponse.GetPendingChildren() {
		switch child.GetWorkflowTypeName() {
		case AgentStepWorkflowName:
			v.turns = append(v.turns, child)
		case HumanTaskWorkflowName:
			v.approvals = append(v.approvals, child.GetWorkflowId())
		}
	}
	closed := d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	q, err := c.QueryWorkflow(ctx, id, run, StatusQuery)
	if err == nil {
		err = q.Get(&v.RunStatus)
	}
	if _, refused := errors.AsType[*serviceerror.QueryFailed](err); err != nil && (!closed || !refused) {
		return RunView{}, err
	}
	v.Stopping = v.Stopping && !closed
	if now := v.Current(); closed && now != nil {
		// A run that Temporal ended never saw its last step end.
		now.Status, now.Until, now.Ended, now.Agents, now.Retries, now.MessagesTo, now.TakesMessages = StatusCanceled, nil, v.Close, 0, nil, "", false
	}
	if d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_FAILED {
		f, err := CloseFailure(ctx, c, id, run)
		if err != nil {
			return RunView{}, err
		}
		v.FailedStep, v.FailureType, v.Failure = FailedStep(f), f.GetApplicationFailureInfo().GetType(), FailureMessage(f)
	}
	return v, nil
}

// maxTurnReads is how many agents' turns ReadToolCalls reads at the same time.
const maxTurnReads = 10

// toolCallsTimeout is how long ReadToolCalls takes at most, because its callers can do without.
const toolCallsTimeout = 2 * time.Second

// ReadToolCalls sets the ToolCalls of v's current step to what AwaitTask last told of each agent at
// work. An agent whose task it hasn't polled yet counts as one without tool calls. It leaves them nil when
// an agent's last poll failed or didn't tell. For an agent step it also sets when the turn began.
func ReadToolCalls(ctx context.Context, c RunClient, v *RunView) error {
	now := v.Current()
	if now == nil || now.Agents == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, toolCallsTimeout)
	defer cancel()
	turns := make([]*client.WorkflowExecutionDescription, len(v.turns))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(maxTurnReads)
	for i, turn := range v.turns {
		g.Go(func() (err error) {
			turns[i], err = c.DescribeWorkflow(ctx, turn.GetWorkflowId(), turn.GetRunId())
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if now.Kind == ir.KindAgent && len(turns) == 1 {
		now.turnSince = turns[0].WorkflowStartTime
	}
	var all ToolCalls
	for _, d := range turns {
		for _, act := range d.RawResponse.GetPendingActivities() {
			if act.GetActivityType().GetName() != "AwaitTask" || act.GetLastFailure() == nil {
				continue
			}
			last := act.GetLastFailure().GetApplicationFailureInfo()
			if last.GetType() != errNoChange || last.GetDetails() == nil {
				return nil
			}
			var calls polled
			// The SDK encodes a failure's details without the client's converter, so without encryption.
			if err := converter.GetDefaultDataConverter().FromPayloads(last.GetDetails(), &calls); err != nil {
				return err
			}
			all.Count += calls.Count
			if calls.Task.ID != "" {
				calls.Task.Began = d.WorkflowStartTime
				all.Tasks = append(all.Tasks, calls.Task)
			}
			if calls.Latest.After(all.Latest) {
				all.Latest = calls.Latest
			}
		}
	}
	now.ToolCalls = &all
	return nil
}

// Executions lists every execution query matches, a page at a time.
func Executions(ctx context.Context, c RunClient, query string) ([]*workflowpb.WorkflowExecutionInfo, error) {
	req := &workflowservice.ListWorkflowExecutionsRequest{PageSize: 100, Query: query}
	var all []*workflowpb.WorkflowExecutionInfo
	for {
		resp, err := c.ListWorkflow(ctx, req)
		if err != nil {
			return nil, err
		}
		all = append(all, resp.Executions...)
		if req.NextPageToken = resp.NextPageToken; len(req.NextPageToken) == 0 {
			return all, nil
		}
	}
}

func openTasksUnder(run string) string {
	return fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = 'Running' AND WorkflowId STARTS_WITH %s", HumanTaskWorkflowName, Quote(run+"/"))
}

// Unlisted are the approval tasks that v's run waited for when ReadRun began and open, its open tasks, lacks.
// Such a task just ended or just opened.
func (v *RunView) Unlisted(open []*workflowpb.WorkflowExecutionInfo) []string {
	return slices.DeleteFunc(slices.Clone(v.approvals), func(id string) bool {
		return slices.ContainsFunc(open, func(e *workflowpb.WorkflowExecutionInfo) bool { return e.GetExecution().GetWorkflowId() == id })
	})
}

// ReadAsked lists the open human tasks under v, and the IDs of those that its current step opened. It takes
// the agents that asked them off the step's Agents.
func ReadAsked(ctx context.Context, c RunClient, v *RunView) (open []*workflowpb.WorkflowExecutionInfo, current []string, err error) {
	if open, err = Executions(ctx, c, openTasksUnder(v.ID)); err != nil {
		return nil, nil, err
	}
	if now := v.Current(); now != nil {
		for _, e := range open {
			// Visibility can still list a task of the last step for a moment.
			if id := e.GetExecution().GetWorkflowId(); !e.GetStartTime().AsTime().Before(*now.Since) {
				current = append(current, id)
				v.Asked(id)
			}
		}
	}
	return open, current, nil
}

// OpenTasks lists up to 20 open human tasks under a run, whoever they are assigned to. Each
// task's ID starts with its run's.
func OpenTasks(ctx context.Context, c RunClient, run string) ([]OpenTask, error) {
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{PageSize: maxTasks, Query: openTasksUnder(run)})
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
