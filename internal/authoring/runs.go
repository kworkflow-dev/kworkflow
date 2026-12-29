package authoring

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Run is one run as listRuns reports it. It holds no step input or output, which can carry
// data the agent's prompt should not see again.
type Run struct {
	// ID is the run's Temporal workflow ID.
	ID     string     `json:"id"`
	Status string     `json:"status"`
	Start  time.Time  `json:"start"`
	Close  *time.Time `json:"close,omitempty"`
	// FailedStep, FailureType and Failure say how a failed run failed.
	FailedStep  string `json:"failedStep,omitempty"`
	FailureType string `json:"failureType,omitempty"`
	Failure     string `json:"failure,omitempty"`
}

// Runs is what listRuns returns.
type Runs struct {
	Runs []Run `json:"runs"`
	// Incomplete is set when the agent may have started more runs than Runs shows and the limit
	// didn't cut them: the search stopped at maxScanned runs, or couldn't read who started one.
	Incomplete bool `json:"incomplete,omitempty"`
}

type runsInput struct {
	Name  string `json:"name" jsonschema:"The Workflow's name"`
	Limit int    `json:"limit,omitempty" jsonschema:"How many runs to return: 10 by default, at most 50"`
}

const defaultRuns, maxRuns = 10, 50

// maxScanned bounds how many runs listRuns looks through for the ones an agent started.
const maxScanned = 500

// scope refuses a name whose runs the agent may not read, and returns the prefix of the run
// IDs it may read and the time from which it may. For a workflow and trigger the agent
// authored, the prefix is every run of the trigger. For a workflow the agent may start with
// startRun, it is every run started through the inbox or startRun, and started is true,
// because the agent may read only those it started, as testRunTools shows. In direct mode the
// time is the Workflow's creation, which hides the runs an earlier holder of the name started
// before then (testListRuns, testRunTools). A run that starts in the same second, or later from an event accepted
// before the delete, still shows (#147). GitOps mode gives no time, so it hides none.
func (s *Server) scope(ctx context.Context, agent, name string) (prefix string, since time.Time, started bool, err error) {
	since, err = s.mode.Authored(ctx, agent, name)
	if err == nil || s.starter == nil {
		return engine.RunID(s.namespace, name, ""), since, false, err
	}
	refused := fmt.Errorf("%q isn't a Workflow whose runs you may read", name)
	var wf v1alpha1.Workflow
	if getErr := s.starter.Workflows.Get(ctx, client.ObjectKey{Namespace: s.namespace, Name: name}, &wf); getErr != nil {
		if apierrors.IsNotFound(getErr) {
			return "", time.Time{}, false, refused
		}
		return "", time.Time{}, false, getErr
	}
	// startRun refuses an agent's Workflow, so naming an agent there grants nothing (testRunTools).
	if _, gated := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]; gated || wf.Spec.AllowedStarters == nil || !slices.Contains(wf.Spec.AllowedStarters.Agents, agent) {
		return "", time.Time{}, false, refused
	}
	return engine.RunID(s.namespace, name, inbox.RunIDPrefix), wf.CreationTimestamp.Time, true, nil
}

// startedBy says whether the agent started the run e with startRun. The server that starts a
// run records the initiator in its memo, and a caller can't choose it, as testRunTools and
// TestStartRun show. A run without a memo is one that an event, a schedule or a call started. It
// fails when the memo names nobody or can't be decoded.
func (s *Server) startedBy(agent string, e *workflowpb.WorkflowExecutionInfo) (bool, error) {
	if e.GetType().GetName() != engine.RunWorkflowName {
		return false, nil
	}
	memo, has := e.GetMemo().GetFields()[engine.RunMemoField]
	if !has {
		return false, nil
	}
	var m engine.RunMemo
	err := cmp.Or(s.DataConverter, converter.GetDefaultDataConverter()).FromPayload(memo, &m)
	if err == nil && m.InitiatorSystem == "" {
		err = errors.New("the memo names nobody")
	}
	if err != nil {
		return false, fmt.Errorf("can't read who started run %s: %w", e.GetExecution().GetWorkflowId(), err)
	}
	return m.InitiatorSystem == engine.SystemAgent && m.Initiator == agent, nil
}

// readable refuses run id unless the agent may read it, and returns the time from which the
// agent may read that Workflow's runs.
func (s *Server) readable(ctx context.Context, agent, id string) (time.Time, error) {
	name, err := s.workflowOf(id)
	if err != nil {
		return time.Time{}, err
	}
	prefix, since, started, err := s.scope(ctx, agent, name)
	if err != nil {
		return time.Time{}, err
	}
	noRun := fmt.Errorf("no run %s", id)
	if !strings.HasPrefix(id, prefix) {
		return time.Time{}, noRun
	}
	if !started {
		return since, nil
	}
	d, err := s.runs.DescribeWorkflow(ctx, id, "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return time.Time{}, noRun
	}
	if err != nil {
		return time.Time{}, err
	}
	mine, err := s.startedBy(agent, d.RawResponse.GetWorkflowExecutionInfo())
	if err != nil {
		s.unreadable(ctx, err)
	}
	if !mine {
		return time.Time{}, noRun
	}
	return since, nil
}

// unreadable tells the operator why the agent doesn't get a run. The agent learns only that
// it doesn't, because the run may be someone else's.
func (s *Server) unreadable(ctx context.Context, err error) {
	trace.SpanFromContext(ctx).RecordError(err)
	s.logger.WarnContext(ctx, "run not readable", "error", err)
}

// listRuns reports the latest runs that scope lets the agent read, in the order Temporal's
// visibility store returns them.
func (s *Server) listRuns(ctx context.Context, agent string, in runsInput) (Runs, error) {
	if err := checkName(in.Name); err != nil {
		return Runs{}, err
	}
	prefix, since, started, err := s.scope(ctx, agent, in.Name)
	if err != nil {
		return Runs{}, err
	}
	limit := in.Limit
	if limit <= 0 {
		limit = defaultRuns
	}
	limit = min(limit, maxRuns)
	query := fmt.Sprintf("WorkflowType = '%s' AND WorkflowId STARTS_WITH '%s'", engine.RunWorkflowName, prefix)
	if !since.IsZero() {
		query += " AND StartTime >= '" + since.UTC().Format(time.RFC3339) + "'"
	}
	req := &workflowservice.ListWorkflowExecutionsRequest{PageSize: int32(limit), Query: query}
	if started {
		// One call when the server allows it. A run that closes between two pages is on both.
		req.PageSize = maxScanned
	}
	var found []*workflowpb.WorkflowExecutionInfo
	runs := Runs{Runs: []Run{}}
	for scanned := 0; ; {
		resp, err := s.runs.ListWorkflow(ctx, req)
		if err != nil {
			return Runs{}, err
		}
		for _, e := range resp.GetExecutions() {
			if started {
				mine, err := s.startedBy(agent, e)
				if err != nil {
					if !runs.Incomplete { // one line a call, however many runs it can't read
						s.unreadable(ctx, err)
					}
					runs.Incomplete = true
				}
				listed := func(f *workflowpb.WorkflowExecutionInfo) bool {
					return f.GetExecution().GetWorkflowId() == e.GetExecution().GetWorkflowId()
				}
				if !mine || slices.ContainsFunc(found, listed) {
					continue
				}
			}
			if found = append(found, e); len(found) == limit {
				break
			}
		}
		scanned += len(resp.GetExecutions())
		req.NextPageToken = resp.GetNextPageToken()
		if !started || len(found) == limit || len(req.NextPageToken) == 0 {
			break
		}
		if scanned >= maxScanned {
			runs.Incomplete = true
			break
		}
	}
	for _, e := range found {
		r := Run{
			ID:     e.GetExecution().GetWorkflowId(),
			Status: strings.ToLower(string(engine.StatusOf(e.GetStatus()))),
			Start:  e.GetStartTime().AsTime(),
		}
		if e.GetCloseTime() != nil {
			at := e.GetCloseTime().AsTime()
			r.Close = &at
		}
		if e.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_FAILED {
			f, err := engine.CloseFailure(ctx, s.runs, e.GetExecution().GetWorkflowId(), e.GetExecution().GetRunId())
			if err != nil {
				return Runs{}, err
			}
			r.FailedStep, r.FailureType, r.Failure = engine.FailedStep(f), f.GetApplicationFailureInfo().GetType(), engine.FailureMessage(f)
		}
		runs.Runs = append(runs.Runs, r)
	}
	return runs, nil
}

type runInput struct {
	ID string `json:"id" jsonschema:"The run's ID, as listRuns returns it"`
}

// RunDetail is one run as runStatus reports it. An open run adds its open tasks.
type RunDetail struct {
	engine.RunView
	Tasks []engine.OpenTask `json:"tasks,omitempty"`
}

// workflowOf returns the name of the workflow whose run id is, in the server's namespace.
func (s *Server) workflowOf(id string) (string, error) {
	rest, ok := strings.CutPrefix(id, "run/"+s.namespace+"/")
	name, _, _ := strings.Cut(rest, "/")
	if !ok || checkName(name) != nil {
		return "", fmt.Errorf("%q is not a run of a workflow in %s", id, s.namespace)
	}
	return name, nil
}

// runStatus reads one run that listRuns would list.
func (s *Server) runStatus(ctx context.Context, agent string, in runInput) (RunDetail, error) {
	since, err := s.readable(ctx, agent, in.ID)
	if err != nil {
		return RunDetail{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, engine.ReadTimeout)
	defer cancel()
	v, err := engine.ReadRun(ctx, s.runs, in.ID, since)
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return RunDetail{}, fmt.Errorf("no run %s", in.ID)
	}
	if err != nil {
		return RunDetail{}, err
	}
	v.Status = strings.ToLower(v.Status)
	// The texts can quote the run's input, which anyone who sends an event may have written.
	v.RunStatus = v.WithoutQuotes()
	d := RunDetail{RunView: v}
	if v.Close == nil {
		if d.Tasks, err = engine.OpenTasks(ctx, s.runs, in.ID); err != nil {
			return RunDetail{}, err
		}
		for _, t := range d.Tasks {
			d.Asked(t.ID)
		}
	}
	return d, nil
}

type startInput struct {
	Name  string         `json:"name" jsonschema:"The Workflow's name"`
	Input map[string]any `json:"input" jsonschema:"The run's input, which the Workflow reads as input"`
	ID    string         `json:"id,omitempty" jsonschema:"A key you choose. A retry with the same key returns the same run instead of starting another, while Temporal still keeps that run"`
}

// StartedRun is what startRun returns.
type StartedRun struct {
	// ID is the run's ID, which runStatus takes. It is empty when the agent may not read the run that
	// is already open.
	ID string `json:"id,omitempty"`
	// AlreadyOpen says that nothing started, because an open run has the same concurrency key.
	AlreadyOpen bool `json:"alreadyOpen,omitempty"`
}

// startRun starts a run as the agent, who becomes its initiator.
func (s *Server) startRun(ctx context.Context, agent string, in startInput) (StartedRun, error) {
	started, err := s.starter.StartRun(ctx, inbox.Agent(agent), inbox.Start{Namespace: s.namespace, Workflow: in.Name, Input: in.Input, Key: in.ID})
	if started.AlreadyOpen {
		if _, unreadable := s.readable(ctx, agent, started.ID); unreadable != nil {
			started.ID = ""
		}
	}
	return StartedRun{ID: started.ID, AlreadyOpen: started.AlreadyOpen}, err
}

type sendInput struct {
	Run  string `json:"run" jsonschema:"The run's ID, as startRun returns it"`
	Text string `json:"text" jsonschema:"The message"`
	ID   string `json:"id,omitempty" jsonschema:"A key you choose. A retry with the same key sends nothing new"`
}

// sendToRun sends a message as the agent to a run that runStatus would read. The run takes it
// only from the agent that started it, as testRunTools shows.
func (s *Server) sendToRun(ctx context.Context, agent string, in sendInput) (sent inbox.SentMessage, err error) {
	err = inbox.Within(ctx, func(ctx context.Context) error {
		since, err := s.readable(ctx, agent, in.Run)
		if err != nil {
			return err
		}
		sent, err = s.starter.SendMessage(ctx, inbox.Agent(agent), s.namespace, in.Run, in.Text, in.ID, since)
		return err
	})
	return sent, err
}
