package authoring

import (
	"context"
	"fmt"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalclient "go.temporal.io/sdk/client"

	"github.com/jayaras/kagent-workflows/internal/engine"
)

// RunReader is the part of the Temporal client listRuns uses. Neither call changes a run.
type RunReader interface {
	ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
	GetWorkflowHistory(ctx context.Context, workflowID, runID string, isLongPoll bool, filterType enumspb.HistoryEventFilterType) temporalclient.HistoryEventIterator
}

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
}

type runsInput struct {
	Name  string `json:"name" jsonschema:"The Workflow's name"`
	Limit int    `json:"limit,omitempty" jsonschema:"How many runs to return: 10 by default, at most 50"`
}

const defaultRuns, maxRuns = 10, 50

// listRuns reports the latest runs of the agent's workflow, in the order Temporal's visibility
// store returns them. A run's workflow ID starts with its trigger's name, which an
// authored workflow shares.
func (s *Server) listRuns(ctx context.Context, agent string, in runsInput) (Runs, error) {
	if err := checkName(in.Name); err != nil {
		return Runs{}, err
	}
	since, err := s.mode.Authored(ctx, agent, in.Name)
	if err != nil {
		return Runs{}, err
	}
	limit := in.Limit
	if limit <= 0 {
		limit = defaultRuns
	}
	query := fmt.Sprintf("WorkflowType = '%s' AND WorkflowId STARTS_WITH '%s'", engine.RunWorkflowName, engine.RunID(s.namespace, in.Name, ""))
	if !since.IsZero() {
		query += " AND StartTime >= '" + since.UTC().Format(time.RFC3339) + "'"
	}
	resp, err := s.runs.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{PageSize: int32(min(limit, maxRuns)), Query: query})
	if err != nil {
		return Runs{}, err
	}
	runs := Runs{Runs: []Run{}}
	for _, e := range resp.GetExecutions() {
		r := Run{
			ID:     e.GetExecution().GetWorkflowId(),
			Status: strings.ToLower(strings.TrimPrefix(e.GetStatus().String(), "WORKFLOW_EXECUTION_STATUS_")),
			Start:  e.GetStartTime().AsTime(),
		}
		if e.GetCloseTime() != nil {
			at := e.GetCloseTime().AsTime()
			r.Close = &at
		}
		if e.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_FAILED {
			f, err := s.failure(ctx, e.GetExecution())
			if err != nil {
				return Runs{}, err
			}
			r.FailedStep, r.FailureType, r.Failure = engine.FailedStep(f), f.GetApplicationFailureInfo().GetType(), reason(f)
		}
		runs.Runs = append(runs.Runs, r)
	}
	return runs, nil
}

// failure reads a failed run's close event, and nothing else of its history.
func (s *Server) failure(ctx context.Context, run *commonpb.WorkflowExecution) (*failurepb.Failure, error) {
	events := s.runs.GetWorkflowHistory(ctx, run.GetWorkflowId(), run.GetRunId(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !events.HasNext() {
		return nil, nil
	}
	ev, err := events.Next()
	if err != nil {
		return nil, err
	}
	return ev.GetWorkflowExecutionFailedEventAttributes().GetFailure(), nil
}

// reason joins the messages down a failure's causes. A failure's details are payloads, so
// they stay out.
func reason(f *failurepb.Failure) string {
	var messages []string
	for ; f != nil; f = f.GetCause() {
		if f.GetMessage() != "" {
			messages = append(messages, f.GetMessage())
		}
	}
	return strings.Join(messages, ": ")
}
