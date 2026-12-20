package authoring

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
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

// runStatus reads one run that listRuns would list.
func (s *Server) runStatus(ctx context.Context, agent string, in runInput) (RunDetail, error) {
	rest, ok := strings.CutPrefix(in.ID, "run/"+s.namespace+"/")
	name, _, _ := strings.Cut(rest, "/")
	if !ok || checkName(name) != nil {
		return RunDetail{}, fmt.Errorf("%q is not a run of a workflow in %s", in.ID, s.namespace)
	}
	since, err := s.mode.Authored(ctx, agent, name)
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
	d := RunDetail{RunView: v}
	if v.Close == nil {
		d.Tasks, err = engine.OpenTasks(ctx, s.runs, in.ID)
	}
	return d, err
}
