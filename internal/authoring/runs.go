package authoring

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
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
}

type runsInput struct {
	Name  string `json:"name" jsonschema:"The Workflow's name"`
	Limit int    `json:"limit,omitempty" jsonschema:"How many runs to return: 10 by default, at most 50"`
}

const defaultRuns, maxRuns = 10, 50

// scope refuses a name whose runs the agent may not read, and returns the prefix of the run
// IDs it may read and the time from which it may. For a workflow and trigger the agent
// authored, the prefix is every run of the trigger. For a workflow the agent may start with
// startRun, it is every run started through the inbox or startRun, which a trigger of that
// name can't start, as testRunTools shows. In direct mode the time is the Workflow's creation,
// which hides the runs an earlier holder of the name started before then (testListRuns,
// testRunTools). A run that starts in the same second, or later from an event accepted
// before the delete, still shows (#147). GitOps mode gives no time, so it hides none.
func (s *Server) scope(ctx context.Context, agent, name string) (string, time.Time, error) {
	since, err := s.mode.Authored(ctx, agent, name)
	if err == nil || s.starter == nil {
		return engine.RunID(s.namespace, name, ""), since, err
	}
	refused := fmt.Errorf("%q isn't a Workflow whose runs you may read", name)
	var wf v1alpha1.Workflow
	if getErr := s.starter.Workflows.Get(ctx, client.ObjectKey{Namespace: s.namespace, Name: name}, &wf); getErr != nil {
		if apierrors.IsNotFound(getErr) {
			return "", time.Time{}, refused
		}
		return "", time.Time{}, getErr
	}
	// startRun refuses an agent's Workflow, so naming an agent there grants nothing (testRunTools).
	if _, gated := wf.Annotations[v1alpha1.ApprovalGatedAnnotation]; gated || wf.Spec.AllowedStarters == nil || !slices.Contains(wf.Spec.AllowedStarters.Agents, agent) {
		return "", time.Time{}, refused
	}
	return engine.RunID(s.namespace, name, inbox.RunIDPrefix), wf.CreationTimestamp.Time, nil
}

// readable refuses run id unless scope covers its Workflow and its ID prefix, and returns the
// time from which the agent may read that Workflow's runs.
func (s *Server) readable(ctx context.Context, agent, id string) (time.Time, error) {
	name, err := s.workflowOf(id)
	if err != nil {
		return time.Time{}, err
	}
	prefix, since, err := s.scope(ctx, agent, name)
	if err != nil {
		return time.Time{}, err
	}
	if !strings.HasPrefix(id, prefix) {
		return time.Time{}, fmt.Errorf("no run %s", id)
	}
	return since, nil
}

// listRuns reports the latest runs that scope lets the agent read, in the order Temporal's
// visibility store returns them.
func (s *Server) listRuns(ctx context.Context, agent string, in runsInput) (Runs, error) {
	if err := checkName(in.Name); err != nil {
		return Runs{}, err
	}
	prefix, since, err := s.scope(ctx, agent, in.Name)
	if err != nil {
		return Runs{}, err
	}
	limit := in.Limit
	if limit <= 0 {
		limit = defaultRuns
	}
	query := fmt.Sprintf("WorkflowType = '%s' AND WorkflowId STARTS_WITH '%s'", engine.RunWorkflowName, prefix)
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
	d := RunDetail{RunView: v}
	if v.Close == nil {
		d.Tasks, err = engine.OpenTasks(ctx, s.runs, in.ID)
	}
	return d, err
}

type startInput struct {
	Name  string         `json:"name" jsonschema:"The Workflow's name"`
	Input map[string]any `json:"input" jsonschema:"The run's input, which the Workflow reads as input"`
	ID    string         `json:"id,omitempty" jsonschema:"A key you choose. A retry with the same key returns the same run instead of starting another, while Temporal still keeps that run"`
}

// StartedRun is what startRun returns.
type StartedRun struct {
	// ID is the run's ID, which runStatus and sendToRun take.
	ID string `json:"id"`
}

// startRun starts a run as the agent, who becomes its initiator.
func (s *Server) startRun(ctx context.Context, agent string, in startInput) (StartedRun, error) {
	id, _, err := s.starter.StartRun(ctx, inbox.Agent(agent), s.namespace, in.Name, in.Input, in.ID)
	return StartedRun{ID: id}, err
}

type sendInput struct {
	Run  string `json:"run" jsonschema:"The run's ID, as startRun returns it"`
	Text string `json:"text" jsonschema:"The message"`
	ID   string `json:"id,omitempty" jsonschema:"A key you choose. A retry with the same key sends nothing new"`
}

// SentMessage is what sendToRun returns.
type SentMessage struct {
	ID string `json:"id"`
}

// sendToRun sends a message as the agent to a run that runStatus would read. The run takes it
// only from the agent that started it, as testRunTools shows.
func (s *Server) sendToRun(ctx context.Context, agent string, in sendInput) (SentMessage, error) {
	since, err := s.readable(ctx, agent, in.Run)
	if err != nil {
		return SentMessage{}, err
	}
	id, err := s.starter.SendMessage(ctx, inbox.Agent(agent), s.namespace, in.Run, in.Text, in.ID, since)
	return SentMessage{ID: id}, err
}
