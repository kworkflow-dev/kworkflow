package inbox

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// interruptRun ends the turn of the agent that works, so that it gets a message that waits for it now.
func (b *Inbox) interruptRun(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	body, err := httpx.ReadBody(w, r, 1<<10, httpx.Error(http.StatusRequestEntityTooLarge, "the body is over 1 KiB"))
	if err != nil {
		return err
	}
	var req struct{ Message int }
	if err := json.Unmarshal(body, &req); err != nil || req.Message < 1 {
		return httpx.Error(http.StatusBadRequest, "the body must be JSON with message, the number of a message that the run accepted")
	}
	ns, run := runOf(r, interruptSuffix)
	if err := b.interrupt(r.Context(), Person(person, via), ns, run, req.Message); err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusAccepted, map[string]string{"id": run})
	return nil
}

func (b *Inbox) interrupt(ctx context.Context, c Caller, ns, runID string, message int) error {
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", runID))
	run, err := b.openRun(ctx, c, ns, runID, "interrupt an agent here", time.Time{})
	if err == nil {
		var handle client.WorkflowUpdateHandle
		// A second press needs no ID of its own. The run refuses it once the agent has the message.
		handle, err = b.Temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: run.ID, RunID: run.RunID, UpdateName: engine.InterruptUpdate, WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{message},
		})
		if err == nil {
			err = handle.Get(ctx, nil)
		}
		if engine.ErrorType(err) == engine.ErrInterrupting {
			err = nil // The agent gets this message as well.
		}
		if err != nil {
			se := classify(err)
			if se.Status >= http.StatusInternalServerError {
				b.Logger.ErrorContext(ctx, "interrupt an agent", "run", runID, "error", err)
			}
			err = se
		}
	}
	if err != nil {
		b.refused(ctx, "agent not interrupted", c, err, "run", runID, "message", message)
		return err
	}
	b.Logger.InfoContext(ctx, "agent interrupted", "audit", true, "run", runID, "message", message, "person", c.name(), "via", c.via, "workflow_run_id", run.RunID)
	return nil
}
