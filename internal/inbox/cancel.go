package inbox

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// cancelRun cancels an open run for person.
func (b *Inbox) cancelRun(w http.ResponseWriter, r *http.Request, person Identity, via string) error {
	ns := r.PathValue("namespace")
	run := "run/" + ns + "/" + strings.TrimSuffix(r.PathValue("id"), cancelSuffix)
	if err := b.CancelRun(r.Context(), Person(person, via), ns, run); err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusAccepted, map[string]string{"id": run})
	return nil
}

// CancelRun asks the open run runID in namespace ns to stop, when openRun lets c. The run closes
// once its steps have stopped. A second request before that changes nothing (TestCancelRun).
func (b *Inbox) CancelRun(ctx context.Context, c Caller, ns, runID string) error {
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", runID))
	run, err := b.openRun(ctx, c, ns, runID, "stop this", time.Time{})
	if err == nil {
		reason := "asked for by " + c.name()
		if c.via != "" {
			reason += " via " + c.via
		}
		err = b.Temporal.CancelWorkflowWithOptions(ctx, client.CancelWorkflowOptions{WorkflowID: runID, RunID: run.RunID, Reason: reason})
		if _, closed := errors.AsType[*serviceerror.NotFound](err); closed {
			err = errRunOver
		} else if err != nil {
			b.Logger.ErrorContext(ctx, "cancel run", "run", runID, "error", err)
			err = errUnavailable
		}
	}
	if err != nil {
		b.refused(ctx, "run not cancelled", c, err, "run", runID)
		return err
	}
	b.Logger.InfoContext(ctx, "run cancel requested", "audit", true, "run", runID, "person", c.name(), "via", c.via, "workflow_run_id", run.RunID)
	return nil
}
