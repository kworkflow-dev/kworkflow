package inbox

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var cancels, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_inbox_cancels_total",
	metric.WithDescription("Requests to cancel a run, by outcome."))

// cancelRun cancels an open run for person.
func (b *Inbox) cancelRun(w http.ResponseWriter, r *http.Request, id string, person Identity, via string) error {
	ns := r.PathValue("namespace")
	run := "run/" + ns + "/" + id
	err := b.CancelRun(r.Context(), Person(person, via), ns, run)
	cancels.Add(r.Context(), 1, metric.WithAttributes(attribute.String("outcome", outcomeOf(err, "requested"))))
	if err != nil {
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
	log := []any{"audit", true, "run", runID, "person", c.name(), "via", c.via}
	if err != nil {
		b.Logger.InfoContext(ctx, "run not cancelled", append(log, "error", err)...)
		return err
	}
	b.Logger.InfoContext(ctx, "run cancel requested", append(log, "workflowRunID", run.RunID)...)
	return nil
}
