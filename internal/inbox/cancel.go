package inbox

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var cancels, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_inbox_cancels_total",
	metric.WithDescription("Requests to cancel a run, by outcome."))

// Canceled is what became of a request to stop the run ID.
type Canceled struct {
	ID string `json:"id"`
	// AlreadyStopping says that someone else asked for it first.
	AlreadyStopping bool `json:"alreadyStopping,omitempty"`
}

// cancelRun cancels an open run for person.
func (b *Inbox) cancelRun(w http.ResponseWriter, r *http.Request, id string, person Identity, via string) error {
	ns := r.PathValue("namespace")
	out, err := b.CancelRun(r.Context(), Person(person, via), ns, "run/"+ns+"/"+id)
	cancels.Add(r.Context(), 1, metric.WithAttributes(attribute.String("outcome", outcomeOf(err, "requested"))))
	if err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusAccepted, out)
	return nil
}

// CancelRun asks the open run runID in namespace ns to stop, when openRun lets c. The run closes
// once its steps have stopped. A second request changes nothing, and one from the same caller gets the
// same answer, also once the run is over (TestCancelRun).
func (b *Inbox) CancelRun(ctx context.Context, c Caller, ns, runID string) (Canceled, error) {
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", runID))
	reason := "asked for by " + c.name()
	if c.via != "" {
		reason += " via " + c.via
	}
	out := Canceled{ID: runID}
	run, err := b.openRun(ctx, c, ns, runID, "stop this", time.Time{})
	if err == nil || errors.Is(err, errRunOver) {
		first, asked, readErr := b.whyCanceled(ctx, runID)
		switch {
		case readErr != nil:
			b.Logger.ErrorContext(ctx, "read who stopped a run", "run", runID, "error", readErr)
			err = errUnavailable
		case asked && first == reason:
			err = nil
		case asked:
			out.AlreadyStopping = true
		case err == nil:
			err = b.cancel(ctx, run, reason)
		}
	}
	log := []any{"audit", true, "run", runID, "person", c.name(), "via", c.via}
	if err != nil {
		b.Logger.InfoContext(ctx, "run not cancelled", append(log, "error", err)...)
		return Canceled{}, err
	}
	b.Logger.InfoContext(ctx, "run cancel requested", append(log, "workflowRunID", run.RunID)...)
	return out, nil
}

func (b *Inbox) cancel(ctx context.Context, run workflow.Execution, reason string) error {
	err := b.Temporal.CancelWorkflowWithOptions(ctx, client.CancelWorkflowOptions{WorkflowID: run.ID, RunID: run.RunID, Reason: reason})
	if _, closed := errors.AsType[*serviceerror.NotFound](err); closed {
		return errRunOver
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "cancel run", "run", run.ID, "error", err)
		return errUnavailable
	}
	return nil
}

// whyCanceled is the reason of the first request to cancel runID, if there was one.
// shortcut: it reads the history from the start, which is slow for a long run. Read it backwards if people
// wait for this.
func (b *Inbox) whyCanceled(ctx context.Context, runID string) (reason string, asked bool, err error) {
	d, err := b.Temporal.DescribeWorkflow(ctx, runID, "")
	if err != nil || !d.RawResponse.GetWorkflowExtendedInfo().GetCancelRequested() {
		return "", false, err
	}
	events := b.Temporal.GetWorkflowHistory(ctx, runID, d.WorkflowExecution.RunID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		if err != nil {
			return "", false, err
		}
		if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
			return a.GetCause(), true, nil
		}
	}
	return "", true, nil
}
