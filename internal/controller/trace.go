package controller

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	ctrl "sigs.k8s.io/controller-runtime"
)

// startReconcile starts the span of one reconcile of kind. The returned func ends it with
// the reconcile's error.
func startReconcile(ctx context.Context, kind string, req ctrl.Request) (context.Context, func(error)) {
	ctx, span := otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/controller").Start(ctx, "Reconcile "+kind,
		trace.WithAttributes(attribute.String("kworkflow.namespace", req.Namespace), attribute.String("kworkflow.name", req.Name)))
	return ctx, func(err error) {
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}
