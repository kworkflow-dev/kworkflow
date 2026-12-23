package controller

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	ctrl "sigs.k8s.io/controller-runtime"
)

// startReconcile starts the span of one reconcile of kind. Defer the returned func with the
// reconcile's named error. It ends the span as an error when the reconcile fails or panics,
// and passes a panic on.
func startReconcile(ctx context.Context, kind string, req ctrl.Request) (context.Context, func(*error)) {
	ctx, span := otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/controller").Start(ctx, "Reconcile "+kind,
		trace.WithAttributes(attribute.String("kworkflow.namespace", req.Namespace), attribute.String("kworkflow.name", req.Name)))
	return ctx, func(err *error) {
		defer span.End()
		if p := recover(); p != nil {
			span.SetStatus(codes.Error, fmt.Sprint("panic: ", p))
			panic(p)
		}
		if *err != nil {
			span.SetStatus(codes.Error, (*err).Error())
		}
	}
}
