package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

func TestEachReconcileIsASpanNamedByKind(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })

	reconcileWorkflow(t, workflow(""))
	wf := waitingWorkflow()
	down := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).WithStatusSubresource(wf).
		WithInterceptorFuncs(interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("api server down")
		}}).Build()
	if _, err := (&WorkflowReconciler{Client: down}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(wf)}); err == nil {
		t.Fatal("a failed read must fail the reconcile")
	}
	trigger := client.ObjectKey{Namespace: "ns", Name: "gone"}
	if _, err := (&WorkflowTriggerReconciler{Client: fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).Build()}).Reconcile(t.Context(), ctrl.Request{NamespacedName: trigger}); err != nil {
		t.Fatal(err)
	}

	type span struct {
		name, namespace, object string
		status                  codes.Code
	}
	want := []span{
		{"Reconcile Workflow", "ns", "wf", codes.Unset},
		{"Reconcile Workflow", wf.Namespace, wf.Name, codes.Error},
		{"Reconcile WorkflowTrigger", "ns", "gone", codes.Unset},
	}
	ended := rec.Ended()
	if len(ended) != len(want) {
		t.Fatalf("spans = %v", ended)
	}
	for i, s := range ended {
		got := span{name: s.Name(), status: s.Status().Code}
		for _, a := range s.Attributes() {
			switch a.Key {
			case "kworkflow.namespace":
				got.namespace = a.Value.AsString()
			case "kworkflow.name":
				got.object = a.Value.AsString()
			}
		}
		if got != want[i] {
			t.Errorf("span %d = %+v, want %+v", i, got, want[i])
		}
	}
}

func TestAPanickingReconcileEndsItsSpanAsAnError(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })
	c := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithInterceptorFuncs(interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		panic("boom")
	}}).Build()

	func() {
		defer func() {
			if got := recover(); got != "boom" {
				t.Errorf("the panic must reach the caller, recovered %v", got)
			}
		}()
		_, _ = (&WorkflowTriggerReconciler{Client: c}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "x"}})
	}()

	ended := rec.Ended()
	if len(ended) != 1 || ended[0].Status().Code != codes.Error || !strings.Contains(ended[0].Status().Description, "boom") {
		t.Fatalf("spans = %v", ended)
	}
}
