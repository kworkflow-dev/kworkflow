package authoring

import (
	"context"
	"fmt"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/runtime"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/deploy/crds"
)

// crdSchema checks an object against its CRD's schema and validation rules, as the API
// server would. GitOps mode has no cluster to dry-run against, and a file the API server
// refuses stops Flux from applying anything else in the directory.
type crdSchema struct {
	schema     apiservervalidation.SchemaValidator
	structural *structuralschema.Structural
	rules      *cel.Validator
}

var (
	workflowSchema = mustSchema("kworkflow.dev_workflows.yaml")
	triggerSchema  = mustSchema("kworkflow.dev_workflowtriggers.yaml")
	sourceSchema   = mustSchema("kworkflow.dev_eventsources.yaml")
)

// ValidateSchema checks a Workflow, WorkflowTrigger or EventSource against its CRD.
func ValidateSchema(obj runtime.Object) error {
	switch obj.(type) {
	case *v1alpha1.Workflow:
		return workflowSchema.validate(obj)
	case *v1alpha1.WorkflowTrigger:
		return triggerSchema.validate(obj)
	case *v1alpha1.EventSource:
		return sourceSchema.validate(obj)
	}
	return fmt.Errorf("%T has no kworkflow.dev CRD", obj)
}

func mustSchema(file string) crdSchema {
	raw, err := crds.FS.ReadFile(file)
	if err != nil {
		panic(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		panic(err)
	}
	var props apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(crd.Spec.Versions[0].Schema.OpenAPIV3Schema, &props, nil); err != nil {
		panic(err)
	}
	validator, _, err := apiservervalidation.NewSchemaValidator(&props)
	if err != nil {
		panic(err)
	}
	structural, err := structuralschema.NewStructural(&props)
	if err != nil {
		panic(err)
	}
	return crdSchema{schema: validator, structural: structural, rules: cel.NewValidator(structural, true, celconfig.PerCallLimit)}
}

func (s crdSchema) validate(obj runtime.Object) error {
	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	errs := apiservervalidation.ValidateCustomResource(nil, u, s.schema)
	ruleErrs, _ := s.rules.Validate(context.Background(), nil, s.structural, u, nil, celconfig.RuntimeCELCostBudget)
	errs = append(errs, ruleErrs...)
	if len(errs) > 0 {
		return fmt.Errorf("the API server would refuse it: %w", errs.ToAggregate())
	}
	return nil
}
