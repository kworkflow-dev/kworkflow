package authoring

import (
	"context"
	"fmt"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"k8s.io/apiserver/pkg/storage/names"
	"sigs.k8s.io/yaml"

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

// Default drops the nulls the CRD schema doesn't allow from a Workflow, WorkflowTrigger or
// EventSource and applies its defaults, as the API server does before it validates u.
// TestCompileAgreesWithTheAPIServer checks this against a real API server.
func Default(u *unstructured.Unstructured) error {
	s, err := schemaFor(u)
	if err != nil {
		return err
	}
	defaulting.PruneNonNullableNullsWithoutDefaults(u.Object, s.structural)
	defaulting.Default(u.Object, s.structural)
	return nil
}

// Admit checks u's metadata, schema and validation rules as the API server does when it
// creates u. TestCompileAgreesWithTheAPIServer checks this against a real API server.
func Admit(u *unstructured.Unstructured) error {
	s, err := schemaFor(u)
	if err != nil {
		return err
	}
	// The API server sets these when it creates an object, whatever the request holds, as
	// TestCompileAgreesWithTheAPIServer checks.
	u = u.DeepCopy()
	u.SetManagedFields(nil)
	u.SetGeneration(1)
	if u.GetName() == "" && u.GetGenerateName() != "" {
		u.SetName(names.SimpleNameGenerator.GenerateName(u.GetGenerateName()))
	}
	errs := apimachineryvalidation.ValidateObjectMetaAccessor(u, true, apimachineryvalidation.NameIsDNSSubdomain, field.NewPath("metadata"))
	return refusal(append(errs, s.validateMap(u.Object)...))
}

func schemaFor(u *unstructured.Unstructured) (crdSchema, error) {
	switch u.GetKind() {
	case "Workflow":
		return workflowSchema, nil
	case "WorkflowTrigger":
		return triggerSchema, nil
	case "EventSource":
		return sourceSchema, nil
	}
	return crdSchema{}, fmt.Errorf("%s has no kworkflow.dev CRD", u.GetKind())
}

// maxErrors bounds the errors refusal reports, because joining them costs the square of
// their number.
const maxErrors = 20

func refusal(errs field.ErrorList) error {
	switch {
	case len(errs) > maxErrors:
		return fmt.Errorf("the API server would refuse it: %w, and %d more", errs[:maxErrors].ToAggregate(), len(errs)-maxErrors)
	case len(errs) > 0:
		return fmt.Errorf("the API server would refuse it: %w", errs.ToAggregate())
	}
	return nil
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
	return refusal(s.validateMap(u))
}

func (s crdSchema) validateMap(u map[string]any) field.ErrorList {
	errs := apiservervalidation.ValidateCustomResource(nil, u, s.schema)
	ruleErrs, _ := s.rules.Validate(context.Background(), nil, s.structural, u, nil, celconfig.RuntimeCELCostBudget)
	return append(errs, ruleErrs...)
}
