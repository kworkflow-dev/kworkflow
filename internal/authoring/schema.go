package authoring

import (
	"context"
	"fmt"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	structurallisttype "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/listtype"
	schemaobjectmeta "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/objectmeta"
	structuralpruning "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"k8s.io/apiserver/pkg/storage/names"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/deploy/crds"
)

// crdSchema checks an object against its CRD as the API server would. GitOps mode has no
// cluster to dry-run against, and a file the API server refuses stops Flux from applying
// anything else in the directory.
type crdSchema struct {
	gvk        schema.GroupVersionKind
	schema     apiservervalidation.SchemaValidator
	structural *structuralschema.Structural
	rules      *cel.Validator
}

var schemas = []crdSchema{
	mustSchema("kworkflow.dev_workflows.yaml"),
	mustSchema("kworkflow.dev_workflowtriggers.yaml"),
	mustSchema("kworkflow.dev_eventsources.yaml"),
}

var workflowSchema, triggerSchema = schemas[0], schemas[1]

// Decode runs on u, a Workflow, WorkflowTrigger or EventSource as a create request carries
// it, what the API server does before it validates it: refuse unknown fields, drop the
// nulls the schema doesn't allow, apply the defaults, pick a name for a generateName, and
// drop the status and managed fields. TestCompileAgreesWithTheAPIServer checks this
// against a real API server.
func Decode(u *unstructured.Unstructured) error {
	s, err := schemaFor(u.GroupVersionKind())
	if err != nil {
		return err
	}
	// The steps of unstructuredSchemaCoercer.apply in the apiextensions-apiserver.
	meta, found, unknown, err := schemaobjectmeta.GetObjectMetaWithOptions(u.Object, schemaobjectmeta.ObjectMetaOptions{ReturnUnknownFieldPaths: true})
	if err != nil {
		return err
	}
	unknown = append(unknown, structuralpruning.PruneWithOptions(u.Object, s.structural, true, structuralschema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true})...)
	defaulting.PruneNonNullableNullsWithoutDefaults(u.Object, s.structural)
	fieldErr, paths := schemaobjectmeta.CoerceWithOptions(nil, u.Object, s.structural, false, schemaobjectmeta.CoerceOptions{ReturnUnknownFieldPaths: true})
	if fieldErr != nil {
		return fieldErr
	}
	unknown = append(unknown, paths...)
	u.SetGroupVersionKind(s.gvk)
	if found {
		if err := schemaobjectmeta.SetObjectMeta(u.Object, meta); err != nil {
			return err
		}
	}
	if len(unknown) > 0 {
		errs := make([]error, len(unknown))
		for i, path := range unknown {
			errs[i] = fmt.Errorf("unknown field %q", path)
		}
		return runtime.NewStrictDecodingError(errs)
	}
	defaulting.Default(u.Object, s.structural)

	// Store.create in the apiserver, then customResourceStrategy.PrepareForCreate. The field
	// manager replaces the managed fields.
	if u.GetName() == "" && u.GetGenerateName() != "" {
		u.SetName(names.SimpleNameGenerator.GenerateName(u.GetGenerateName()))
	}
	delete(u.Object, "status")
	u.SetGeneration(1)
	u.SetManagedFields(nil)
	return nil
}

// maxStored is etcd's default request limit, which a real create hits and a dry run
// doesn't.
// shortcut: etcd also stores managedFields and the client's annotations, so an object a
// little under maxStored can still fail. Count them when a chart gets that close.
const maxStored = 3 << 19

// Admit runs on u, as Decode leaves it, the API server's validation of a create:
// customResourceStrategy.Validate in the apiextensions-apiserver and the size etcd allows.
// TestCompileAgreesWithTheAPIServer checks this against a real API server.
func Admit(u *unstructured.Unstructured) error {
	s, err := schemaFor(u.GroupVersionKind())
	if err != nil {
		return err
	}
	if err := refusal(s.validateMap(u)); err != nil {
		return err
	}
	stored, err := json.Marshal(u.Object)
	if err != nil {
		return err
	}
	if len(stored) > maxStored {
		return fmt.Errorf("the object is %d bytes as JSON, and etcd stores at most %d", len(stored), maxStored)
	}
	return nil
}

func schemaFor(gvk schema.GroupVersionKind) (crdSchema, error) {
	for _, s := range schemas {
		if s.gvk == gvk {
			return s, nil
		}
	}
	return crdSchema{}, fmt.Errorf("no kworkflow.dev CRD serves %s %s", gvk.GroupVersion(), gvk.Kind)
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
	gvk := schema.GroupVersionKind{Group: crd.Spec.Group, Version: crd.Spec.Versions[0].Name, Kind: crd.Spec.Names.Kind}
	return crdSchema{gvk: gvk, schema: validator, structural: structural, rules: cel.NewValidator(structural, true, celconfig.PerCallLimit)}
}

// validate checks a Workflow or WorkflowTrigger as the API server checks a create.
func (s crdSchema) validate(obj runtime.Object) error {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: m}
	u.SetGroupVersionKind(s.gvk)
	// A file in a GitOps repository may leave the namespace to whoever applies it.
	if u.GetNamespace() == "" {
		u.SetNamespace("default")
	}
	if err := Decode(u); err != nil {
		return err
	}
	return Admit(u)
}

// validateMap runs the checks of customResourceStrategy.Validate in the
// apiextensions-apiserver. That skips the validation rules after some errors, and this after
// any, because the object is refused either way.
func (s crdSchema) validateMap(u *unstructured.Unstructured) field.ErrorList {
	errs := apimachineryvalidation.ValidateObjectMetaAccessor(u, true, apimachineryvalidation.NameIsDNSSubdomain, field.NewPath("metadata"))
	errs = append(errs, apiservervalidation.ValidateCustomResource(nil, u.Object, s.schema)...)
	errs = append(errs, schemaobjectmeta.Validate(context.Background(), nil, u.Object, s.structural, false)...)
	errs = append(errs, structurallisttype.ValidateListSetsAndMaps(nil, s.structural, u.Object)...)
	if len(errs) > 0 {
		return errs
	}
	errs, _ = s.rules.Validate(context.Background(), nil, s.structural, u.Object, nil, celconfig.RuntimeCELCostBudget)
	return errs
}
