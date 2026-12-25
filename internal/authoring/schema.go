package authoring

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"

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
	props      *apiextensions.JSONSchemaProps
	schema     apiservervalidation.SchemaValidator
	items      map[*apiextensions.JSONSchemaProps]apiservervalidation.SchemaValidator
	structural *structuralschema.Structural
	rules      *cel.Validator
}

var schemas = []crdSchema{
	mustSchema("kworkflow.dev_workflows.yaml"),
	mustSchema("kworkflow.dev_workflowtriggers.yaml"),
	mustSchema("kworkflow.dev_eventsources.yaml"),
}

var workflowSchema, triggerSchema = schemas[0], schemas[1]

var innerReport = regexp.MustCompile(`[.]steps\[\d+][.]report$`)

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
			if innerReport.MatchString(path) {
				errs[i] = fmt.Errorf("%w: a report goes on a stage or a top-level step, such as the parallel or the forEach around this one", errs[i])
			}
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
		return fmt.Errorf("the API server would refuse it: %w, and more", errs[:maxErrors].ToAggregate())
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
	items := map[*apiextensions.JSONSchemaProps]apiservervalidation.SchemaValidator{}
	itemValidators(&props, items)
	structural, err := structuralschema.NewStructural(&props)
	if err != nil {
		panic(err)
	}
	gvk := schema.GroupVersionKind{Group: crd.Spec.Group, Version: crd.Spec.Versions[0].Name, Kind: crd.Spec.Names.Kind}
	return crdSchema{gvk: gvk, props: &props, schema: validator, items: items, structural: structural, rules: cel.NewValidator(structural, true, celconfig.PerCallLimit)}
}

// itemValidators builds a validator for the schema of each list's items and each map's
// values under p.
func itemValidators(p *apiextensions.JSONSchemaProps, out map[*apiextensions.JSONSchemaProps]apiservervalidation.SchemaValidator) {
	for _, sub := range p.Properties {
		itemValidators(&sub, out)
	}
	for _, item := range []*apiextensions.JSONSchemaProps{itemSchema(p), valueSchema(p)} {
		if item == nil {
			continue
		}
		v, _, err := apiservervalidation.NewSchemaValidator(item)
		if err != nil {
			panic(err)
		}
		out[item] = v
		itemValidators(item, out)
	}
}

func itemSchema(p *apiextensions.JSONSchemaProps) *apiextensions.JSONSchemaProps {
	if p.Items == nil {
		return nil
	}
	return p.Items.Schema
}

func valueSchema(p *apiextensions.JSONSchemaProps) *apiextensions.JSONSchemaProps {
	if p.AdditionalProperties == nil {
		return nil
	}
	return p.AdditionalProperties.Schema
}

// itemErrors validates each list item and map value in v on its own, deepest first, and
// stops after maxErrors. The schema validator's cost grows with the square of the errors it
// holds at once, so validateMap runs it on the whole object only when the items are valid.
// TestAdmitIsLinear times it.
func (s crdSchema) itemErrors(path *field.Path, v any, p *apiextensions.JSONSchemaProps, errs field.ErrorList) field.ErrorList {
	check := func(path *field.Path, v any, item *apiextensions.JSONSchemaProps) {
		n := len(errs)
		errs = s.itemErrors(path, v, item, errs)
		if len(errs) == n {
			errs = append(errs, apiservervalidation.ValidateCustomResource(path, v, s.items[item])...)
		}
	}
	switch v := v.(type) {
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(v)) {
			if sub, ok := p.Properties[k]; ok {
				errs = s.itemErrors(path.Child(k), v[k], &sub, errs)
			} else if item := valueSchema(p); item != nil {
				check(path.Key(k), v[k], item)
			}
			if len(errs) > maxErrors {
				break
			}
		}
	case []any:
		if item := itemSchema(p); item != nil {
			for i, x := range v {
				check(path.Index(i), x, item)
				if len(errs) > maxErrors {
					break
				}
			}
		}
	}
	return errs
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
	if items := s.itemErrors(nil, u.Object, s.props, nil); len(items) > 0 {
		return append(errs, items...)
	}
	errs = append(errs, apiservervalidation.ValidateCustomResource(nil, u.Object, s.schema)...)
	errs = append(errs, schemaobjectmeta.Validate(context.Background(), nil, u.Object, s.structural, false)...)
	errs = append(errs, structurallisttype.ValidateListSetsAndMaps(nil, s.structural, u.Object)...)
	if len(errs) > 0 {
		return errs
	}
	errs, _ = s.rules.Validate(context.Background(), nil, s.structural, u.Object, nil, celconfig.RuntimeCELCostBudget)
	return errs
}
