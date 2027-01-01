package compiler

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const skillDir = "../../skills/kworkflow"

// fenceRE matches a yaml code block. The info string "yaml invalid" marks a counterexample,
// which must fail with the text of its "# error: " comment.
var fenceRE = regexp.MustCompile("(?ms)^```yaml( invalid)?\n(.*?)^```")

var errorRE = regexp.MustCompile(`(?m)^# error: (.*)$`)

type skillBlock struct {
	where   string
	yaml    string
	wantErr string
}

func skillBlocks(t *testing.T) []skillBlock {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(skillDir, "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	refs, err := filepath.Glob(filepath.Join(skillDir, "references", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	var blocks []skillBlock
	for _, file := range append(files, refs...) {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range fenceRE.FindAllSubmatchIndex(src, -1) {
			b := skillBlock{
				where: fmt.Sprintf("%s:%d", filepath.Base(file), bytes.Count(src[:m[0]], []byte("\n"))+1),
				yaml:  string(src[m[4]:m[5]]),
			}
			if m[2] >= 0 {
				e := errorRE.FindStringSubmatch(b.yaml)
				if e == nil {
					t.Fatalf("%s: an invalid block needs a '# error: ' comment", b.where)
				}
				b.wantErr = e[1]
			}
			blocks = append(blocks, b)
		}
	}
	if len(blocks) == 0 {
		t.Fatal("no yaml blocks in the skill")
	}
	return blocks
}

// check strict-decodes each document, so a field the API doesn't have fails, and compiles
// the Workflows and WorkflowTriggers. It returns the documents for an API server check.
func check(block string) ([]*unstructured.Unstructured, error) {
	r := utilyaml.NewYAMLReader(bufio.NewReader(strings.NewReader(block)))
	var objs []*unstructured.Unstructured
	for {
		raw, err := r.Read()
		if errors.Is(err, io.EOF) {
			return objs, nil
		}
		if err != nil {
			return nil, err
		}
		u := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(raw, &u.Object); err != nil {
			return nil, err
		}
		if u.Object == nil {
			continue
		}
		if u.GetAPIVersion() != v1alpha1.GroupVersion.String() {
			return nil, fmt.Errorf("apiVersion %q is not %s", u.GetAPIVersion(), v1alpha1.GroupVersion)
		}
		objs = append(objs, u)
		switch u.GetKind() {
		case "Workflow":
			var wf v1alpha1.Workflow
			if err := yaml.UnmarshalStrict(raw, &wf); err != nil {
				return nil, err
			}
			if _, err := Compile(&wf, 0); err != nil {
				return nil, err
			}
		case "WorkflowTrigger":
			var tr v1alpha1.WorkflowTrigger
			if err := yaml.UnmarshalStrict(raw, &tr); err != nil {
				return nil, err
			}
			if _, err := CompileTrigger(&tr); err != nil {
				return nil, err
			}
		case "EventSource":
			if err := yaml.UnmarshalStrict(raw, &v1alpha1.EventSource{}); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("kind %q is not a kworkflow.dev kind", u.GetKind())
		}
	}
}

// TestSkillExamples checks every YAML block in the authoring skill: valid blocks decode,
// compile and pass the API server's validation, and counterexamples fail as they claim.
// Without KUBEBUILDER_ASSETS the API server check is skipped.
func TestSkillExamples(t *testing.T) {
	api := skillAPIServer(t)
	if api == nil {
		t.Log("no KUBEBUILDER_ASSETS: blocks skip the CRDs' patterns, required fields and one-of rules")
	}
	for _, b := range skillBlocks(t) {
		t.Run(b.where, func(t *testing.T) {
			objs, err := check(b.yaml)
			if err == nil && api != nil {
				for _, u := range objs {
					u.SetNamespace("default")
					if err = api.Create(t.Context(), u, client.DryRunAll); err != nil {
						break
					}
				}
			}
			switch {
			case b.wantErr == "" && err != nil:
				t.Fatal(err)
			case b.wantErr != "" && err == nil && api == nil:
				t.Skip("the counterexample needs the API server to fail")
			case b.wantErr != "" && (err == nil || !strings.Contains(err.Error(), b.wantErr)):
				t.Fatalf("err = %v, want one containing %q", err, b.wantErr)
			}
		})
	}
}

func skillAPIServer(t *testing.T) client.Client {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		return nil
	}
	cfg := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{"../../deploy/crds"}, ErrorIfCRDPathMissing: true}).Config
	c, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// fieldRowRE matches a schema reference row, | `path` | type | rules | meaning |, capturing
// its path and rules.
var fieldRowRE = regexp.MustCompile("(?m)^\\| `([^`]+)` \\|[^|]*\\|([^|]*)\\|")

// innerStepRE matches the path to a step inside a parallel or forEach. Inner steps have the
// fields of a top-level step, so the reference documents them once, under spec.steps[].
var innerStepRE = regexp.MustCompile(`\.(forEach|parallel\.branches\[\])\.steps\[\]`)

// stageStepRE matches the path to a step field of a stage. A stage has the fields of a
// step but its name, so the reference documents them once, under spec.steps[].
var stageStepRE = regexp.MustCompile(`^spec\.stages\.<name>\.(description|if|timeout|retry|agent|approval|waitEvent|workflow|parallel|forEach)\b`)

// TestSkillReferenceCoversEveryField fails when a CRD field is missing from the skill's
// schema reference, or when the reference calls a field Required and the CRD doesn't, or the
// other way round, so a field can't ship or change without its authoring guidance.
func TestSkillReferenceCoversEveryField(t *testing.T) {
	ref, err := os.ReadFile(filepath.Join(skillDir, "references", "schema.md"))
	if err != nil {
		t.Fatal(err)
	}
	// Rows are keyed by the kind whose "## Kind" section holds them, so the same path in two kinds
	// can't hide a missing one.
	ruleCells := map[string]string{}
	var kind string
	for line := range strings.Lines(string(ref)) {
		if heading, ok := strings.CutPrefix(line, "## "); ok {
			kind = strings.TrimSpace(heading)
		}
		if m := fieldRowRE.FindStringSubmatch(line); m != nil {
			ruleCells[kind+" "+m[1]] = strings.TrimSpace(m[2])
		}
	}
	crds, err := filepath.Glob("../../deploy/crds/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var missing, wrong []string
	for _, file := range crds {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var crd apiextensionsv1.CustomResourceDefinition
		if err := yaml.Unmarshal(raw, &crd); err != nil {
			t.Fatal(err)
		}
		spec := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
		for _, f := range fieldPaths("spec", spec) {
			path := innerStepRE.ReplaceAllString(stageStepRE.ReplaceAllString(f.path, "spec.steps[].$1"), "")
			rules, ok := ruleCells[crd.Spec.Names.Kind+" "+path]
			if !ok {
				missing = append(missing, crd.Spec.Names.Kind+" "+path)
				continue
			}
			if strings.HasPrefix(rules, "Required") != f.required {
				wrong = append(wrong, fmt.Sprintf("%s %s: CRD required %t, reference says %q", crd.Spec.Names.Kind, path, f.required, rules))
			}
		}
	}
	if len(missing) > 0 {
		t.Errorf("references/schema.md does not name these fields:\n%s", strings.Join(missing, "\n"))
	}
	if len(wrong) > 0 {
		t.Errorf("references/schema.md disagrees with the CRDs on what is required:\n%s", strings.Join(wrong, "\n"))
	}
}

// field is a CRD property's dotted path and whether its parent requires it.
type field struct {
	path     string
	required bool
}

// fieldPaths lists every property under s as a dotted path, with [] for list items and
// <name> for map values.
func fieldPaths(prefix string, s apiextensionsv1.JSONSchemaProps) []field {
	var out []field
	for _, name := range slices.Sorted(maps.Keys(s.Properties)) {
		p := s.Properties[name]
		path := prefix + "." + name
		out = append(out, field{path, slices.Contains(s.Required, name)})
		switch {
		case p.Items != nil && p.Items.Schema != nil:
			out = append(out, fieldPaths(path+"[]", *p.Items.Schema)...)
		case p.AdditionalProperties != nil && p.AdditionalProperties.Schema != nil:
			out = append(out, fieldPaths(path+".<name>", *p.AdditionalProperties.Schema)...)
		default:
			out = append(out, fieldPaths(path, p)...)
		}
	}
	return out
}
