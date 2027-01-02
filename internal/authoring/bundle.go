// Package authoring is the MCP server through which agents add workflows to the platform.
// It compiles what an agent writes and lands it under the agent's label, either by applying
// it suspended behind a human approval (direct mode) or by opening a pull request (GitOps
// mode).
package authoring

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/validation"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
)

// AuthoredBy labels every object the server writes with the name of the agent that wrote it.
const AuthoredBy = v1alpha1.AuthoredByLabel

// ApprovalAnnotation on a trigger is the ID of the last apply's approval.
const ApprovalAnnotation = "kworkflow.dev/approval"

const reservedPrefix = "kworkflow.dev/"

// maxYAML bounds one tool call's input.
const maxYAML = 256 << 10

// maxAnnotations bounds an object's own annotations, leaving room under the API server's
// 256 KiB limit for the server's own.
const maxAnnotations = 64 << 10

// Bundle is one watch: a Workflow and the WorkflowTrigger that runs it, sharing a name. Only
// Parse builds one, in the server's namespace, labelled for its agent and compiled, as
// TestParseStampsWhatTheServerDecides shows. Whether the trigger starts suspended is the
// mode's decision.
type Bundle struct {
	Name     string
	Workflow v1alpha1.Workflow
	Trigger  v1alpha1.WorkflowTrigger
	Digest   string
}

var decoder = serializer.NewCodecFactory(v1alpha1.Scheme, serializer.EnableStrict).UniversalDeserializer()

// Parse reads a YAML stream of exactly one Workflow and one WorkflowTrigger with the same
// name, keeps only their names, labels, annotations and specs, stamps the namespace and the
// agent's label, and compiles both, the Workflow against the engine's session idle budget.
// Every error is one the agent can fix by editing its YAML.
func Parse(yaml, agent, namespace string, idleBudget time.Duration) (Bundle, error) {
	if len(yaml) > maxYAML {
		return Bundle{}, fmt.Errorf("yaml is %d bytes, the limit is %d", len(yaml), maxYAML)
	}
	wf, trig, err := decode(yaml)
	if err != nil {
		return Bundle{}, err
	}
	if err := checkName(wf.Name); err != nil {
		return Bundle{}, err
	}
	for _, annotations := range []map[string]string{wf.Annotations, trig.Annotations} {
		size := 0
		for k, v := range annotations {
			if strings.HasPrefix(k, reservedPrefix) {
				return Bundle{}, fmt.Errorf("annotation %q: the platform sets %s annotations; remove it", k, reservedPrefix)
			}
			size += len(k) + len(v)
		}
		if size > maxAnnotations {
			return Bundle{}, fmt.Errorf("annotations total %d bytes, the limit is %d", size, maxAnnotations)
		}
	}
	for _, ns := range []string{wf.Namespace, trig.Namespace} {
		if ns != "" && ns != namespace {
			return Bundle{}, fmt.Errorf("namespace %q: this server writes only to %q", ns, namespace)
		}
	}
	b := Bundle{Name: wf.Name}
	b.Workflow = v1alpha1.Workflow{ObjectMeta: stamp(wf.ObjectMeta, agent, namespace), Spec: *wf.Spec.DeepCopy()}
	b.Trigger = v1alpha1.WorkflowTrigger{ObjectMeta: stamp(trig.ObjectMeta, agent, namespace), Spec: *trig.Spec.DeepCopy()}

	// The compiler runs first because its cost grows with the object, and the schema
	// validator's with the square of its errors.
	def, err := compiler.Compile(&b.Workflow, idleBudget)
	if err != nil {
		return Bundle{}, fmt.Errorf("workflow %q: %w", b.Name, err)
	}
	if _, err := compiler.CompileTrigger(&b.Trigger); err != nil {
		return Bundle{}, fmt.Errorf("trigger %q: %w", b.Name, err)
	}
	if err := compiler.CheckInput(&b.Workflow, b.Trigger.Spec.Input); err != nil {
		return Bundle{}, fmt.Errorf("trigger %q: %w", b.Name, err)
	}
	if err := workflowSchema.validate(&b.Workflow); err != nil {
		return Bundle{}, fmt.Errorf("workflow %q: %w", b.Name, err)
	}
	if err := triggerSchema.validate(&b.Trigger); err != nil {
		return Bundle{}, fmt.Errorf("trigger %q: %w", b.Name, err)
	}
	b.Digest = def.Digest
	return b, nil
}

// decode reads a YAML stream of exactly one Workflow and one WorkflowTrigger that share a
// name.
func decode(yaml string) (*v1alpha1.Workflow, *v1alpha1.WorkflowTrigger, error) {
	var wf *v1alpha1.Workflow
	var trig *v1alpha1.WorkflowTrigger
	reader := utilyaml.NewYAMLReader(bufio.NewReader(strings.NewReader(yaml)))
	for i := 1; ; i++ {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, fmt.Errorf("document %d: %w", i, err)
		}
		if strings.TrimSpace(string(doc)) == "" {
			continue
		}
		obj, _, err := decoder.Decode(doc, nil, nil)
		if err != nil {
			return nil, nil, fmt.Errorf("document %d: %w", i, err)
		}
		switch o := obj.(type) {
		case *v1alpha1.Workflow:
			if wf != nil {
				return nil, nil, errors.New("a bundle holds one Workflow")
			}
			wf = o
		case *v1alpha1.WorkflowTrigger:
			if trig != nil {
				return nil, nil, errors.New("a bundle holds one WorkflowTrigger")
			}
			trig = o
		default:
			return nil, nil, fmt.Errorf("document %d: kind %T is not Workflow or WorkflowTrigger", i, obj)
		}
	}
	if wf == nil || trig == nil {
		return nil, nil, errors.New("a bundle is one Workflow and one WorkflowTrigger")
	}
	if wf.Name == "" || wf.Name != trig.Name || trig.Spec.WorkflowRef.Name != wf.Name {
		return nil, nil, errors.New("the Workflow, the WorkflowTrigger and its workflowRef must share one name")
	}
	return wf, trig, nil
}

// checkName refuses a name that can't be a Kubernetes object's. GitOps mode builds a path
// and a branch from it, so this is also what keeps a name inside the directory
// (TestGitOpsMode and TestParseToolRefuses).
func checkName(name string) error {
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return fmt.Errorf("name %q: %s", name, strings.Join(errs, "; "))
	}
	return nil
}

// stamp keeps what an agent may set on an object and adds what the server decides.
func stamp(m metav1.ObjectMeta, agent, namespace string) metav1.ObjectMeta {
	labels := maps.Clone(m.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[AuthoredBy] = agent
	return metav1.ObjectMeta{Name: m.Name, Namespace: namespace, Labels: labels, Annotations: m.Annotations}
}
