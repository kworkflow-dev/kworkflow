package compiler

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
)

// exampleDigest pins the compiled shape of examples/pr-review/workflow.yaml. A change
// here means every run would see a new revision, so it must be deliberate.
const exampleDigest = "sha256:8985faa25e4623fb0216a20ee8d2d5d766849bdc3e89bbd905479685016a73f0"

func TestExampleCompilesToAKnownDigest(t *testing.T) {
	const file = "../../examples/pr-review/workflow.yaml"
	found := false
	for _, doc := range documents(t, file) {
		if doc.kind != "Workflow" {
			continue
		}
		found = true
		def, err := Compile(decode[v1alpha1.Workflow](t, file, doc.raw), 0)
		if err != nil {
			t.Fatal(err)
		}
		if def.Digest != exampleDigest {
			t.Errorf("digest = %s, want %s", def.Digest, exampleDigest)
		}
	}
	if !found {
		t.Fatal("no Workflow in the example")
	}
}

// TestExamplesCompile compiles every Workflow and WorkflowTrigger under examples/, so a
// compiler or API change can't leave an example behind.
func TestExamplesCompile(t *testing.T) {
	files, err := filepath.Glob("../../examples/*/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	compiled := 0
	for _, file := range files {
		for _, doc := range documents(t, file) {
			switch doc.kind {
			case "Workflow":
				_, err = Compile(decode[v1alpha1.Workflow](t, file, doc.raw), 0)
			case "WorkflowTrigger":
				_, err = CompileTrigger(decode[v1alpha1.WorkflowTrigger](t, file, doc.raw))
			default:
				continue
			}
			if err != nil {
				t.Errorf("%s: %v", file, err)
			}
			compiled++
		}
	}
	if compiled == 0 {
		t.Fatal("no Workflow or WorkflowTrigger under examples/")
	}
}

type document struct {
	kind string
	raw  []byte
}

// documents splits a multi-document YAML file and reads each document's kind.
func documents(t *testing.T, file string) []document {
	t.Helper()
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := yaml.NewYAMLReader(bufio.NewReader(f))
	var docs []document
	for {
		raw, err := r.Read()
		if errors.Is(err, io.EOF) {
			return docs
		}
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		meta := decode[metav1.TypeMeta](t, file, raw)
		docs = append(docs, document{kind: meta.Kind, raw: raw})
	}
}

func decode[T any](t *testing.T, file string, raw []byte) *T {
	t.Helper()
	var v T
	if err := yaml.Unmarshal(raw, &v); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	return &v
}
