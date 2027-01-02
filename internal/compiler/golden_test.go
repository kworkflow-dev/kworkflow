package compiler

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

// exampleDigests pins the compiled shape of each example Workflow. A change here means
// every run would see a new revision, so it must be deliberate.
var exampleDigests = map[string]string{
	"agent-authoring/jira-dashboard-watch.yaml": "sha256:ae588134ad0571091b9c5f8efea46ef02be5b6a66c99b0917dd972603ef02fdc",
	"agentevals-regression/workflow.yaml":       "sha256:376067698d71a74b2f214d193a8e60cdaace0d88adac4b4fc1aae72e4c5f1e47",
	"alert-remediation/workflow.yaml":           "sha256:7a00ef79f069bc430d79cd876bfebd0995991210b60003daafa50a998a572f88",
	"cluster-digest/workflow.yaml":              "sha256:549df93cca46a68e2607de47158768c8c1ab336b8666900fcc3ac774793b93d6",
	"cost-review/workflow.yaml":                 "sha256:4fe3b732efdfeabdbc8a6acb7ad72e064d2bbbffecaec8ba4ed2fce3dbcaabd0",
	"ops-triage/workflow.yaml":                  "sha256:3b34c74b4bc71f251b84a9dfd372b933b4d2738c30282a6c93e9c8045f43a5e0",
	"order-approval/workflow.yaml":              "sha256:9f48adf79c899e699bbaf39db81f7def55219eeee2c2b0e47c0510727a7b3999",
	"pr-review/ci.yaml":                         "sha256:5f570b5b00d855337ae4b0eaf04161c55a50f315ddb89f379882aaaedcb62010",
	"pr-review/workflow.yaml":                   "sha256:8985faa25e4623fb0216a20ee8d2d5d766849bdc3e89bbd905479685016a73f0",
	"pull-request-feedback/workflow.yaml":       "sha256:6bb06b2257c81bd566be7af15e1b05e9c70bfd82793fa0ed1956b1512befb2f3",
	"review-loop/workflow.yaml":                 "sha256:6ebb2bfd451f1e56fa65f71622edf7ec2a27a6943856974e110090a46699b084",
	"review-panel/workflow.yaml":                "sha256:8df783421c33ae06bff6a3f56a59d72b2d9e4198aca2b9ca4a8692b887d8992e",
	"refactor/change-repo.yaml":                 "sha256:aaa5180dad60fb926b357425ffb3ccbab6181de9c3755ed81f20f561d8585ebb",
	"refactor/refactor-wave.yaml":               "sha256:47d8882f23c5202f182ba2ced58a73fc568dd80dadb56b5ccc399ffb90e4c4ee",
	"refactor/refactor.yaml":                    "sha256:0096e7b8b0bff2bf7ca57664bc11dd674d951cbedd0a9083f4cf9dee342c0eec",
	"release-review/workflow.yaml":              "sha256:eb0f66e65e485741d81f7c65792ebcf0fb9f156baeb74bea6de1463aacba3c3c",
	"web-research/workflow.yaml":                "sha256:131e5e4b7395638515aab5046438957388b2c9c2c916885a596341e3be6fa8fb",
}

func TestExamplesCompileToKnownDigests(t *testing.T) {
	files, err := filepath.Glob("../../examples/*/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, file := range files {
		for _, doc := range documents(t, file) {
			if doc.kind != "Workflow" {
				continue
			}
			found++
			def, err := Compile(decode[v1alpha1.Workflow](t, file, doc.raw), 0)
			if err != nil {
				t.Fatal(err)
			}
			if want := exampleDigests[strings.TrimPrefix(file, "../../examples/")]; def.Digest != want {
				t.Errorf("%s: digest = %s, want %s", file, def.Digest, want)
			}
		}
	}
	if found != len(exampleDigests) {
		t.Errorf("found %d example Workflows, want %d", found, len(exampleDigests))
	}
}

// TestExamplesCompile compiles every Workflow and WorkflowTrigger under examples/, and the
// chart's quickstart demo, so a compiler or API change can't leave one behind.
func TestExamplesCompile(t *testing.T) {
	files, err := filepath.Glob("../../examples/*/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, "../../charts/kworkflow/files/quickstart-workflow.yaml")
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
