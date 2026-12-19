package authoring

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
)

func TestTheGateChecksTheAgentOfAStage(t *testing.T) {
	var objects []client.Object
	for _, doc := range []string{`
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: ns}
spec: {description: GitHub, url: "https://mcp.example.com/mcp", tokenPassthrough: true}
`, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: assistant, namespace: ns}
spec:
  template:
    inline:
      tools:
        - mcp:
            server: {kind: RemoteMCPServer, name: github}
`} {
		u := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(doc), &u.Object); err != nil {
			t.Fatal(err)
		}
		objects = append(objects, u)
	}
	wf := &v1alpha1.Workflow{}
	wf.Namespace = "ns"
	wf.Spec.Start, wf.Spec.Stages = "a", map[string]v1alpha1.Stage{"a": {
		LeafBody: v1alpha1.LeafBody{Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "assistant"}, Message: "m"}},
		Next:     []v1alpha1.Transition{{To: "end"}},
	}}
	err := checkAgents(t.Context(), fake.NewClientBuilder().WithObjects(objects...).Build(), wf)
	if err == nil || !strings.Contains(err.Error(), "stage a: agent assistant would forward our kagent token") {
		t.Errorf("err = %v, want the stage's agent refused", err)
	}
}
