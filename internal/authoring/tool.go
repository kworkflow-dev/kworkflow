package authoring

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

// toolGVK is kagent's RemoteMCPServer, the one kind of tool an agent may declare.
var toolGVK = schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "RemoteMCPServer"}

// Tool is a RemoteMCPServer an agent declares. Only ParseTool builds one, in the server's
// namespace, labelled for its agent, and reaching an allowed host, as
// TestParseToolStampsTheAgentAndNamespace and TestParseToolRefuses show.
type Tool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Spec              ToolSpec `json:"spec"`
}

// ToolSpec is the part of kagent's RemoteMCPServerSpec an agent may set. ParseTool decodes
// strictly, so the fields left out are refused rather than dropped: headersFrom could read a
// Secret, send a credential the agent chose, or override Host to reach another backend;
// tokenPassthrough and actorJwt would hand the server a caller's token; allowedNamespaces
// would share it beyond the namespace; and tls only turns verification off.
type ToolSpec struct {
	Description      string           `json:"description"`
	Protocol         string           `json:"protocol,omitempty"`
	URL              string           `json:"url"`
	Timeout          *metav1.Duration `json:"timeout,omitempty"`
	SseReadTimeout   *metav1.Duration `json:"sseReadTimeout,omitempty"`
	TerminateOnClose *bool            `json:"terminateOnClose,omitempty"`
}

// ParseTool reads one RemoteMCPServer, refuses any field ToolSpec leaves out and any URL
// that is not http or https on one of hosts, and stamps the namespace and the agent's label.
// Every error is one the agent can fix by editing its YAML.
func ParseTool(doc, agent, namespace string, hosts []string) (Tool, error) {
	if len(doc) > maxYAML {
		return Tool{}, fmt.Errorf("yaml is %d bytes, the limit is %d", len(doc), maxYAML)
	}
	var raw []byte
	docs := utilyaml.NewYAMLReader(bufio.NewReader(strings.NewReader(doc)))
	for {
		d, err := docs.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return Tool{}, err
		}
		if strings.TrimSpace(string(d)) == "" {
			continue
		}
		if raw != nil {
			return Tool{}, errors.New("give one RemoteMCPServer per call")
		}
		raw = d
	}
	var t Tool
	if err := yaml.UnmarshalStrict(raw, &t); err != nil {
		return Tool{}, fmt.Errorf("%w: an authored RemoteMCPServer sets only description, protocol, url, timeout, sseReadTimeout and terminateOnClose", err)
	}
	if t.GroupVersionKind() != toolGVK {
		return Tool{}, fmt.Errorf("kind %s %s is not %s %s", t.APIVersion, t.Kind, toolGVK.GroupVersion(), toolGVK.Kind)
	}
	if err := checkName(t.Name); err != nil {
		return Tool{}, err
	}
	if t.Namespace != "" && t.Namespace != namespace {
		return Tool{}, fmt.Errorf("namespace %q: this server writes only to %q", t.Namespace, namespace)
	}
	// The API server's url() parses with ParseRequestURI, so the admission policy reads the
	// same host. The prefix check, which the policy repeats, refuses userinfo, a credential
	// the agent chose.
	u, err := url.ParseRequestURI(t.Spec.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || !strings.HasPrefix(t.Spec.URL, u.Scheme+"://"+u.Host) || !slices.Contains(hosts, u.Hostname()) {
		return Tool{}, fmt.Errorf("url %q: an authored RemoteMCPServer may reach only http or https on these hosts, without userinfo: %s", t.Spec.URL, strings.Join(hosts, ", "))
	}
	t.ObjectMeta = metav1.ObjectMeta{Name: t.Name, Namespace: namespace, Labels: map[string]string{AuthoredBy: agent}}
	return t, nil
}

// object is t as the API server and a GitOps file take it.
func (t *Tool) object() (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(t)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: content}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	return u, nil
}

// shown is what an approver sees: where the tool points and what it says it is.
func (t *Tool) shown() map[string]any {
	return map[string]any{"url": t.Spec.URL, "description": t.Spec.Description}
}
