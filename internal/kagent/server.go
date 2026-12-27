package kagent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ServerSpec is a RemoteMCPServer's spec as kagent v1.1.0 defines it. Some fields are here only so that
// ReadServer knows them.
type ServerSpec struct {
	Description       string          `json:"description"`
	Protocol          string          `json:"protocol"`
	URL               string          `json:"url"`
	HeadersFrom       []Header        `json:"headersFrom"`
	Timeout           string          `json:"timeout"`
	SseReadTimeout    string          `json:"sseReadTimeout"`
	TerminateOnClose  *bool           `json:"terminateOnClose"`
	AllowedNamespaces json.RawMessage `json:"allowedNamespaces"`
	TokenPassthrough  bool            `json:"tokenPassthrough"`
	ActorJWT          json.RawMessage `json:"actorJwt"`
	TLS               struct {
		DisableVerify bool `json:"disableVerify"`
	} `json:"tls"`
}

// Header is a request header with its value, or the object that holds it.
type Header struct {
	Name      string       `json:"name"`
	Value     string       `json:"value"`
	ValueFrom *ValueSource `json:"valueFrom"`
}

// ValueSource is a key of a Secret or a ConfigMap in the server's namespace.
type ValueSource struct {
	Type string `json:"type"`
	Name string `json:"name"`
	Key  string `json:"key"`
}

// ServerFieldError says that a RemoteMCPServer has a field ServerSpec doesn't know.
type ServerFieldError struct{ err error }

func (e *ServerFieldError) Error() string { return e.err.Error() }

// ReadServer reads a RemoteMCPServer's spec, or returns nil when it doesn't exist. A field that
// ServerSpec leaves out can change where a credential goes, so it is a *ServerFieldError.
func ReadServer(ctx context.Context, kube client.Reader, key client.ObjectKey) (*ServerSpec, error) {
	obj, err := getKagent(ctx, kube, serverGVK, key)
	if obj == nil {
		return nil, err
	}
	raw, err := json.Marshal(obj.Object["spec"])
	if err != nil {
		return nil, fmt.Errorf("read the spec: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var spec ServerSpec
	if err := dec.Decode(&spec); err != nil {
		return nil, &ServerFieldError{err}
	}
	return &spec, nil
}
