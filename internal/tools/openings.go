package tools

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
)

// Opening is a RemoteMCPServer that the operator lets the worker call, and what it may call there.
type Opening struct {
	Namespace string `json:"namespace"`
	Server    string `json:"server"`
	// URL is what the RemoteMCPServer's spec.url has to be. Whoever may edit that object could
	// otherwise have the credential sent elsewhere.
	URL   string   `json:"url"`
	Tools []string `json:"tools"`
	// Secrets are the Secrets in Namespace that this server's headers may come from.
	Secrets []string `json:"secrets"`
}

// Load reads the JSON list of Openings at path.
func Load(path string) ([]Opening, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var list []Opening
	if err := dec.Decode(&list); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	seen := map[string]bool{}
	for _, o := range list {
		name := o.Namespace + "/" + o.Server
		if err := o.check(); err != nil {
			return nil, fmt.Errorf("%s: server %q: %w", path, name, err)
		}
		if seen[name] {
			return nil, fmt.Errorf("%s: server %q is there twice", path, name)
		}
		seen[name] = true
	}
	return list, nil
}

func (o Opening) check() error {
	if o.Namespace == "" || o.Server == "" || len(o.Tools) == 0 {
		return errors.New("it needs a namespace, a server and tools")
	}
	u, err := url.Parse(o.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return errors.New("its url must be http or https, with a host and no user")
	}
	return nil
}
