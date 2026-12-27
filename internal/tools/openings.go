package tools

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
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
	// Headers are the headers that the RemoteMCPServer may set. Whoever may edit it could otherwise
	// have a gateway take the credential elsewhere.
	Headers []string `json:"headers"`
	// Broken is what is wrong with the entry. It closes this server alone
	// (TestABrokenEntryClosesOnlyItself).
	Broken error `json:"-"`
}

// Load reads the JSON list of Openings at path.
func Load(path string) ([]Opening, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	list, seen := make([]Opening, len(entries)), map[string]int{}
	for i, entry := range entries {
		o := &list[i]
		dec := json.NewDecoder(bytes.NewReader(entry))
		dec.DisallowUnknownFields()
		if o.Broken = dec.Decode(o); o.Broken == nil {
			o.Broken = o.check()
		} else {
			// The strict decoder can stop before the names.
			_ = json.Unmarshal(entry, o)
		}
		name := o.Namespace + "/" + o.Server
		if first, ok := seen[name]; ok {
			o.Broken = errors.New("the list has the server twice")
			list[first].Broken = o.Broken
			continue
		}
		seen[name] = i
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
	if i := slices.IndexFunc(o.Headers, ours); i >= 0 {
		return fmt.Errorf("no RemoteMCPServer may set the header %q", o.Headers[i])
	}
	return nil
}

// ours says whether the header name is MCP's, or steers the connection.
func ours(name string) bool {
	name = strings.ToLower(name)
	return strings.HasPrefix(name, "mcp-") || strings.HasPrefix(name, "proxy-") ||
		slices.Contains([]string{"host", "connection", "content-length", "keep-alive", "te", "trailer", "transfer-encoding", "upgrade"}, name)
}
