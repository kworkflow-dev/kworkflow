// Package slackbridge posts runs to Slack threads and lets mapped people act on them as
// themselves, through the inbox.
package slackbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Person is who a Slack user acts as in the inbox.
type Person struct {
	User   string   `json:"user"`
	Groups []string `json:"groups,omitempty"`
}

// Channel posts the runs whose IDs start with run/<Namespace>/<Name>/ to a Slack channel.
// Name is a WorkflowTrigger's name, or a Workflow's for runs started through the inbox. An
// empty Name takes the namespace's runs that no other Channel names. The bridge reads the
// runs as Reader, so it posts only the tasks assigned to Reader or one of Reader's groups.
type Channel struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name,omitempty"`
	Channel   string `json:"channel"`
	Reader    Person `json:"reader"`
}

// Config is the bridge's identity map and channels.
type Config struct {
	// People maps slack:<team ID>/<user ID> to a person. Anyone else can read threads but
	// not act, as TestBridge's unmapped replies, clicks and commands show.
	People   map[string]Person `json:"people"`
	Channels []Channel         `json:"channels"`
}

// LoadConfig reads a JSON config file.
func LoadConfig(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer func() { _ = f.Close() }()
	var c Config
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("parse %s: %w", path, err)
	}
	return c, c.validate()
}

func (c Config) validate() error {
	var errs []error
	for key, p := range c.People {
		team, user, ok := strings.Cut(strings.TrimPrefix(key, "slack:"), "/")
		if !strings.HasPrefix(key, "slack:") || !ok || team == "" || user == "" {
			errs = append(errs, fmt.Errorf("people: %q is not slack:<team>/<user>", key))
		}
		if p.User == "" {
			errs = append(errs, fmt.Errorf("people: %s has no user", key))
		}
	}
	// A second channel for one namespace and name would read the same runs as another
	// reader, and call the tasks only the first reader sees no longer open.
	seen := map[[2]string]bool{}
	for i, ch := range c.Channels {
		if ch.Namespace == "" || ch.Channel == "" || ch.Reader.User == "" {
			errs = append(errs, fmt.Errorf("channels[%d]: namespace, channel and reader.user are required", i))
		}
		key := [2]string{ch.Namespace, ch.Name}
		if seen[key] {
			errs = append(errs, fmt.Errorf("channels[%d]: another channel already takes namespace %q and name %q", i, ch.Namespace, ch.Name))
		}
		seen[key] = true
	}
	return errors.Join(errs...)
}

// person is who the Slack user acts as, if anyone.
func (c Config) person(team, user string) (Person, bool) {
	p, ok := c.People["slack:"+team+"/"+user]
	return p, ok
}

// channel is the Channel that posts run, preferring one that names its trigger or Workflow.
func (c Config) channel(run string) (Channel, bool) {
	ns, rest, _ := strings.Cut(strings.TrimPrefix(run, "run/"), "/")
	name, _, _ := strings.Cut(rest, "/")
	var fallback *Channel
	for i, ch := range c.Channels {
		switch {
		case ch.Namespace != ns:
		case ch.Name == name:
			return ch, true
		case ch.Name == "" && fallback == nil:
			fallback = &c.Channels[i]
		}
	}
	if fallback == nil {
		return Channel{}, false
	}
	return *fallback, true
}
