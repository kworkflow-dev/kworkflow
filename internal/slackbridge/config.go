// Package slackbridge posts runs to Slack threads and lets mapped people act on them as
// themselves, through the inbox.
package slackbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// Reader is whom the bridge reads as in the inbox, by name.
type Reader struct {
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
	Reader    Reader `json:"reader"`
}

// Agent is the kagent Agent that answers people in a channel or in direct messages.
type Agent struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// Context is contextThread or contextNone. Empty means contextThread.
	Context string `json:"context,omitempty"`
}

// The values of Agent.Context: the agent gets what the thread says around a message, or only
// the message.
const (
	contextThread = "thread"
	contextNone   = "none"
)

// DirectMessages is the key in Config.Agents of the agent that answers direct messages.
const DirectMessages = "directMessages"

// Config is the bridge's channels and agents. A person acts only with a Person record that lists their Slack
// account (TestARecordAloneIsEnough).
type Config struct {
	Channels []Channel `json:"channels"`
	// Agents maps a channel ID, or DirectMessages, to the agent that answers there. No agent
	// answers anywhere else, as TestAChannelWithoutAnAgent shows.
	Agents map[string]Agent `json:"agents,omitempty"`
	// Connect has the bridge ask the server to connect a Slack account that no Person lists, when Slack confirms an
	// address for it. The server connects it by address or gives a private link, and says which. It needs the scopes
	// users:read and users:read.email.
	Connect bool `json:"connect,omitempty"`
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
	for where, a := range c.Agents {
		if where != DirectMessages && (where == "" || !strings.Contains("CG", where[:1])) {
			errs = append(errs, fmt.Errorf("agents: %q is neither a channel ID nor %s", where, DirectMessages))
		}
		if a.Namespace == "" || a.Name == "" {
			errs = append(errs, fmt.Errorf("agents: %s needs a namespace and a name", where))
		}
		if !slices.Contains([]string{"", contextThread, contextNone}, a.Context) {
			errs = append(errs, fmt.Errorf("agents: %s has context %q, which is neither %s nor %s", where, a.Context, contextThread, contextNone))
		}
	}
	return errors.Join(errs...)
}

// direct says whether channel is a person's direct messages with the bot.
func direct(channel string) bool { return strings.HasPrefix(channel, "D") }

// agent is the agent that answers in channel, if any.
func (c Config) agent(channel string) (Agent, bool) {
	if direct(channel) {
		channel = DirectMessages
	}
	a, ok := c.Agents[channel]
	return a, ok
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
