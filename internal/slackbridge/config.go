// Package slackbridge posts runs to Slack threads and lets mapped people act on them as
// themselves, through the inbox.
package slackbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
)

// Person is who a Slack user acts as in the inbox.
type Person struct {
	User   string   `json:"user"`
	Groups []string `json:"groups,omitempty"`
	// account is the Slack account that the person acts from, as <team>/<user>, which the inbox
	// looks for in the Person records. A channel's reader has none.
	account string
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

// Config is the bridge's identity map, channels and agents.
type Config struct {
	// People maps slack:<team ID>/<user ID> to a person. Anyone else acts only with a Person record that lists
	// their Slack account (TestARecordAloneIsEnough).
	People   map[string]Person `json:"people"`
	Channels []Channel         `json:"channels"`
	// Agents maps a channel ID, or DirectMessages, to the agent that answers there. No agent
	// answers anywhere else, as TestNothingAnswersWithoutAnAgent shows.
	Agents map[string]Agent `json:"agents,omitempty"`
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

// named is the mapped person user names in the inbox, and one Slack user who acts as them.
func (c Config) named(user string) (p Person, slackUser string, ok bool) {
	for _, key := range slices.Sorted(maps.Keys(c.People)) {
		if p := c.People[key]; p.User == user {
			_, slackUser, _ := strings.Cut(key, "/")
			p.account = strings.TrimPrefix(key, "slack:")
			return p, slackUser, true
		}
	}
	return Person{}, "", false
}

// person is who the Slack user acts as, if anyone.
func (c Config) person(team, user string) (Person, bool) {
	p, ok := c.People["slack:"+team+"/"+user]
	p.account = team + "/" + user
	return p, ok
}

// names gives the name in People of a user of team, or "".
func (c Config) names(team string) func(user string) string {
	return func(user string) string { return c.People["slack:"+team+"/"+user].User }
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
