package inbox

import (
	"cmp"
	"slices"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// Caller is who starts a run or sends one a message: a person the inbox authenticated, or
// an agent the authoring server did. Build one with Person or Agent.
type Caller struct {
	person Identity
	// via names the caller that acts for person, or is "".
	via   string
	agent string
}

// Person is id, acting through via when via is not "".
func Person(id Identity, via string) Caller { return Caller{person: id, via: via} }

// Agent is the agent named name.
func Agent(name string) Caller { return Caller{agent: name} }

// name is the caller's name, as a run records its initiator or a message its sender.
func (c Caller) name() string { return cmp.Or(c.agent, c.person.User) }

func (c Caller) system() string {
	if c.agent != "" {
		return engine.SystemAgent
	}
	return engine.SystemInbox
}

// mayStart says whether allowed names the caller. An agent matches only allowed.Agents, and
// a person only allowed.Users and allowed.Groups, as TestStartRun shows.
func (c Caller) mayStart(allowed *ir.Senders) bool {
	switch {
	case allowed == nil:
		return false
	case c.agent != "":
		return slices.Contains(allowed.Agents, c.agent)
	}
	return slices.Contains(allowed.Users, c.person.User) ||
		slices.ContainsFunc(c.person.Groups, func(g string) bool { return slices.Contains(allowed.Groups, g) })
}

// scope prefixes an ID the caller chooses with who the caller is, so a person and an agent
// of one name get two runs for one ID, as TestStartRun shows. A person's scope starts with
// their name, and an agent's with NUL.
func (c Caller) scope(id string) string {
	if c.agent != "" {
		return "\x00" + c.agent + "\x00" + id
	}
	return cmp.Or(c.via, c.person.User) + "\x00" + c.person.User + "\x00" + id
}

func (c Caller) sender() engine.Sender {
	if c.agent != "" {
		return engine.Sender{Agent: c.agent}
	}
	return engine.Sender{User: c.person.User, Groups: c.person.Groups, Accounts: c.person.Accounts, CheckedAccounts: c.person.chats}
}
