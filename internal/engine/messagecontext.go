package engine

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// MaxContextSize is the most JSON a message's context may take.
const MaxContextSize = 32 << 10

// The kinds of author in a message's context.
const (
	// KindPerson is a person the bridge knows, by their name in the inbox.
	KindPerson = "person"
	// KindUnmapped is someone the bridge doesn't know, by their ID in the chat service.
	KindUnmapped = "unmapped"
	// KindBot is an app, by its ID in the chat service.
	KindBot = "bot"
	// KindAgent is an agent's reply in the chat.
	KindAgent = "agent"
	// KindForwarded is a message that the author passed on and somebody else wrote.
	KindForwarded = "forwarded"
	// KindDecision is what kworkflow asked people in the chat, such as an approval. Its Text can
	// come from an agent or an event.
	KindDecision = "decision"
	// KindNotice is a line in which kworkflow says what a run did. Its Quote isn't kworkflow's words.
	KindNotice = "notice"
)

// What a context can lack, for MessageContext.Missing.
const (
	MissingThread = "thread"
	MissingLink   = "link"
	MissingFile   = "file"
)

// The values of ContextMessage.Linked.
const (
	LinkedMessage = "message"
	LinkedThread  = "thread"
)

// MessageContext is what was said around a message to an agent, as a bridge read it.
type MessageContext struct {
	// At is when the chat service took the message itself.
	At time.Time `json:"at,omitzero"`
	// Omitted is how many messages of the thread from people and bots the bridge left out for
	// size. LastOmitted is when the last of them was sent or edited.
	Omitted     int       `json:"omitted,omitempty"`
	LastOmitted time.Time `json:"lastOmitted,omitzero"`
	// OmittedReplies is how many of the bridge's own posts in the thread it left out: the agent's
	// replies, decisions and notices.
	OmittedReplies int `json:"omittedReplies,omitempty"`
	// LinkedOmitted is how many messages of linked threads the bridge left out.
	LinkedOmitted int `json:"linkedOmitted,omitempty"`
	// Missing lists what the bridge couldn't read.
	Missing []string `json:"missing,omitempty"`
	// Files names the message's own files.
	Files []string `json:"files,omitempty"`
	// Requests are the phrases by which the person can start a run in the chat.
	Requests []string         `json:"requests,omitempty"`
	Messages []ContextMessage `json:"messages,omitempty"`
	// HowToStop says how a person stops the run that the conversation is about, in the bridge's words.
	HowToStop string `json:"howToStop,omitempty"`
}

// ContextMessage is one message in a context.
type ContextMessage struct {
	Author string    `json:"author"`
	Kind   string    `json:"kind"`
	At     time.Time `json:"at"`
	// Edited is when the author last changed the message.
	Edited time.Time `json:"edited,omitzero"`
	// Linked is LinkedMessage for a message the sender linked to, and LinkedThread for the
	// others in its thread. It is empty for a message in the sender's own thread.
	Linked string `json:"linked,omitempty"`
	Text   string `json:"text"`
	// Outcome is how a decision ended, or that it is open, in kworkflow's words.
	Outcome string `json:"outcome,omitempty"`
	// Quote is what a notice shows under its line: a step's report, or what a run leaves.
	Quote string `json:"quote,omitempty"`
	// Cut says the message has more than Text and Quote show.
	Cut   bool     `json:"cut,omitempty"`
	Files []string `json:"files,omitempty"`
}

// FromBridge says that m is one of the bridge's own posts. A session of the agent that answers in
// the thread already has them.
func (m ContextMessage) FromBridge() bool {
	return slices.Contains([]string{KindAgent, KindDecision, KindNotice}, m.Kind)
}

// Check says what is wrong with c.
func (c *MessageContext) Check() error {
	if c.At.IsZero() {
		return errors.New("the context doesn't say when the message was sent")
	}
	for _, what := range c.Missing {
		if !slices.Contains([]string{MissingThread, MissingLink, MissingFile}, what) {
			return fmt.Errorf("the context lacks an unknown %q", what)
		}
	}
	for _, m := range c.Messages {
		if !slices.Contains([]string{KindPerson, KindUnmapped, KindBot, KindAgent, KindForwarded, KindDecision, KindNotice}, m.Kind) {
			return fmt.Errorf("the context has a message of unknown kind %q", m.Kind)
		}
		if !slices.Contains([]string{"", LinkedMessage, LinkedThread}, m.Linked) {
			return fmt.Errorf("the context has a message with an unknown link %q", m.Linked)
		}
	}
	if encodedSize(c) > MaxContextSize {
		return fmt.Errorf("the context is over %d bytes as JSON", MaxContextSize)
	}
	return nil
}

// TurnContext is a MessageContext as the agent gets it.
type TurnContext struct {
	Omitted  int              `json:"omitted"`
	Missing  []string         `json:"missing,omitempty"`
	Files    []string         `json:"files,omitempty"`
	Requests []string         `json:"requests,omitempty"`
	Messages []ContextMessage `json:"messages"`
}

// Talk is c as a run's input has it: what an agent that had none of the thread gets, without the phrases by which a
// person can start a run. It always has a list of messages (TestWhatAThreadGivesARun).
func (c *MessageContext) Talk() *TurnContext {
	t := c.unheard(time.Time{})
	if t == nil {
		t = &TurnContext{Messages: []ContextMessage{}}
	}
	t.Requests = nil
	return t
}

// unheard is the part of c for a session that has had the thread up to and including the
// message at heard, or all of c when heard is zero. It is nil when that is nothing.
func (c *MessageContext) unheard(heard time.Time) *TurnContext {
	if c == nil {
		return nil
	}
	out := &TurnContext{Omitted: c.LinkedOmitted, Missing: c.Missing, Files: c.Files, Requests: c.Requests, Messages: []ContextMessage{}}
	fresh := heard.IsZero()
	if fresh {
		out.Omitted += c.OmittedReplies
	}
	// Slack gives an edit's time in whole seconds.
	since := heard.Truncate(time.Second)
	if !c.LastOmitted.Before(since) {
		out.Omitted += c.Omitted
	}
	for _, m := range c.Messages {
		old := !fresh && m.Linked == "" && !m.At.After(heard)
		if !fresh && m.Linked == "" && m.FromBridge() || old && m.Edited.Before(since) {
			continue
		}
		if !old {
			m.Edited = time.Time{}
		}
		out.Messages = append(out.Messages, m)
	}
	if out.Omitted == 0 && len(out.Missing) == 0 && len(out.Files) == 0 && len(out.Requests) == 0 && len(out.Messages) == 0 {
		return nil
	}
	return out
}

// dropped is c without its content, which it says is missing.
func (c *MessageContext) dropped() *MessageContext {
	out := &MessageContext{At: c.At, Missing: []string{MissingThread}}
	if slices.Contains(c.Missing, MissingLink) || slices.ContainsFunc(c.Messages, func(m ContextMessage) bool { return m.Linked != "" }) {
		out.Missing = append(out.Missing, MissingLink)
	}
	if len(c.Files) > 0 {
		out.Missing = append(out.Missing, MissingFile)
	}
	return out
}
