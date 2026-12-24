package engine

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

const (
	// MaxContextSize is the most JSON a message's context may take.
	MaxContextSize = 32 << 10
	// maxWaitingContext bounds the context of the turns that wait in one conversation. With
	// MaxWaiting messages of MaxMessageSize it stays under maxValueBytes
	// (TestAFullConversationCarriesItsContext).
	maxWaitingContext = 512 << 10
)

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

// Position is a message's place in its chat thread: when the chat service took it, and how
// many messages from people and bots came before it.
type Position struct {
	At     time.Time `json:"at,omitzero"`
	Before int       `json:"before,omitempty"`
}

// MessageContext is what was said around a message to an agent, as a bridge read it.
type MessageContext struct {
	// Position is the message's own.
	Position
	// Since is when the bridge read the thread from. Zero means from its start.
	Since time.Time `json:"since,omitzero"`
	// LinkedOmitted is how many messages of linked threads didn't fit.
	LinkedOmitted int `json:"linkedOmitted,omitempty"`
	// Missing lists what the bridge couldn't read.
	Missing []string `json:"missing,omitempty"`
	// Files names the message's own files.
	Files    []string         `json:"files,omitempty"`
	Messages []ContextMessage `json:"messages,omitempty"`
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
	// Cut says the text is only the start of the message.
	Cut   bool     `json:"cut,omitempty"`
	Files []string `json:"files,omitempty"`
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
		if !slices.Contains([]string{KindPerson, KindUnmapped, KindBot, KindAgent}, m.Kind) {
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

// turnContext is a MessageContext as the agent gets it.
type turnContext struct {
	Omitted  int              `json:"omitted"`
	Missing  []string         `json:"missing,omitempty"`
	Files    []string         `json:"files,omitempty"`
	Messages []ContextMessage `json:"messages"`
}

// unheard is the part of c for a session that has had the thread up to and including the
// message at heard, or all of c when heard is zero. It is nil when that is nothing.
func (c *MessageContext) unheard(heard Position) *turnContext {
	if c == nil {
		return nil
	}
	out := &turnContext{Missing: c.Missing, Files: c.Files, Messages: []ContextMessage{}}
	if c.Since.After(heard.At) && c.whole() {
		out.Missing = append([]string{MissingThread}, c.Missing...)
	}
	live, left := !heard.At.IsZero(), c.Before
	if live {
		left -= heard.Before + 1
	}
	for _, m := range c.Messages {
		if m.Linked == "" {
			old := live && !m.At.After(heard.At)
			// Slack gives an edit's time in whole seconds.
			if live && m.Kind == KindAgent || old && m.Edited.Before(heard.At.Truncate(time.Second)) {
				continue
			}
			if !old {
				m.Edited = time.Time{}
				if m.Kind != KindAgent {
					left--
				}
			}
		} else {
			m.Edited = time.Time{}
		}
		out.Messages = append(out.Messages, m)
	}
	out.Omitted = c.LinkedOmitted + max(0, left)
	if out.Omitted == 0 && len(out.Missing) == 0 && len(out.Files) == 0 && len(out.Messages) == 0 {
		return nil
	}
	return out
}

// whole says whether the bridge read the thread from Since on.
func (c *MessageContext) whole() bool { return !slices.Contains(c.Missing, MissingThread) }

// dropped is c without its content, which it says is missing.
func (c *MessageContext) dropped() *MessageContext {
	out := &MessageContext{Position: c.Position, Missing: []string{MissingThread}}
	if slices.Contains(c.Missing, MissingLink) || slices.ContainsFunc(c.Messages, func(m ContextMessage) bool { return m.Linked != "" }) {
		out.Missing = append(out.Missing, MissingLink)
	}
	if len(c.Files) > 0 {
		out.Missing = append(out.Missing, MissingFile)
	}
	return out
}
