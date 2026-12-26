package thread

import (
	"strings"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// replyKey starts the key of a post with the agent's answer to a message.
const replyKey = "reply/"

const (
	agentUnmapped  = "I can't match your account here to a kworkflow user, so the agent didn't get your message. Ask an operator to add you to the bridge's people."
	agentNoText    = "The agent takes only text, and your message has none for it. Write what you want to say in the same message."
	agentUnread    = "I couldn't read this thread, so the agent didn't get your message. Send it again in a minute."
	agentElsewhere = "The agent reads only links to messages in this channel. It got your message, but not what your link to another channel says."
	agentNoReply   = "The agent may have your message, but you may not read its replies, so I can't post them. Ask an operator for `get` on this agent's conversations."
	agentSilent    = "The agent finished without a reply."

	// noteReset and noteReread go above a reply. The first is for an agent that gets no context.
	noteReset  = "The agent's session was gone, so it no longer knows what was said before."
	noteReread = "The agent's session was gone, so it knows only what it could read in this thread."

	hintDirect       = "Reply in this thread to go on. A new message outside it starts a new conversation."
	hintCalled       = "Reply in this thread to go on. You don't need to mention me again. I don't answer a message that mentions only other people, but I read it with the next one I answer."
	hintCalledAlone  = "Reply in this thread to go on. You don't need to mention me again. I don't get a message that mentions only other people."
	hintPartway      = "Mention me again in this thread to go on. I answer only the messages that mention me, and read the others along with them."
	hintPartwayAlone = "Mention me again in this thread to go on. The agent gets only the messages that mention me."
	// hintNear stands under the agent's reply whatever that says, because the agent can claim to have
	// started a run. hintGoOn and hintGoOnPartway follow it, because it says enough already.
	hintNear        = "I started nothing for that message. To start a run, write "
	hintGoOn        = "Reply in this thread to go on."
	hintGoOnPartway = "Mention me again in this thread to go on."
)

// agentRefusal says to its writer why the agent didn't get a message.
func agentRefusal(r chat.Result) string {
	switch {
	case r.Reason == chat.Full:
		return "This conversation has too many messages waiting, so the agent didn't get yours. Send it again after the next reply."
	case r.Outcome != chat.Refused:
		return "kworkflow didn't confirm your message, so the agent may or may not have it. If no reply comes, send it again later."
	}
	switch r.Reason {
	case chat.Unmapped:
		return agentUnmapped
	case chat.Forbidden:
		return "You may not talk to this agent, so it didn't get your message. Ask an operator for access."
	case chat.Gone, chat.NoAgent:
		return "The agent for this conversation doesn't exist, or you may not reach it. Ask an operator to check the bridge's agents."
	case chat.TooLarge:
		return "Your message is over 4 KiB, so the agent didn't get it. Send it as shorter messages."
	}
	return "kworkflow refused your message, so the agent didn't get it. Tell an operator."
}

// turnFailure says why a turn failed. The turn's own error can quote the cluster, so the text comes from
// its type alone.
func turnFailure(errorType string) string {
	switch errorType {
	case engine.ErrAgentFailed:
		return "The agent failed before it could answer. Ask again, or tell an operator if it keeps failing."
	case engine.ErrTimedOut, engine.ErrHumanDeadline:
		return "The agent ran out of time before it could answer. Ask again, perhaps for less at once."
	case engine.ErrSessionLocked, engine.ErrSessionBusy:
		return "The agent is still busy with something else in this conversation. Ask again in a few minutes."
	case engine.ErrOutputTooLarge, engine.ErrResultTooLarge:
		return "The agent's answer was too long to keep. Ask for a shorter one."
	case engine.ErrNested, engine.ErrUnanswerable, engine.ErrRequestChanged:
		return "The agent asked for something nobody can answer here. Ask again, or tell an operator if it keeps happening."
	case engine.ErrOpeningRefused, engine.ErrForwardsToken:
		return "The agent isn't set up to take this message. Tell an operator."
	}
	return "The agent couldn't answer. Ask again, or tell an operator if it keeps failing."
}

// post answers a with turn, and says how the turn came out. Only the agent's own words are for agents to
// read later, so any other answer has no Kind.
func (a Ask) post(turn engine.Turn) (p chat.Post, outcome string) {
	p = chat.Post{Key: replyKey + a.ID, Answers: []string{a.ID}}
	if turn.NewSession {
		note := noteReread
		if a.Alone {
			note = noteReset
		}
		p.Parts = append(p.Parts, chat.Part{Line: words(note), Small: true})
	}
	text := strings.TrimSpace(turn.Reply)
	switch {
	case turn.State == engine.TurnFailed:
		p.Parts = append(p.Parts, chat.Part{Line: words(turnFailure(turn.ErrorType))})
		return p, "failed_turn"
	case text == "":
		p.Parts = append(p.Parts, chat.Part{Line: words(agentSilent)})
		return p, "no_reply"
	}
	p.Kind = engine.KindAgent
	p.Parts = append(p.Parts, chat.Part{Markdown: text})
	return p, "replied"
}

// hints are what the reader of a's answer has to know. called says that the thread's first message mentions
// the bot.
func (a Ask) hints(called bool) []chat.Part {
	var out []chat.Part
	near := len(a.Near) > 0
	if near {
		l := words(hintNear)
		for i, p := range a.Near {
			if i > 0 {
				l = append(l, raw(" or "))
			}
			l = append(l, code(p))
		}
		out = append(out, chat.Part{Line: append(l, raw(".")), Small: true})
	}
	if a.Turn != 1 {
		return out
	}
	how := hintPartway
	switch {
	case a.Direct:
		how = hintDirect
	case called && near:
		how = hintGoOn
	case called && a.Alone:
		how = hintCalledAlone
	case called:
		how = hintCalled
	case near:
		how = hintGoOnPartway
	case a.Alone:
		how = hintPartwayAlone
	}
	return append(out, chat.Part{Line: words(how), Small: true})
}
