// Package chat is the contract between a chat thread's workflow and the bridge to the chat service
// that has the thread. The workflow decides, remembers and retries. The bridge formats, posts and
// reads, and keeps nothing.
package chat

import (
	"context"
	"strings"
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Place is a thread in a chat service, or a channel, where a post begins a thread.
type Place = engine.ChatPlace

// Home is the message in a channel from which another channel began, as a Place carries it.
type Home = engine.ChatHome

// Person is who wrote a message. ID is theirs in the chat service, and User their name in the inbox,
// or "" for someone the bridge can't match.
type Person struct {
	ID   string `json:"id"`
	User string `json:"user,omitempty"`
}

// Account is the person's account in the chat service of place, as a Person record lists it: the workspace
// and the person's ID in it. The ID of a person from another workspace names both already.
func (p Person) Account(place Place) string {
	if strings.Contains(p.ID, "/") {
		return p.ID
	}
	return place.Workspace + "/" + p.ID
}

// Kind says what happened to a message.
type Kind string

const (
	Written Kind = "message"
	Edited  Kind = "edited"
	Deleted Kind = "deleted"
	// Clicked is a click on a button of the message. The bridge has the inbox take an Answer or a Stop
	// first, and tells of it only once the inbox did. It tells the person itself when the inbox refused.
	Clicked Kind = "clicked"
	// Closed says that the whole channel of the place takes no more posts, because somebody archived it. Message is
	// the chat service's note of that, and it has no Person.
	Closed Kind = "closed"
)

// Event is something that a person did in a thread. Its Kind, its channel, Message.ID and
// Message.Edited are its identity, and for a click also who clicked and when. A delivery's ID isn't,
// because a bridge that reads the thread again finds messages and no deliveries.
type Event struct {
	Kind  Kind  `json:"kind"`
	Place Place `json:"place"`
	// Direct says that the channel is a person's direct messages with the bot.
	Direct  bool    `json:"direct,omitempty"`
	Message Message `json:"message"`
	// Click is set when Kind is Clicked.
	Click *Click `json:"click,omitempty"`
}

// Click is what a person did with a button that has Action, Value and Answer.
type Click struct {
	Person Person `json:"person"`
	// At is the chat service's own time of the click, which is the same when the click comes again. The
	// bridge's clock would make a second click of it.
	At     time.Time   `json:"at"`
	Action Action      `json:"action"`
	Value  string      `json:"value,omitempty"`
	Answer *TaskAnswer `json:"answer,omitempty"`
}

// Message is a message in a thread as the chat service has it now.
type Message struct {
	ID     string    `json:"id"`
	At     time.Time `json:"at"`
	Edited time.Time `json:"edited,omitzero"`
	// Person is nil for a message that no person wrote.
	Person *Person `json:"person,omitempty"`
	// Refused says that the server refuses the writer now, which a read of a thread asks (TestASuspendedPersonHearsItOnce).
	Refused bool `json:"refused,omitempty"`
	// Text is what the writer typed, with names in place of mentions and without the bot's.
	Text string `json:"text,omitempty"`
	// Mention says that the message mentions the bot, and Others that it mentions anyone else.
	Mention bool `json:"mention,omitempty"`
	Others  bool `json:"others,omitempty"`
	// Files names the message's files, and Forwarded says that it passes on someone else's message.
	Files     []string `json:"files,omitempty"`
	Forwarded bool     `json:"forwarded,omitempty"`
	// Key, Run and Answers are those of the Post that the message shows, if the bot posted it.
	Key     string   `json:"key,omitempty"`
	Run     string   `json:"run,omitempty"`
	Answers []string `json:"answers,omitempty"`
	// Part is which of the messages of that Post it is, from 0.
	Part int `json:"part,omitempty"`
	// Unmarked says that the bot posted the message and that it has none of those marks. They can be late,
	// or the bot may not read them, or something else posts as the bot.
	Unmarked bool `json:"unmarked,omitempty"`
}

// Post is a message from the bot. The bridge keeps Key, Run, Kind, Answers and each message's Part with
// the message in the chat service.
type Post struct {
	// Key names the post among those of its Run at its Place. Both stay the same in every try.
	Key string `json:"key"`
	// Run is the run that the post is about, or "".
	Run string `json:"run,omitempty"`
	// Kind is engine.KindAgent, engine.KindDecision or engine.KindNotice, or "" for a post that no
	// agent needs to read. In a post of KindAgent only the Markdown is the agent's words.
	Kind string `json:"kind,omitempty"`
	// Answers are the IDs of the messages that the post answers.
	Answers []string `json:"answers,omitempty"`
	Parts   []Part   `json:"parts"`
	Buttons []Button `json:"buttons,omitempty"`
	// Note says how what the post asked for ended. It shows in place of Buttons.
	Note []Piece `json:"note,omitempty"`
}

// Part is a line in kworkflow's words, or an agent's text as Markdown, or a text that shows as typed, or tool calls.
// It has one of the four. A bridge lets nothing in Markdown or Typed mention anyone, and shows a Line after
// Markdown without Quote in a way that the agent's text can't look like. A Line before Markdown shows as any
// other, because the agent's text begins only after it.
type Part struct {
	Line     []Piece `json:"line,omitempty"`
	Markdown string  `json:"markdown,omitempty"`
	Typed    string  `json:"typed,omitempty"`
	// Quote has the bridge mark all of Markdown as someone else's words, whatever the Markdown says.
	Quote bool `json:"quote,omitempty"`
	// Small shows Line smaller, as a hint under the rest.
	Small bool `json:"small,omitempty"`
	// Tools are calls that an agent made, one after the other. A post has at most one part with them. Their names and
	// inputs are the agent's, and a bridge shows them as typed.
	Tools []Tool `json:"tools,omitempty"`
	// Before is how many calls came before Tools, which leaves them out.
	Before int `json:"before,omitempty"`
}

// Tool is a tool call. Mark is ToDo, Working, Did or Failed. Input is one line, and may be empty.
type Tool struct {
	Name  string `json:"name"`
	Input string `json:"input,omitempty"`
	Mark  Mark   `json:"mark"`
}

// Piece is part of a line: a text that shows as typed, a time in the reader's time zone, or a mention
// of the person with the ID Person. A Text with a URL, or with a Link to a message of the chat, is a
// link.
type Piece struct {
	// Mark goes before the rest of the piece.
	Mark Mark      `json:"mark,omitempty"`
	Text string    `json:"text,omitempty"`
	Bold bool      `json:"bold,omitempty"`
	Code bool      `json:"code,omitempty"`
	URL  string    `json:"url,omitempty"`
	Link *Link     `json:"link,omitempty"`
	At   time.Time `json:"at,omitzero"`
	// Clock leaves out the date of At.
	Clock  bool   `json:"clock,omitempty"`
	Person string `json:"person,omitempty"`
}

// Mark says how a step or a run stands. The bridge shows it as an emoji or another sign.
type Mark string

const (
	ToDo    Mark = "to_do"
	Working Mark = "working"
	// Asks is for a step that waits for a person.
	Asks Mark = "asks"
	Did  Mark = "done"
	// Passed is for what was skipped, stopped or not needed.
	Passed Mark = "passed"
	Failed Mark = "failed"
)

// Link leads to a message, or to the first one in Place when Message is "".
type Link struct {
	Place   Place  `json:"place"`
	Message string `json:"message,omitempty"`
}

// Action is what a click on a button does.
type Action string

const (
	// Answer has the bridge answer Button.Answer's task in the inbox, for whoever clicked. A bridge that
	// can't show all of a post with such a button shows none of its buttons, and says to answer in the
	// inbox.
	Answer Action = "answer"
	// Stop stops the run that Value names.
	Stop Action = "stop"
	// Start starts what the message with the ID Value asked for, and Cancel withdraws the offer.
	Start  Action = "start"
	Cancel Action = "cancel"
	// Interrupt ends the turn of the run's agent, so that it gets the message with the number Value now.
	Interrupt Action = "interrupt"
	// Open opens the page at Value. A bridge without such buttons writes the URL out.
	Open Action = "open"
)

// Button is a button under a post.
type Button struct {
	Action  Action      `json:"action"`
	Label   string      `json:"label"`
	Value   string      `json:"value,omitempty"`
	Answer  *TaskAnswer `json:"answer,omitempty"`
	Primary bool        `json:"primary,omitempty"`
	// Confirm, when set, is what the chat service asks before the click counts. A bridge to a service that
	// can't ask shows Confirm.Text with the button.
	Confirm *Confirm `json:"confirm,omitempty"`
}

// TaskAnswer is a person's answer to the task with the ID Task: yes or no, or yes with one of the choices
// of the task's question.
type TaskAnswer struct {
	Task     string `json:"task"`
	Approved bool   `json:"approved,omitempty"`
	Choice   string `json:"choice,omitempty"`
}

// Confirm is a question with the labels of its two answers.
type Confirm struct {
	Title string `json:"title"`
	Text  string `json:"text"`
	Yes   string `json:"yes"`
	No    string `json:"no"`
}

// Attempt is one try to post or to change a message. Its workflow sets both times, because it still
// knows them when the worker that made the try is gone. Two tries don't overlap at the chat service
// when it stores and shows a message within Bridge.Settle (TestASlowAttemptIsNotSent,
// TestARepeatWaitsForTheTryBefore).
type Attempt struct {
	// SendBy is when a bridge no longer sends the try.
	SendBy time.Time `json:"sendBy"`
	// Unsure is the SendBy of the last try at the same post or message whose Outcome was Uncertain, or
	// zero when there is none.
	Unsure time.Time `json:"unsure,omitzero"`
}

// PostCall posts Post at Place. Handler says what a second try does.
type PostCall struct {
	Attempt
	Place Place `json:"place"`
	Post  Post  `json:"post"`
}

// Posted has the IDs of the messages that show a post, which are several for a long text. A post that
// begins a thread is one message. A bridge that can't show all of a long text says so under it. Done
// without a message counts as no answer (TestAPostWithoutAMessage).
type Posted struct {
	Result
	Messages []string `json:"messages,omitempty"`
}

// ChangeCall makes the bot's message in Place show Post. Only a post of one message can change.
type ChangeCall struct {
	Attempt
	Place   Place  `json:"place"`
	Message string `json:"message"`
	Post    Post   `json:"post"`
}

// TellCall shows Post to one person. The chat service keeps no trace of it, so a repeat may show it
// twice.
type TellCall struct {
	Place  Place  `json:"place"`
	Person string `json:"person"`
	Post   Post   `json:"post"`
	// Unmapped says that Post tells Person that no Person record lists their account. The chat service may
	// connect the account first, and say that in place of Post.
	Unmapped bool `json:"unmapped,omitempty"`
}

// StatusCall has a thread show Text after the bot's name while the bot works, or nothing when Text is "". The
// service takes it away when the bot posts there. So that no text outlives its worker, it also does so two minutes
// after the last call.
type StatusCall struct {
	Place Place  `json:"place"`
	Text  string `json:"text,omitempty"`
}

// MarkCall shows the writer of Message, a person's, that the bot has it, or with On false no longer. A repeat is Done
// (TestARefusedMark).
type MarkCall struct {
	Place   Place  `json:"place"`
	Message string `json:"message"`
	On      bool   `json:"on,omitempty"`
}

// ReadCall reads the messages of a thread, oldest first, or those that begin one in a channel, in any
// order. Since, when set, leaves out older ones. Cursor is the Next of the page before.
type ReadCall struct {
	Place  Place     `json:"place"`
	Since  time.Time `json:"since,omitzero"`
	Cursor string    `json:"cursor,omitempty"`
}

// Thread is a page of a thread's messages. A deleted message isn't there, so a thread whose first one
// has another ID than Place.Thread lost it. A page takes at most MaxPage as JSON.
type Thread struct {
	Result
	Messages []Message `json:"messages,omitempty"`
	Next     string    `json:"next,omitempty"`
}

// MaxPage keeps a page under Temporal's 2 MiB limit on an activity's result.
const MaxPage = 1 << 20

// RunCall reads a run as the reader of the channel that shows it.
type RunCall struct {
	Run string `json:"run"`
}

// RunRead is a run as its channel's reader sees it. Place is the channel that shows it, or the thread there
// in which somebody asked for it.
type RunRead struct {
	Result
	Place Place           `json:"place,omitzero"`
	Run   inbox.RunDetail `json:"run"`
	// Asker is the Person.ID of who asked for the run, or "" when nobody knows. It has the workspace of a person from
	// another one, as Person.ID does.
	Asker string `json:"asker,omitempty"`
}

// RequestsCall asks what a person can start in a channel. A channel that shows no runs and has no agent is
// NotShown.
type RequestsCall struct {
	Place  Place  `json:"place"`
	Person string `json:"person"`
}

// Requests are the phrases that start a run in a channel. Agent says that an agent answers there, also
// when the bridge acts for nobody with the person's ID.
type Requests struct {
	Result
	Agent    bool      `json:"agent,omitempty"`
	Requests []Request `json:"requests,omitempty"`
}

// Request is a phrase and the namespace of its Workflow.
type Request struct {
	Namespace string `json:"namespace"`
	inbox.RequestItem
}

// StartCall starts a run for a person who asked for it with Message. A repeat with the same Message gets
// the same run (TestStartRun in internal/inbox).
type StartCall struct {
	Place     Place          `json:"place"`
	Person    string         `json:"person"`
	Message   string         `json:"message"`
	Namespace string         `json:"namespace"`
	Workflow  string         `json:"workflow"`
	Version   string         `json:"version,omitempty"`
	Input     map[string]any `json:"input,omitempty"`
}

// Started is what became of a StartCall. Why has the inbox's words when it refused, for the person
// who asked and nobody else.
type Started struct {
	Result
	Run inbox.Started `json:"run"`
	Why string        `json:"why,omitempty"`
}

// RunMessageCall sends a person's message to a run. A repeat with the same Message sends nothing new
// (TestSendMessage in internal/inbox). Answer is as in
// POST /v1/runs/{namespace}/{id}/messages. Context has the bridge add what the thread says around the
// message.
type RunMessageCall struct {
	Place   Place  `json:"place"`
	Person  string `json:"person"`
	Message string `json:"message"`
	Text    string `json:"text"`
	Run     string `json:"run"`
	Answer  bool   `json:"answer,omitempty"`
	Context bool   `json:"context,omitempty"`
}

// RunMessaged is what became of a RunMessageCall.
type RunMessaged struct {
	Result
	Sent inbox.AskedMessage `json:"sent"`
}

// OpenCall opens a channel for the work of Run, made from Home, a message in a channel. Title names the channel. A
// repeat with the same Run gives the same channel (TestAnOpenWhoseAnswerGotLost).
type OpenCall struct {
	Home  Place  `json:"home"`
	Run   string `json:"run"`
	Title string `json:"title"`
}

// Opened is what became of an OpenCall. Place is the new channel as a whole place.
type Opened struct {
	Result
	Place Place `json:"place"`
}

// TabCall shows Post in the tab Key of the whole channel at Place, under Name. A repeat with the same Key shows the
// newest Post in that tab, so a tab that didn't change may come again. Only a whole channel has tabs.
type TabCall struct {
	Place Place  `json:"place"`
	Key   string `json:"key"`
	Name  string `json:"name"`
	Post  Post   `json:"post"`
	// More is the page that has all of Post, for a tab that can't show it all, or "".
	More string `json:"more,omitempty"`
}

// BarCall shows Links over the message box of the whole channel at Place, in their order, in place of those before.
type BarCall struct {
	Place Place     `json:"place"`
	Links []BarLink `json:"links,omitempty"`
}

// BarLink is a link with its label.
type BarLink struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

// InterruptCall ends the turn of the agent that works in Run, so that it gets the message with the number
// Message now. Over means that there is nothing to interrupt. A repeat does nothing
// more (TestInterruptRun).
type InterruptCall struct {
	Place   Place  `json:"place"`
	Person  string `json:"person"`
	Run     string `json:"run"`
	Message int    `json:"message"`
}

// AgentMessageCall sends a person's message to the agent that answers in the channel. A repeat with the
// same Message gets the same turn while the conversation is open (TestAConversationOverHTTP in
// internal/inbox). Requests are the phrases that the person can start a run with. The turn's Text is Text and
// nothing else, because a workflow that doesn't know which try worked compares the two.
type AgentMessageCall struct {
	Place    Place    `json:"place"`
	Person   string   `json:"person"`
	Message  string   `json:"message"`
	Text     string   `json:"text"`
	Requests []string `json:"requests,omitempty"`
}

// AgentMessaged is what became of an AgentMessageCall.
type AgentMessaged struct {
	Result
	// Turn is the number of the message's turn. It counts from 1 again once the conversation before has
	// ended (TestAConversationThatEnded). Done without a turn counts as no answer.
	Turn int `json:"turn,omitempty"`
	// Alone says that the agent gets no other messages of the thread, and Elsewhere that the message
	// links to another channel, which the bridge doesn't read.
	Alone     bool `json:"alone,omitempty"`
	Elsewhere bool `json:"elsewhere,omitempty"`
}

// TurnsCall reads the turns after After, as Person, of the agent that answers in Run, or in the
// channel when Run is "".
type TurnsCall struct {
	Place  Place  `json:"place"`
	Person string `json:"person"`
	Run    string `json:"run,omitempty"`
	After  int    `json:"after,omitempty"`
}

// Turns are an agent's turns, and its open tasks that the person may answer. Forbidden means that the
// person may not read them, and Gone that the conversation isn't there.
type Turns struct {
	Result
	Conversation inbox.ConversationDetail `json:"conversation"`
}

// Bridge is what a bridge to a chat service does for Handler. It sends nothing once ctx is over. Each one
// has to pass chattest.Suite.
type Bridge interface {
	// Settle is how long after the last moment to send a message the chat service may still store it,
	// and then not show it yet, with room for clocks that differ.
	Settle() time.Duration
	// Post posts call.Post but for its first messages, which went out already. have has their IDs by
	// Message.Part, with "" for one that somebody deleted. Post answers with the IDs of those it stored,
	// also when a later one failed.
	Post(ctx context.Context, call PostCall, have []string) Posted
	Change(ctx context.Context, call ChangeCall) Result
	Tell(ctx context.Context, call TellCall) Result
	Status(ctx context.Context, call StatusCall) Result
	Mark(ctx context.Context, call MarkCall) Result
	ReadThread(ctx context.Context, call ReadCall) Thread
	ReadRun(ctx context.Context, call RunCall) RunRead
	Requests(ctx context.Context, call RequestsCall) Requests
	StartRun(ctx context.Context, call StartCall) Started
	MessageRun(ctx context.Context, call RunMessageCall) RunMessaged
	InterruptRun(ctx context.Context, call InterruptCall) Result
	MessageAgent(ctx context.Context, call AgentMessageCall) AgentMessaged
	ReadTurns(ctx context.Context, call TurnsCall) Turns
	OpenChannel(ctx context.Context, call OpenCall) Opened
	ShowTab(ctx context.Context, call TabCall) Result
	SetBar(ctx context.Context, call BarCall) Result
}
