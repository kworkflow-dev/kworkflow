// Package chattest has a chat service in memory, with the faults that a thread's workflow must bear.
package chattest

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Settles is what Fake.Settle returns.
const Settles = 30 * time.Second

// Fault is what goes wrong with one call. The zero Fault is none.
type Fault struct {
	// Hold keeps the call at the bridge until it closes.
	Hold <-chan struct{}
	// Result, when it has an Outcome, answers the call, which then does nothing.
	Result chat.Result
	// Late is how long after the call the service stores the post or change. No answer comes of it.
	Late time.Duration
	// Lost loses the answer to a call that worked.
	Lost bool
}

// The faults that the service answers itself.
var (
	Refused    = Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Access}}
	Unreadable = Fault{Result: chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}}
)

// Limited is a 429 that asks for wait.
func Limited(wait time.Duration) Fault {
	return Fault{Result: chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: wait}}
}

// Message is a message in the service.
type Message struct {
	chat.Message
	Place chat.Place
	// Post is what a message of the bot shows, and To the only person who sees it, or "".
	Post chat.Post
	To   string
}

type change struct {
	at   time.Time
	id   string
	post chat.Post
}

// Fake is a chat service, its bridge and an inbox behind it. It implements chat.Bridge, and several
// chat.Handlers can share it.
type Fake struct {
	now func() time.Time

	mu       sync.Mutex
	next     int
	messages []*Message
	changes  []change
	once     map[string][]Fault
	always   map[string]Fault
	lag      time.Duration
	split    int
	calls    map[string]int
	requests []chat.Request
	agent    bool
	keyed    bool
	runs     map[string]inbox.RunDetail
	started  map[string]string
	starts   []string
	open     map[string]string
	sent     map[string][]string
	texts    map[string]string
	turns    map[string][]engine.Turn
}

var _ chat.Bridge = (*Fake)(nil)

// New returns an empty service whose clock is now, such as the Now of Temporal's test environment.
func New(now func() time.Time) *Fake {
	return &Fake{now: now, once: map[string][]Fault{}, always: map[string]Fault{}, calls: map[string]int{}, runs: map[string]inbox.RunDetail{},
		started: map[string]string{}, open: map[string]string{}, sent: map[string][]string{}, texts: map[string]string{}, turns: map[string][]engine.Turn{}}
}

type anyone struct{}

const worker = "worker"

func (anyone) Review(_ context.Context, token string) (authenticationv1.UserInfo, error) {
	if token != worker {
		return authenticationv1.UserInfo{}, httpx.Error(401, "unauthenticated")
	}
	return authenticationv1.UserInfo{Username: worker}, nil
}

// Serve starts a bridge to f, and returns a client of it. Two calls make two bridges.
func (f *Fake) Serve(t testing.TB) *chat.Client {
	h := &chat.Handler{Bridge: f, Tokens: anyone{}, Worker: worker, Logger: slog.New(slog.DiscardHandler), Now: f.now}
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(worker), 0o600); err != nil {
		t.Fatal(err)
	}
	return chat.NewClient(srv.URL, token, time.Minute)
}

// Fail gives the next calls of the chat.Bridge method these faults, one each.
func (f *Fake) Fail(method string, faults ...Fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.once[method] = append(f.once[method], faults...)
}

// Always gives each call of method that Fail leaves alone this fault, until the next Always.
func (f *Fake) Always(method string, fault Fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.always[method] = fault
}

// Lag has reads miss what the service stored less than d ago.
func (f *Fake) Lag(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lag = d
}

// Split has the bridge show at most n parts of a post in one message.
func (f *Fake) Split(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.split = n
}

// Offer has the inbox list these requests.
func (f *Fake) Offer(requests ...chat.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = requests
}

// AgentAnswers has an agent answer in every channel.
func (f *Fake) AgentAnswers() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent = true
}

// OneAtATime has a Workflow start nothing while another run of it with the same input is open.
func (f *Fake) OneAtATime() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keyed = true
}

// Started are the runs that people started, in order.
func (f *Fake) Started() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.starts)
}

// SetRun has the inbox show run.
func (f *Fake) SetRun(run inbox.RunDetail) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[run.ID] = run
}

// Run is run as the inbox shows it.
func (f *Fake) Run(run string) inbox.RunDetail {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runs[run]
}

// Sent are the texts of the messages that run took, in order.
func (f *Fake) Sent(run string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, id := range f.sent[run] {
		out = append(out, f.texts[id])
	}
	return out
}

// Reply ends turn n of the agent in run, or in place's thread when run is "".
func (f *Fake) Reply(place chat.Place, run string, n int, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	turn := &f.turns[talk(place, run)][n-1]
	turn.State, turn.Reply = engine.TurnDone, text
}

// Calls is how often method was called.
func (f *Fake) Calls(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

// Bot is a mention of the bot in a text.
const Bot = "@bot"

// reads is text as a bridge gives it: without a mention of the bot, and with what mentions it has.
func (m *Message) reads(text string) {
	rest := strings.ReplaceAll(text, Bot, "")
	m.Mention, m.Others, m.Text = rest != text, strings.Contains(rest, "@"), strings.TrimSpace(rest)
}

// Say has person write text at place, and returns the event.
func (f *Fake) Say(place chat.Place, person chat.Person, text string) chat.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	said := Message{Person: &person}
	said.reads(text)
	m := f.store(place, said, 0)
	return chat.Event{Kind: chat.Written, Place: m.Place, Message: m.Message}
}

// Edit has the writer of e's message change it to text.
func (f *Fake) Edit(e chat.Event, text string) chat.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.find(e.Message.ID)
	m.reads(text)
	m.Edited = f.now()
	return chat.Event{Kind: chat.Edited, Place: m.Place, Message: m.Message}
}

// Delete deletes the message with id at place.
func (f *Fake) Delete(place chat.Place, id string) chat.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.messages = slices.DeleteFunc(f.messages, func(m *Message) bool { return m.ID == id })
	return chat.Event{Kind: chat.Deleted, Place: place, Message: chat.Message{ID: id, At: f.now()}}
}

// Click has person press the button of on that says label. As a bridge does, it has the inbox take a
// Stop first.
func (f *Fake) Click(on Message, person chat.Person, label string) chat.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	button := on.Post.Buttons[slices.IndexFunc(on.Post.Buttons, func(b chat.Button) bool { return b.Label == label })]
	if run, ok := f.runs[button.Value]; ok && button.Action == chat.Stop {
		run.Stopping = true
		f.runs[run.ID] = run
	}
	return chat.Event{Kind: chat.Clicked, Place: on.Place, Message: on.Message, Click: &chat.Click{Person: person, At: f.now(), Action: button.Action, Value: button.Value, Answer: button.Answer}}
}

// Posts are the bot's messages that the service has stored by now, oldest first.
func (f *Fake) Posts() []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settle()
	var out []Message
	for _, m := range f.messages {
		if m.Person == nil && !m.At.After(f.now()) {
			out = append(out, *m)
		}
	}
	slices.SortStableFunc(out, func(a, b Message) int { return a.At.Compare(b.At) })
	return out
}

func (f *Fake) store(place chat.Place, m Message, late time.Duration) *Message {
	f.next++
	m.ID, m.At, m.Place = fmt.Sprintf("m%04d", f.next), f.now().Add(late), place
	if place.Thread == "" {
		m.Place.Thread = m.ID
	}
	f.messages = append(f.messages, &m)
	return &m
}

func (f *Fake) find(id string) *Message {
	if i := slices.IndexFunc(f.messages, func(m *Message) bool { return m.ID == id }); i >= 0 {
		return f.messages[i]
	}
	return nil
}

// settle makes the changes that are due, in the order in which they reach the service.
func (f *Fake) settle() {
	slices.SortStableFunc(f.changes, func(a, b change) int { return a.at.Compare(b.at) })
	for len(f.changes) > 0 && !f.changes[0].at.After(f.now()) {
		if m := f.find(f.changes[0].id); m != nil {
			m.Post = f.changes[0].post
		}
		f.changes = f.changes[1:]
	}
}

// begin takes the next fault of method. When stop is true, the call ends with r and does nothing.
func (f *Fake) begin(ctx context.Context, method string) (fault Fault, r chat.Result, stop bool) {
	f.mu.Lock()
	f.calls[method]++
	fault = f.always[method]
	if left := f.once[method]; len(left) > 0 {
		fault, f.once[method] = left[0], left[1:]
	}
	f.mu.Unlock()
	if fault.Hold != nil {
		<-fault.Hold
	}
	if ctx.Err() != nil {
		return fault, chat.Result{Outcome: chat.Later, Reason: chat.Expired}, true
	}
	return fault, fault.Result, fault.Result.Outcome != ""
}

func (fault Fault) end() chat.Result {
	if fault.Lost || fault.Late > 0 {
		return chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}
	}
	return chat.Result{Outcome: chat.Done}
}

func (f *Fake) Settle() time.Duration { return Settles }

// Post stores call.Post. Each message of a post takes a fault of its own.
func (f *Fake) Post(ctx context.Context, call chat.PostCall, have []string) (out chat.Posted) {
	f.mu.Lock()
	parts := [][]chat.Part{call.Post.Parts}
	if f.split > 0 {
		parts = slices.Collect(slices.Chunk(call.Post.Parts, f.split))
	}
	f.mu.Unlock()
	out.Outcome = chat.Done
	for _, part := range parts[min(len(have), len(parts)):] {
		fault, r, stop := f.begin(ctx, "Post")
		if stop {
			out.Result = r
			return out
		}
		f.mu.Lock()
		shown := call.Post
		shown.Parts = part
		m := f.store(call.Place, Message{Key: call.Post.Key, Run: call.Post.Run, Answers: call.Post.Answers, Post: shown}, fault.Late)
		f.mu.Unlock()
		if out.Result = fault.end(); out.Outcome != chat.Done {
			return out
		}
		out.Messages = append(out.Messages, m.ID)
	}
	return out
}

func (f *Fake) Change(ctx context.Context, call chat.ChangeCall) chat.Result {
	fault, r, stop := f.begin(ctx, "Change")
	if stop {
		return r
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.find(call.Message) == nil {
		return chat.Result{Outcome: chat.Refused, Reason: chat.Gone}
	}
	f.changes = append(f.changes, change{f.now().Add(fault.Late), call.Message, call.Post})
	return fault.end()
}

func (f *Fake) Tell(ctx context.Context, call chat.TellCall) chat.Result {
	fault, r, stop := f.begin(ctx, "Tell")
	if stop {
		return r
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.store(call.Place, Message{Post: call.Post, To: call.Person}, fault.Late)
	return fault.end()
}

// pageSize is small, so that a test's thread takes several pages.
const pageSize = 3

func (f *Fake) ReadThread(ctx context.Context, call chat.ReadCall) (out chat.Thread) {
	fault, r, stop := f.begin(ctx, "ReadThread")
	if stop {
		return chat.Thread{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Result = fault.end()
	seen := f.now().Add(-f.lag)
	found := false
	for _, m := range f.messages {
		here := m.Place == call.Place || call.Place.Thread == "" && m.Place.Channel == call.Place.Channel && m.Place.Thread == m.ID
		found = found || here
		if !here || m.To != "" || m.At.Before(call.Since) || m.At.After(seen) || m.ID <= call.Cursor {
			continue
		}
		if len(out.Messages) == pageSize {
			out.Next = out.Messages[pageSize-1].ID
			break
		}
		out.Messages = append(out.Messages, m.Message)
	}
	if !found && call.Place.Thread != "" {
		out.Result = chat.Result{Outcome: chat.Refused, Reason: chat.Gone}
	}
	return out
}

func (f *Fake) ReadRun(ctx context.Context, call chat.RunCall) chat.RunRead {
	fault, r, stop := f.begin(ctx, "ReadRun")
	if stop {
		return chat.RunRead{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.runs[call.Run]
	if !ok {
		return chat.RunRead{Outcome: chat.Refused, Reason: chat.Gone}
	}
	return chat.RunRead{Result: fault.end(), Run: run}
}

func (f *Fake) Requests(ctx context.Context, _ chat.RequestsCall) chat.Requests {
	fault, r, stop := f.begin(ctx, "Requests")
	if stop {
		return chat.Requests{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return chat.Requests{Result: fault.end(), Agent: f.agent, Requests: f.requests}
}

// StartRun starts one run for a message, whose title is its input.
func (f *Fake) StartRun(ctx context.Context, call chat.StartCall) chat.Started {
	fault, r, stop := f.begin(ctx, "StartRun")
	if stop {
		return chat.Started{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.started[call.Message]
	key := fmt.Sprint(call.Namespace, call.Workflow, call.Input)
	if open := f.open[key]; id == "" && f.keyed && open != "" && f.runs[open].Close == nil {
		return chat.Started{Result: fault.end(), Run: inbox.Started{ID: open, AlreadyOpen: true}}
	}
	if id == "" {
		id = fmt.Sprintf("run/%s/%s/%s-%d", call.Namespace, call.Workflow, call.Place.Channel, len(f.started)+1)
		f.started[call.Message], f.open[key] = id, id
		f.starts = append(f.starts, id)
		var run inbox.RunDetail
		run.ID, run.Workflow, run.Status = id, call.Workflow, string(engine.ExecutionRunning)
		run.Title = fmt.Sprint(call.Input)
		f.runs[id] = run
	}
	return chat.Started{Result: fault.end(), Run: inbox.Started{ID: id}}
}

func talk(place chat.Place, run string) string {
	if run != "" {
		return run
	}
	return place.Channel + "/" + place.Thread
}

// send is the number of message among those sent to key, which has each once.
func (f *Fake) send(key, message string) int {
	i := slices.Index(f.sent[key], message)
	if i < 0 {
		i = len(f.sent[key])
		f.sent[key] = append(f.sent[key], message)
	}
	return i + 1
}

func (f *Fake) ask(place chat.Place, run, person, message, text string) int {
	key := talk(place, run)
	n := f.send("turns of "+key, message)
	if n > len(f.turns[key]) {
		f.turns[key] = append(f.turns[key], engine.Turn{N: n, From: person, At: f.now(), Text: text, State: engine.TurnWaiting})
	}
	return n
}

func (f *Fake) MessageRun(ctx context.Context, call chat.RunMessageCall) (out chat.RunMessaged) {
	fault, r, stop := f.begin(ctx, "MessageRun")
	if stop {
		return chat.RunMessaged{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Result = fault.end()
	out.Sent.ID = call.Message
	run := f.runs[call.Run]
	open := run.Current().Discussed()
	switch {
	case slices.Contains(f.sent[call.Run], call.Message):
	case run.Close != nil || run.Stopping:
		return chat.RunMessaged{Outcome: chat.Refused, Reason: chat.Over}
	case call.Approval != "" && call.Approval != open:
		return chat.RunMessaged{Outcome: chat.Refused, Reason: chat.ApprovalOver}
	case call.Answer && run.Agent != "" && open != "":
		out.Sent.Held = open
	default:
		run.Messages++
		run.Unread++
		f.runs[call.Run] = run
	}
	if out.Sent.Held == "" {
		out.Sent.Number = f.send(call.Run, call.Message)
		f.texts[call.Message] = cmp.Or(f.texts[call.Message], call.Text)
	}
	if call.Answer && run.Agent != "" {
		out.Sent.Turn = f.ask(call.Place, call.Run, call.Person, call.Message, call.Text)
	}
	return out
}

func (f *Fake) MessageAgent(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged {
	fault, r, stop := f.begin(ctx, "MessageAgent")
	if stop {
		return chat.AgentMessaged{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return chat.AgentMessaged{Result: fault.end(), Turn: f.ask(call.Place, "", call.Person, call.Message, call.Text)}
}

func (f *Fake) ReadTurns(ctx context.Context, call chat.TurnsCall) (out chat.Turns) {
	fault, r, stop := f.begin(ctx, "ReadTurns")
	if stop {
		return chat.Turns{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Result = fault.end()
	turns := f.turns[talk(call.Place, call.Run)]
	out.Conversation.Turns = slices.Clone(turns[min(call.After, len(turns)):])
	return out
}
