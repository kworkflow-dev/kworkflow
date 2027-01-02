// Package chattest has a chat service in memory, with the faults that a thread's workflow must bear.
package chattest

import (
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
	// OnPost, when set, gets each post, change and note that the service stores.
	OnPost func(chat.Post)
	// Starts, when set, changes each run that StartRun starts, as its Workflow would.
	Starts func(*inbox.RunDetail)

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
	agent    agent
	keyed    bool
	runs     map[string]inbox.RunDetail
	started  map[string]string
	// askers has who asked for each run.
	askers   map[string]string
	starts   []string
	open     map[string]string
	clicked  time.Time
	sent     map[string][]string
	texts    map[string]string
	statuses map[chat.Place]string
	// tabs are what each whole channel's tabs show, by key, and bars the links over its message box.
	tabs   map[chat.Place]map[string]Message
	bars   map[chat.Place][]chat.BarLink
	marked map[string]bool
	shown  []string
	// refused are the people whom the server refuses.
	refused map[string]bool
	// discussed are the messages that came while a stage was open that a message ends.
	discussed map[string]bool
	turns     map[string][]engine.Turn
}

var _ chat.Bridge = (*Fake)(nil)

// New returns an empty service whose clock is now, such as the Now of Temporal's test environment.
func New(now func() time.Time) *Fake {
	return &Fake{now: now, once: map[string][]Fault{}, always: map[string]Fault{}, calls: map[string]int{}, runs: map[string]inbox.RunDetail{},
		started: map[string]string{}, askers: map[string]string{}, open: map[string]string{}, sent: map[string][]string{}, texts: map[string]string{}, discussed: map[string]bool{}, turns: map[string][]engine.Turn{}, statuses: map[chat.Place]string{}, tabs: map[chat.Place]map[string]Message{}, bars: map[chat.Place][]chat.BarLink{}, marked: map[string]bool{}, refused: map[string]bool{},
		agent: agent{over: map[string]bool{}, tasks: map[string][]inbox.TaskItem{}, barred: map[string]bool{}}}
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
	return chat.NewClient(f.Bridge(t), Token(t), time.Minute, slog.New(slog.DiscardHandler))
}

// Bridge starts a bridge to f, and returns its URL.
func (f *Fake) Bridge(t testing.TB) string {
	h := &chat.Handler{Bridge: f, Tokens: anyone{}, Worker: worker, Logger: slog.New(slog.DiscardHandler), Now: f.now}
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	return srv.URL
}

// Token is a file with the token that each Bridge takes.
func Token(t testing.TB) string {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(worker), 0o600); err != nil {
		t.Fatal(err)
	}
	return token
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

// Refuse has the server refuse person from now on, or take them again. A read of a thread says so.
func (f *Fake) Refuse(person string, refused bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refused[person] = refused
}

// Offer has the inbox list these requests.
func (f *Fake) Offer(requests ...chat.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = requests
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
	f.Turn(place, run, n, func(turn *engine.Turn) { turn.State, turn.Reply = engine.TurnDone, text })
}

// Turn changes turn n as Reply does.
func (f *Fake) Turn(place chat.Place, run string, n int, change func(*engine.Turn)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(&f.turns[talk(place, run)][n-1])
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
// Stop or an Answer to the channel's agent first. Each press has its own time, because a thread tells one person's
// presses apart by it, and a computer's clock can read the same twice.
func (f *Fake) Click(on Message, person chat.Person, label string) chat.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	button := on.Post.Buttons[slices.IndexFunc(on.Post.Buttons, func(b chat.Button) bool { return b.Label == label })]
	if run, ok := f.runs[button.Value]; ok && button.Action == chat.Stop {
		run.Stopping = true
		f.runs[run.ID] = run
	}
	if button.Action == chat.Answer {
		f.answered(talk(on.Place, ""), button.Answer.Task)
	}
	at := f.now()
	if !at.After(f.clicked) {
		at = f.clicked.Add(time.Microsecond)
	}
	f.clicked = at
	return chat.Event{Kind: chat.Clicked, Place: on.Place, Message: on.Message, Click: &chat.Click{Person: person, At: at, Action: button.Action, Value: button.Value, Answer: button.Answer}}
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

func (f *Fake) stored(p chat.Post) {
	if f.OnPost != nil {
		f.OnPost(p)
	}
}

func (f *Fake) store(place chat.Place, m Message, late time.Duration) *Message {
	f.next++
	m.ID, m.At, m.Place = fmt.Sprintf("m%04d", f.next), f.now().Add(late), place
	if place.Thread == "" {
		m.Place.Thread = m.ID
	}
	f.messages = append(f.messages, &m)
	if m.Person == nil {
		f.stored(m.Post)
	}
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
	for i := len(have); i < len(parts); i++ {
		fault, r, stop := f.begin(ctx, "Post")
		if stop {
			out.Result = r
			return out
		}
		f.mu.Lock()
		shown := call.Post
		shown.Parts = parts[i]
		m := f.store(call.Place, Message{Key: call.Post.Key, Run: call.Post.Run, Answers: call.Post.Answers, Part: i, Post: shown}, fault.Late)
		f.mu.Unlock()
		if out.Result = fault.end(); out.Outcome != chat.Done {
			return out
		}
		out.Messages = append(out.Messages, m.ID)
		f.mu.Lock()
		delete(f.statuses, call.Place)
		f.mu.Unlock()
	}
	return out
}

func (f *Fake) Mark(ctx context.Context, call chat.MarkCall) chat.Result {
	fault, r, stop := f.begin(ctx, "Mark")
	if stop {
		return r
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked[call.Message] = call.On
	return fault.end()
}

func (f *Fake) Marked(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.marked[id]
}

// AllMarked are the IDs of the messages with the bot's mark.
func (f *Fake) AllMarked() (out []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, on := range f.marked {
		if on {
			out = append(out, id)
		}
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
	f.stored(call.Post)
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

// ShowTab shows call.Post in the tab call.Key. Only a whole channel has tabs.
func (f *Fake) ShowTab(ctx context.Context, call chat.TabCall) chat.Result {
	fault, r, stop := f.begin(ctx, "ShowTab")
	if stop {
		return r
	}
	if !call.Place.Whole() {
		return chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tabs[call.Place] == nil {
		f.tabs[call.Place] = map[string]Message{}
	}
	f.tabs[call.Place][call.Key] = Message{Post: call.Post}
	return fault.end()
}

// SetBar shows call.Links over the message box. Only a whole channel has one.
func (f *Fake) SetBar(ctx context.Context, call chat.BarCall) chat.Result {
	fault, r, stop := f.begin(ctx, "SetBar")
	if stop {
		return r
	}
	if !call.Place.Whole() {
		return chat.Result{Outcome: chat.Refused, Reason: chat.Invalid}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bars[call.Place] = call.Links
	return fault.end()
}

// OpenChannel opens the channel "C" + call.Run, the same one each time.
func (f *Fake) OpenChannel(ctx context.Context, call chat.OpenCall) chat.Opened {
	fault, r, stop := f.begin(ctx, "OpenChannel")
	if stop {
		return chat.Opened{Result: r}
	}
	channel := "C" + call.Run
	return chat.Opened{Result: fault.end(), Place: chat.Place{Service: call.Home.Service, Workspace: call.Home.Workspace, Channel: channel, Thread: channel}}
}

func (f *Fake) Status(ctx context.Context, call chat.StatusCall) chat.Result {
	fault, r, stop := f.begin(ctx, "Status")
	if stop {
		return r
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses[call.Place] = call.Text
	if last := len(f.shown) - 1; last < 0 || f.shown[last] != call.Text {
		f.shown = append(f.shown, call.Text)
	}
	return fault.end()
}

// StatusOf is what the thread at place shows while the bot works, and Statuses is what any thread showed, one after
// the other.
func (f *Fake) StatusOf(place chat.Place) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.statuses[place]
}

func (f *Fake) Statuses() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.shown)
}

// pageSize is small, so that a test's thread takes several pages.
const pageSize = 3

// Channel is where Suite posts.
func (f *Fake) Channel() chat.Place {
	return chat.Place{Service: "fake", Workspace: "T1", Channel: "C1"}
}

// Forge gives a person's message the marks of a post, as another bot or a broken bridge could.
func (f *Fake) Forge(id, key, run string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.find(id)
	m.Key, m.Run = key, run
}

// Unmark takes the marks off a post, as a service that shows them late does, until show.
func (f *Fake) Unmark(id string) (show func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.find(id)
	marked := m.Message
	m.Message = chat.Message{ID: m.ID, At: m.At, Text: m.Text, Unmarked: true}
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		m.Message = marked
	}
}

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
		message := m.Message
		message.Refused = message.Person != nil && f.refused[message.Person.ID]
		out.Messages = append(out.Messages, message)
	}
	if !found && call.Place.Thread != "" {
		out.Result = chat.Result{Outcome: chat.Refused, Reason: chat.Gone}
	}
	return out
}
