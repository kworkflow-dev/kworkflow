package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/cache"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// member is what Slack's users.info gives a bot for a member of the workspace with a confirmed address.
// Slack leaves out is_stranger for a member.
func member(address string) map[string]any {
	return map[string]any{"team_id": "T1", "deleted": false, "is_bot": false, "is_restricted": false, "is_ultra_restricted": false,
		"is_email_confirmed": true, "name": strings.Split(address, "@")[0], "profile": map[string]any{"email": address}}
}

// server is a server whose /v1/connect gives name for the address jane@example.com, as a record's would.
type directory struct {
	mu    sync.Mutex
	asked []string // the account header and the address of each call
	by    map[string]string
	delay time.Duration // how long a call waits before it answers
	// offers has the server give a link, numbered by the call, to an address that no record has, as one that runs with links does.
	offers bool
	named  []string // the handle and the workspace of each call
	// listed is the account header of the account that a record lists now, if any.
	listed string
}

func (d *directory) list(account string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.listed = account
}

func (d *directory) calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.asked)
}

func (d *directory) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var in struct{ Address, Handle, Workspace string }
	body, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(body, &in)
	d.mu.Lock()
	d.asked = append(d.asked, r.Header.Get(inbox.AccountHeader)+" "+in.Address)
	d.named = append(d.named, in.Handle+" in "+in.Workspace)
	name, ok := d.by[in.Address]
	delay, link, listed := d.delay, d.offers && in.Handle != "", d.listed != "" && d.listed == r.Header.Get(inbox.AccountHeader)
	n := len(d.asked)
	d.mu.Unlock()
	select {
	case <-time.After(delay):
	case <-r.Context().Done():
		return
	}
	if listed && r.URL.Path == "/v1/admitted" {
		writeJSON(w, inbox.Admitted{Identity: inbox.Identity{User: "kim"}, Source: inbox.SourceRecord})
		return
	}
	if !ok && link && r.URL.Path == "/v1/connect" {
		writeJSON(w, map[string]string{"url": fmt.Sprintf(linkFor, n)})
		return
	}
	if !ok || r.URL.Path != "/v1/connect" {
		w.Header().Set(httpx.ReasonHeader, inbox.NoRecord)
		w.WriteHeader(http.StatusForbidden)
		return
	}
	writeJSON(w, map[string]string{"name": name})
}

// linkFor is the link that the n-th call gets. Its secret part must show in no log, span or metric.
const linkFor = "https://inbox.example.com/?link=kw1.secret%d"

type connecting struct {
	b   *apis
	fs  *fakeSlack
	dir *directory
	log *lockedBuffer
}

func newConnecting(t *testing.T, scopes ...string) *connecting {
	t.Helper()
	c := &connecting{fs: newFakeSlack(t), dir: &directory{by: map[string]string{"jane@example.com": "Jane Doe"}}, log: &lockedBuffer{}}
	if len(scopes) > 0 {
		c.fs.Scopes = scopes
	}
	srv := httptest.NewServer(c.dir)
	t.Cleanup(srv.Close)
	c.b = &apis{slack: c.fs.web(), inbox: &Inbox{URL: srv.URL, TokenFile: tokenFile(t), HTTP: srv.Client()}, config: Config{Connect: true}, tried: cache.NewLRUExpireCache(maxTried),
		logger: slog.New(slog.NewJSONHandler(c.log, nil))}
	return c
}

func (c *connecting) say(t *testing.T, team, user string) string {
	t.Helper()
	text, blocks := c.b.unknown(t.Context(), team, user, runUnmapped)
	require.Empty(t, blocks, "a note without a link has no button")
	return text
}

const connectedFor = "I've connected your Slack account. In kworkflow you are *Jane Doe*. If that's you, ask me again. If not, tell an operator, and don't use me until then."

// TestAnAccountIsConnectedByItsConfirmedAddress has the bridge ask Slack for the address, and the server connect it.
func TestAnAccountIsConnectedByItsConfirmedAddress(t *testing.T) {
	c := newConnecting(t)
	c.fs.SetUser("UJANE", member("jane@example.com"))
	before := metricstest.Value(t, "kw_slack_connect_total", map[string]string{"outcome": "connected"})
	require.Equal(t, connectedFor, c.say(t, "T1", "UJANE"))
	require.Equal(t, []string{"slack:T1/UJANE jane@example.com"}, c.dir.asked)
	require.EqualValues(t, 1, metricstest.Value(t, "kw_slack_connect_total", map[string]string{"outcome": "connected"})-before)
	// The bridge takes the account for known at once, so that "ask me again" within seconds works.
	p, known := c.b.known.Load(account("T1/UJANE"))
	require.True(t, known)
	require.True(t, p.(lookup).known)
	require.NotContains(t, c.log.String(), "jane@example.com")
}

// TestWhatSlackSaysOfAMemberDecides has each flag of users.info keep an account from connecting.
func TestWhatSlackSaysOfAMemberDecides(t *testing.T) {
	flag := func(key string, value any) func(map[string]any) {
		return func(u map[string]any) { u[key] = value }
	}
	for what, change := range map[string]func(map[string]any){
		"deleted":                flag("deleted", true),
		"a bot":                  flag("is_bot", true),
		"a guest":                flag("is_restricted", true),
		"a single-channel guest": flag("is_ultra_restricted", true),
		"a stranger":             flag("is_stranger", true),
		"another workspace":      flag("team_id", "T2"),
		"no workspace":           func(u map[string]any) { delete(u, "team_id") },
		"no confirmation":        func(u map[string]any) { delete(u, "is_email_confirmed") },
		"an unconfirmed address": flag("is_email_confirmed", false),
		"no address":             flag("profile", map[string]any{}),
		"an empty address":       flag("profile", map[string]any{"email": ""}),
	} {
		t.Run(what, func(t *testing.T) {
			c := newConnecting(t)
			u := member("jane@example.com")
			change(u)
			c.fs.SetUser("UJANE", u)
			require.Equal(t, runUnmapped, c.say(t, "T1", "UJANE"))
			require.Zero(t, c.dir.calls(), "the server hears nothing of it")
		})
	}
	t.Run("a missing is_stranger is no stranger", func(t *testing.T) {
		c := newConnecting(t)
		u := member("jane@example.com")
		_, has := u["is_stranger"]
		require.False(t, has)
		c.fs.SetUser("UJANE", u)
		require.Equal(t, connectedFor, c.say(t, "T1", "UJANE"))
	})
	t.Run("an account of another workspace costs no call", func(t *testing.T) {
		c := newConnecting(t)
		c.fs.SetUser("UJANE", member("jane@example.com"))
		require.Equal(t, runUnmapped, c.say(t, "T2", "UJANE"))
		require.Zero(t, c.fs.Methods["users.info"])
		require.Zero(t, c.dir.calls())
	})
	t.Run("without the setting nothing is asked", func(t *testing.T) {
		c := newConnecting(t)
		c.b.config.Connect = false
		c.fs.SetUser("UJANE", member("jane@example.com"))
		require.Equal(t, runUnmapped, c.say(t, "T1", "UJANE"))
		require.Zero(t, c.fs.Methods["users.info"])
	})
}

// TestAMissingScopeIsSaidOnce has the bridge log what to add, and tell the person what it told them before.
func TestAMissingScopeIsSaidOnce(t *testing.T) {
	c := newConnecting(t, "chat:write")
	c.fs.SetUser("UJANE", member("jane@example.com"))
	require.Equal(t, runUnmapped, c.say(t, "T1", "UJANE"))
	c.b.tried.RemoveAll(func(any) bool { return true })
	require.Equal(t, runUnmapped, c.say(t, "T1", "UJANE"))
	require.Equal(t, 1, strings.Count(c.log.String(), "Add the scopes users:read and users:read.email"), c.log.String())

	// With users:read alone Slack answers, and leaves out the address.
	c = newConnecting(t, "chat:write", "users:read")
	c.fs.SetUser("UJANE", member("jane@example.com"))
	require.Equal(t, runUnmapped, c.say(t, "T1", "UJANE"))
	require.Contains(t, c.log.String(), "the app may lack the scope users:read.email")
	require.Zero(t, c.dir.calls())
}

// TestAnAccountThatIsNotConnectedCostsOneCall has a person who writes ten times cost one call to Slack and one to the
// server, until triedFor is over.
func TestAnAccountThatIsNotConnectedCostsOneCall(t *testing.T) {
	c := newConnecting(t)
	c.fs.SetUser("UOTHER", member("other@example.com"))
	for range 10 {
		require.Equal(t, runUnmapped, c.say(t, "T1", "UOTHER"))
	}
	require.Equal(t, 1, c.fs.Methods["users.info"])
	require.Equal(t, 1, c.dir.calls())
	c.b.tried.Remove(account("T1/UOTHER"))
	require.Equal(t, runUnmapped, c.say(t, "T1", "UOTHER"))
	require.Equal(t, 2, c.fs.Methods["users.info"])

	// Slack's limit counts as a try too.
	c.fs.SetUser("ULIMIT", member("jane@example.com"))
	c.fs.Broken = func(method string, w http.ResponseWriter, _ *http.Request) bool {
		if method == "users.info" {
			fakeslack.TooMany(w)
		}
		return method == "users.info"
	}
	before := c.fs.Methods["users.info"]
	for range 5 {
		require.Equal(t, tryAgain, c.say(t, "T1", "ULIMIT"))
	}
	require.Equal(t, before+1, c.fs.Methods["users.info"], "one call that Slack limited, and no more")
	require.Contains(t, c.log.String(), `"account":"T1/ULIMIT"`, "the log says whose account it was")
	require.NotContains(t, c.log.String(), "jane@example.com", "and never the address")
}

// TestACancelledFirstCallerCostsNobodyTheAnswer has the caller that started the try give up while it runs. It leaves at
// once, and the caller that joined gets the answer.
func TestACancelledFirstCallerCostsNobodyTheAnswer(t *testing.T) {
	c := newConnecting(t)
	c.fs.SetUser("UJANE", member("jane@example.com"))
	gate, reached := make(chan struct{}), make(chan struct{}, 2)
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	c.fs.Broken = func(method string, _ http.ResponseWriter, _ *http.Request) bool {
		if method == "users.info" {
			reached <- struct{}{}
			<-gate
		}
		return false
	}
	before := selecting()
	first, cancel := context.WithCancel(t.Context())
	left := make(chan bool)
	go func() { left <- c.b.connect(first, "T1", "UJANE").outcome == didConnect }()
	<-reached
	joinedCaller := make(chan string, 1)
	go func() { joinedCaller <- c.say(t, "T1", "UJANE") }()
	joined(t, before+2)
	cancel()
	require.False(t, <-left)
	release()
	require.Equal(t, connectedFor, <-joinedCaller)
	require.Equal(t, 1, c.fs.Methods["users.info"])
}

// TestATryThatRanOutOfTimeIsAskedAgain has a server that links the account answer after what Slack left of the try, which
// still connects, and a server that answers after its own limit, which isn't a no that the bridge remembers.
func TestATryThatRanOutOfTimeIsAskedAgain(t *testing.T) {
	slack, server := slackWithin, serverWithin
	t.Cleanup(func() { slackWithin, serverWithin = slack, server })
	c := newConnecting(t)
	c.fs.SetUser("UJANE", member("jane@example.com"))
	slackWithin, serverWithin = testutil.Scale(time.Second), testutil.Scale(20*time.Second)
	c.dir.delay = testutil.Scale(1500 * time.Millisecond)
	require.Equal(t, connectedFor, c.say(t, "T1", "UJANE"), "the server's time isn't Slack's")

	c.fs.SetUser("UOTHER", member("other@example.com"))
	c.dir.by["other@example.com"] = "Other"
	serverWithin = testutil.Scale(300 * time.Millisecond)
	c.dir.delay = testutil.Scale(5 * time.Second)
	require.Equal(t, tryAgain, c.say(t, "T1", "UOTHER"))
	c.dir.mu.Lock()
	c.dir.delay = 0
	c.dir.mu.Unlock()
	require.Equal(t, strings.ReplaceAll(connectedFor, "Jane Doe", "Other"), c.say(t, "T1", "UOTHER"), "the next message asks again")
}

// TestOneTryServesEveryWaitingCall has many messages of one account wait for one call to Slack and one to the server,
// while another account's try goes on beside it, and has a waiter that gave up leave at once.
func TestOneTryServesEveryWaitingCall(t *testing.T) {
	c := newConnecting(t)
	c.fs.SetUser("UJANE", member("jane@example.com"))
	c.fs.SetUser("UOTHER", member("other@example.com"))
	gate, reached := make(chan struct{}), make(chan struct{}, 8)
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release) // so that a failed test doesn't leave the fake Slack waiting
	c.fs.Broken = func(method string, _ http.ResponseWriter, _ *http.Request) bool {
		if method == "users.info" {
			reached <- struct{}{}
			<-gate
		}
		return false
	}
	var wg sync.WaitGroup
	said := make([]string, 5)
	before := selecting()
	for i := range said {
		wg.Go(func() { said[i] = c.say(t, "T1", "UJANE") })
	}
	<-reached
	joined(t, before+5)
	other := make(chan string, 1)
	go func() { other <- c.say(t, "T1", "UOTHER") }()
	select {
	case <-reached:
	case <-time.After(testutil.Scale(10 * time.Second)):
		t.Fatal("a try for another account waits for the first")
	}
	left, cancel := context.WithCancel(t.Context())
	done := make(chan bool)
	go func() { done <- c.b.connect(left, "T1", "UJANE").outcome == didConnect }()
	joined(t, before+7)
	cancel()
	select {
	case ok := <-done:
		require.False(t, ok)
	case <-time.After(testutil.Scale(10 * time.Second)):
		t.Fatal("a waiter that gave up stays")
	}
	release()
	wg.Wait()
	require.Equal(t, runUnmapped, <-other)
	for _, got := range said {
		require.Equal(t, connectedFor, got)
	}
	require.Equal(t, 2, c.fs.Methods["users.info"], "one call for each account")
	require.Equal(t, 2, c.dir.calls())
}

// TestOnlyAnUnmappedNoteTriesToConnect has the chat service connect an account for the note that says nobody lists it,
// and for no other note to a person.
func TestOnlyAnUnmappedNoteTriesToConnect(t *testing.T) {
	c := newConnecting(t)
	c.fs.SetUser("UJANE", member("jane@example.com"))
	c.b.config.Agents = map[string]Agent{"C1": {Namespace: "team-a", Name: "w"}}
	ch := &Chat{c.b}
	place := chatPlace(c.fs.Add(fakeslack.Post{Channel: "C1", User: "UJANE", Text: "hi", Bot: fakeslack.Human}))
	ch.Tell(t.Context(), chatTell(place, false))
	require.Zero(t, c.fs.Methods["users.info"], "a note that isn't about an unknown account")
	require.Zero(t, c.dir.calls())
	ch.Tell(t.Context(), chatTell(place, true))
	require.Equal(t, 1, c.fs.Methods["users.info"])
	require.Equal(t, 1, c.dir.calls())
	told := c.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postEphemeral" && strings.Contains(q.Text, "you are *Jane Doe*")
	})
	require.Len(t, told, 1)
}

// TestAConnectedNameCantMarkUpAMessage has what a push gave as a name show as text.
func TestAConnectedNameCantMarkUpAMessage(t *testing.T) {
	c := newConnecting(t)
	c.dir.by["jane@example.com"] = "<!channel> <@UADMIN> https://evil.example/x :tada:"
	c.fs.SetUser("UJANE", member("jane@example.com"))
	said := c.say(t, "T1", "UJANE")
	require.Contains(t, said, "&lt;!channel&gt; &lt;@UADMIN&gt;")
	require.NotContains(t, said, "<")
	require.Equal(t, said, fmt.Sprintf(connectedNote, escape("<!channel> <@UADMIN> https://evil.example/x :tada:")))
}

// byAddress is the server's connector in a whole path: it adds the account to the record of the person whose address it
// is, and says their name.
type byAddress struct {
	p    *wholePath
	by   map[string]string // address to the user of a record
	name string
	// extra are the accounts that each connected record lists besides the Slack one.
	extra []v1alpha1.Account
	mu    sync.Mutex
	calls atomic.Int32
}

func (c *byAddress) Connect(_ context.Context, account v1alpha1.Account, address string) (string, bool, error) {
	c.calls.Add(1)
	user, ok := c.by[address]
	if !ok {
		return "", false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next := map[v1alpha1.Account]people.Answer{}
	if now := c.p.accounts.Load(); now != nil {
		maps.Copy(next, *now)
	}
	next[account] = record(user, append([]v1alpha1.Account{account}, c.extra...)...)
	c.p.accounts.Store(&next)
	return c.name, true, nil
}

func (p *wholePath) connectsBy(address, user string) *byAddress {
	p.connectByEmail = true
	c := &byAddress{p: p, by: map[string]string{address: user}, name: "Dora"}
	p.inbox.Connector = c
	return c
}

const doraConnected = "I've connected your Slack account. In kworkflow you are *Dora*. If that's you, ask me again. If not, tell an operator, and don't use me until then."

// TestAFirstMessageOnlyConnects has a person with no record write to the bot in a thread. They hear whom the bridge
// connected, and the message starts nothing: not at once, not after its writer edits it, not after the thread reads
// its messages again. Their next message is a request, and the agent has the first one as context.
func TestAFirstMessageOnlyConnects(t *testing.T) {
	p := newWholePath(t)
	p.connectsBy("dora@example.com", "dora")
	p.fs.SetUser("UDORA", member("dora@example.com"))
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	bot := "<@" + fakeslack.BotUser + "> "

	p.ready.Store(true)
	root := p.sayIn("CTALK", "", "UDORA", bot+"why is it red?")
	p.untilAcked(root)
	p.soon("the note", func() bool { return p.told("UDORA", doraConnected) == 1 })

	// Her edit comes after she is connected, and so does a read of what she wrote.
	was := p.fs.Sent(func(q fakeslack.Post) bool { return q.TS == root.ts })[0]
	p.fs.Mu.Lock()
	for i := range p.fs.Posts {
		if p.fs.Posts[i].TS == root.ts {
			p.fs.Posts[i].Text, p.fs.Posts[i].More = bot+"why is it blue?", map[string]any{"edited": map[string]any{"user": "UDORA", "ts": "1900000000.000000"}}
		}
	}
	p.fs.Mu.Unlock()
	now := fakeslack.Message(p.fs.Sent(func(q fakeslack.Post) bool { return q.TS == root.ts })[0], false)
	edit := map[string]any{"type": "event_callback", "team_id": "T1", "event": map[string]any{"type": "message", "subtype": "message_changed", "channel": "CTALK",
		"ts": "1900000000.000100", "message": now, "previous_message": fakeslack.Message(was, false)}}
	changed := humanSaid{envelope: p.fs.Send("events_api", edit), payload: edit}
	p.untilAcked(changed)
	for range 2 {
		looked := p.looks()
		p.bridge.gaps.now()
		p.eventually("a look at the threads", func() bool { return p.looks() > looked })
	}
	require.Empty(t, p.agent.Opens(), "no message of hers reached the agent")
	require.Empty(t, p.in(root.ts, "The budget test fails."), "the agent said nothing in the thread")
	require.Equal(t, 1, p.told("UDORA", doraConnected), "she heard it once")
	require.Equal(t, 0, p.told("UDORA", runUnmapped), "and nothing else")

	// She asks again, and now it is a request.
	again := p.sayIn("CTALK", root.ts, "UDORA", bot+"and now?")
	p.untilAcked(again)
	p.soon("the agent's turn", func() bool { return len(p.agent.Opens()) == 1 })
	require.Contains(t, fmt.Sprint(p.agent.Opens()[0]), "and now?")
	p.soon("its answer", func() bool { return len(p.in(root.ts, "The budget test fails.")) == 1 })
	require.Equal(t, 1, p.told("UDORA", doraConnected))
}

// TestAClickAndACommandOnlyConnect have a person with no record press Approve, and then use /kw. The press approves
// nothing, and they hear whom the bridge connected. Without the setting they read today's note.
func TestAClickAndACommandOnlyConnect(t *testing.T) {
	p := newWholePath(t)
	c := p.connectsBy("dora@example.com", "dora")
	c.extra = []v1alpha1.Account{githubID("1")} // so that the engine lets her approve, when she asks again
	p.fs.SetUser("UDORA", member("dora@example.com"))
	p.fs.SetUser("UEMMA", member("emma@example.com"))
	var approvals atomic.Int32
	inner := p.server
	p.server = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/tasks/respond" {
			approvals.Add(1)
		}
		inner.ServeHTTP(w, r)
	})
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	run, task := p.shipIt("for-dora", fromGitHub, "dora")

	p.pressAs("UDORA", task, "Approve")
	p.soon("the note", func() bool { return p.told("UDORA", doraConnected) == 1 })
	p.stillOpen(run.GetID())
	require.Zero(t, approvals.Load(), "the click went no further than the connect")
	require.Equal(t, 0, p.told("UDORA", runUnmapped))
	require.Equal(t, "You are *dora* in kworkflow. You are in no group. Your accounts: GitHub user ID 1, Slack T1/UDORA. I know this from your Person record.", p.whoami("UDORA"))

	// Somebody whose address no pushed person has reads today's note, from a click and from a command, once for both.
	p.pressAs("UEMMA", task, "Approve")
	p.soon("today's note", func() bool { return p.told("UEMMA", runUnmapped) == 1 })
	require.Equal(t, runUnmapped, p.command("UEMMA", "runs"))
	require.EqualValues(t, 1, c.calls.Load()-1, "the server heard of her once, after it heard of Dora")
	p.stillOpen(run.GetID())

	// A reply in the run's thread from somebody with no record connects too, and is no message to the run.
	p.fs.SetUser("UHAL", member("hal@example.com"))
	c.by["hal@example.com"] = "hal"
	thread := cmp.Or(task.Thread, task.TS)
	p.untilAcked(p.sayIn("CREVIEW", thread, "UHAL", "looks fine to me"))
	p.soon("a note to a writer in a run's thread", func() bool { return p.told("UHAL", doraConnected) == 1 })
	require.Equal(t, 0, p.told("UHAL", runUnmapped))

	// A command connects too, and so does whoami.
	p.fs.SetUser("UFAY", member("fay@example.com"))
	c.by["fay@example.com"] = "fay"
	require.Equal(t, doraConnected, p.command("UFAY", "runs"))
	p.fs.SetUser("UGUS", member("gus@example.com"))
	c.by["gus@example.com"] = "gus"
	require.Equal(t, doraConnected, p.whoami("UGUS"))

	// Asked again, the same click approves.
	p.pressAs("UDORA", task, "Approve")
	require.NoError(t, run.Get(t.Context(), nil))
	require.EqualValues(t, 1, approvals.Load())
}

func chatPlace(thread string) chat.Place {
	return chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: thread}
}

func chatTell(place chat.Place, unmapped bool) chat.TellCall {
	return chat.TellCall{Place: place, Person: "UJANE", Post: chat.Post{Key: "note/1", Parts: []chat.Part{lineOf("I can't match your account.")}}, Unmapped: unmapped}
}

// selecting is how many goroutines wait in the select of connect for a try to end. A caller that is there has joined the
// try, and nothing else shows that (TestOneTryServesEveryWaitingCall).
func selecting() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	waiting := 0
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(g, " [select") && strings.Contains(g, "(*apis).connect(") {
			waiting++
		}
	}
	return waiting
}

// joined waits until n goroutines in all wait in connect's select.
func joined(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return selecting() >= n }, testutil.Scale(30*time.Second), time.Millisecond, "%d callers to join", n)
}
