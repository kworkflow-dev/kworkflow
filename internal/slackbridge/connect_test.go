package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// member is what Slack's users.info gives a bot for a member of the workspace with a confirmed address.
// Slack leaves out is_stranger for a member.
func member(address string) map[string]any {
	return map[string]any{"team_id": "T1", "deleted": false, "is_bot": false, "is_restricted": false, "is_ultra_restricted": false,
		"is_email_confirmed": true, "profile": map[string]any{"email": address}}
}

// server is a server whose /v1/connect gives name for the address jane@example.com, as a record's would.
type directory struct {
	mu      sync.Mutex
	asked   []string // the account header and the address of each call
	by      map[string]string
	refused int
}

func (d *directory) calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.asked)
}

func (d *directory) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var in struct{ Address string }
	body, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(body, &in)
	d.mu.Lock()
	d.asked = append(d.asked, r.Header.Get(inbox.AccountHeader)+" "+in.Address)
	name, ok := d.by[in.Address]
	d.mu.Unlock()
	if !ok || r.URL.Path != "/v1/connect" {
		w.Header().Set(httpx.ReasonHeader, inbox.NoRecord)
		w.WriteHeader(http.StatusForbidden)
		return
	}
	writeJSON(w, map[string]string{"name": name})
}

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
	c.b = &apis{slack: c.fs.web(), inbox: &Inbox{URL: srv.URL, TokenFile: tokenFile(t), HTTP: srv.Client()}, config: Config{ConnectByEmail: true},
		logger: slog.New(slog.NewJSONHandler(c.log, nil))}
	return c
}

func (c *connecting) say(t *testing.T, team, user string) string {
	t.Helper()
	return c.b.unknown(t.Context(), team, user, runUnmapped)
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
		c.b.config.ConnectByEmail = false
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
	c.b.tried.Clear()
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
	c.b.tried.Store(account("T1/UOTHER"), time.Now().Add(-triedFor-time.Second))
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
		require.Equal(t, runUnmapped, c.say(t, "T1", "ULIMIT"))
	}
	require.Equal(t, before+1, c.fs.Methods["users.info"], "one call that Slack limited, and no more")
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
	p     *wholePath
	by    map[string]string // address to the user of a record
	name  string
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
	next[account] = record(user, account)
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
	p.fs.SetUser("UDORA", member("dora@example.com"))
	p.fs.SetUser("UEMMA", member("emma@example.com"))
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	run, task := p.shipIt("for-dora", fromGitHub, "dora")

	p.pressAs("UDORA", task, "Approve")
	p.soon("the note", func() bool { return p.told("UDORA", doraConnected) == 1 })
	p.stillOpen(run.GetID())
	require.Equal(t, 0, p.told("UDORA", runUnmapped))
	require.Equal(t, "You are *dora* in kworkflow. You are in no group. Your accounts: Slack T1/UDORA. I know this from your Person record.", p.whoami("UDORA"))

	// Somebody whose address no pushed person has reads today's note, from a click and from a command, once for both.
	p.pressAs("UEMMA", task, "Approve")
	p.soon("today's note", func() bool { return p.told("UEMMA", runUnmapped) == 1 })
	require.Equal(t, runUnmapped, p.command("UEMMA", "runs"))
	require.EqualValues(t, 1, c.calls.Load()-1, "the server heard of her once, after it heard of Dora")
	p.stillOpen(run.GetID())

	// A command connects too, and so does whoami.
	p.fs.SetUser("UFAY", member("fay@example.com"))
	c.by["fay@example.com"] = "fay"
	require.Equal(t, doraConnected, p.command("UFAY", "runs"))
	p.fs.SetUser("UGUS", member("gus@example.com"))
	c.by["gus@example.com"] = "gus"
	require.Equal(t, doraConnected, p.whoami("UGUS"))
}
