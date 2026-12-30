package slackbridge

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

var (
	alicesAccount = v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/UALICE"}
	erinsAccount  = v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/UERIN"}
)

func githubID(id string) v1alpha1.Account {
	return v1alpha1.Account{System: v1alpha1.AccountGitHub, ID: id}
}

// record is the answer of a record that lists accounts for user.
func record(user string, accounts ...v1alpha1.Account) people.Answer {
	return people.Answer{Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: accounts}}}
}

// answers has the server's records say answer of account and nothing of any other, and has the bridge forget
// what it heard before.
func (p *wholePath) answers(account v1alpha1.Account, answer people.Answer) {
	p.accounts.Store(&map[v1alpha1.Account]people.Answer{account: answer})
	p.bridge.known.Clear()
}

func erinsRecord() people.Answer {
	erin := record("erin", erinsAccount, githubID("42"))
	erin.Person.Spec.Groups = []v1alpha1.PrincipalName{"ops"}
	return erin
}

// fromGitHub is a run that the GitHub user 583231 started.
var fromGitHub = engine.RunInput{Initiator: "octocat", InitiatorAccounts: []string{"githubID:583231"}, InitiatorSystem: engine.SystemGitHub}

// shipIt starts a run for in's initiator, whose approval takes reviewers and excludes the starter, and returns it
// with its task.
func (p *wholePath) shipIt(name string, in engine.RunInput, reviewers string) (client.WorkflowRun, fakeslack.Post) {
	p.t.Helper()
	wf := &v1alpha1.Workflow{}
	require.NoError(p.t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [`+reviewers+`, watcher], separationOfDuties: excludeInitiator}
  steps:
    - name: ship
      approval: {policy: reviewers, title: "Ship it?"}
`), wf))
	wf.Namespace, wf.Name = "team-a", p.working.Name
	def, err := compiler.Compile(wf, 0)
	require.NoError(p.t, err)
	in.Definition, in.Input = *def, map[string]any{}
	id := "run/team-a/" + p.working.Name + "/" + name
	run, err := p.client.ExecuteWorkflow(p.t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: p.queue}, engine.RunWorkflowName, in)
	require.NoError(p.t, err)
	p.t.Cleanup(func() { _ = p.client.TerminateWorkflow(context.Background(), id, "", "the test is over") })
	var task []fakeslack.Post
	p.soon("the task", func() bool {
		task = p.fs.Sent(func(q fakeslack.Post) bool {
			return q.Method == "chat.postMessage" && strings.Contains(q.Text, "Ship it?")
		})
		return len(task) > 0
	})
	return run, task[0]
}

// told is how many notes with text user got.
func (p *wholePath) told(user, text string) (n int) {
	for _, q := range toldTo(p.fs, user) {
		if strings.Contains(q.Text, text) {
			n++
		}
	}
	return n
}

// stillOpen checks that nobody answered run's task.
func (p *wholePath) stillOpen(run string) {
	p.t.Helper()
	d, err := p.client.DescribeWorkflow(p.t.Context(), run, "")
	require.NoError(p.t, err)
	require.Equal(p.t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, d.Status, "nobody answered")
}

func (p *wholePath) whoami(user string) string { return p.command(user, "whoami") }

func (p *wholePath) command(user, text string) string {
	p.t.Helper()
	before := len(p.fs.CommandReplies())
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ResponseURL = "T1", user, text, "/kw", p.fs.URL+"/response"
	p.bridge.HandleCommand(p.t.Context(), cmd)
	replies := p.fs.CommandReplies()
	require.Len(p.t, replies, before+1)
	return replies[before]
}

// TestARecordAloneIsEnough has erin, whom slack.people doesn't name, click on a task. With no record she reads
// that kworkflow can't match her account. With a record that lists her Slack account, the click approves, the server
// stores her message to the bot under the record's name, and whoami tells her the record's name, groups and accounts
// and that they come from the record.
func TestARecordAloneIsEnough(t *testing.T) {
	onBothTransports(t, func(t *testing.T, p *wholePath) {
		defer p.serve()()
		bridge, stopBridge := p.connect()
		defer stopBridge()
		defer p.work(bridge)()
		run, task := p.shipIt("for-erin", fromGitHub, "erin")

		p.pressAs("UERIN", task, "Approve")
		p.soon("words about no match", func() bool { return p.told("UERIN", runUnmapped) > 0 })
		require.Equal(t, "I don't know you yet. Ask an operator for a Person record with your Slack account, `T1/UERIN`.", p.whoami("UERIN"))

		says := func(status int) {
			p.bridge.known.Clear()
			p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == "/v1/admitted" {
					w.WriteHeader(status)
				}
				return r.URL.Path == "/v1/admitted"
			}))
		}
		says(http.StatusServiceUnavailable)
		require.Equal(t, runUnmapped, p.command("UERIN", "runs"), "she passes without an answer, and hears the server's refusal in my words")
		require.Equal(t, "I can't tell right now, because kworkflow doesn't answer me. Try again in a minute.", p.whoami("UERIN"))
		says(http.StatusForbidden)
		require.Equal(t, "I'm not allowed to look you up. Ask an operator to check my access to kworkflow.", p.whoami("UALICE"))
		p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/v1/admitted" {
				_, _ = w.Write([]byte(`{"user": "bridge", "source": "sign-in"}`))
			}
			return r.URL.Path == "/v1/admitted"
		}))
		require.Equal(t, "I can't tell what kworkflow knows about you. Ask an operator whether the server is as new as I am.", p.whoami("UALICE"))
		p.broken.Store(nil)
		p.answers(erinsAccount, people.Answer{Refused: "the Person erin is suspended"})
		require.Equal(t, "I can't act for you right now. Ask an operator to check your kworkflow account.", p.whoami("UERIN"))

		p.answers(erinsAccount, erinsRecord())
		require.Equal(t, "You are *erin* in kworkflow. You are in these groups: ops. Your accounts: GitHub user ID 42, Slack T1/UERIN. I know this from your Person record.", p.whoami("UERIN"))
		require.Equal(t, "You are *alice* in kworkflow. You are in no group. Your accounts: Slack T1/UALICE. I know this from your Person record.", p.whoami("UALICE"))
		require.Equal(t, "I don't know you yet. Ask an operator for a Person record with your Slack account, `T1/UDORA`.", p.whoami("UDORA"), "she is only in slack.people")
		p.pressAs("UDORA", task, "Approve")
		p.soon("the same for what she does", func() bool { return p.told("UDORA", runUnmapped) > 0 })
		p.pressAs("UERIN", task, "Approve")
		require.NoError(t, run.Get(t.Context(), nil))
		require.Contains(t, p.command("UERIN", "runs"), "runs, newest first", "the server takes the record's name from the bridge")

		asked := p.say("", "UERIN", "<@"+fakeslack.BotUser+"> ship 901")
		p.untilAcked(asked)
		p.eventually("her message, stored under the record's name", func() bool {
			return strings.Contains(p.logs.String(), `"kind":"message","outcome":"stored","reason":"","source":"record"`)
		})
		require.NotContains(t, p.logs.String(), "not allowed to act for", "her click reached the thread too")
	})
}

// TestAReadNamesAWriterFromTheirRecord has a thread's read find a message of erin, whom slack.people doesn't
// name. With her record the read gives her the record's name, so the thread takes her message as a person's.
func TestAReadNamesAWriterFromTheirRecord(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	_, stopBridge := p.connect()
	defer stopBridge()
	bot := "<@" + fakeslack.BotUser + "> "
	root := p.sayIn("CTALK", "", "UALICE", bot+"why is it red?")
	p.untilAcked(root)
	p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: root.ts, User: "UERIN", Text: bot + "and now?", Bot: fakeslack.Human})
	names := func() (names []string) {
		read := p.bridge.Chat().ReadThread(t.Context(), chat.ReadCall{Place: chat.Place{Service: service, Workspace: "T1", Channel: "CTALK", Thread: root.ts}})
		require.Equal(t, chat.Done, read.Outcome)
		for _, m := range read.Messages {
			if m.Person != nil {
				names = append(names, m.Person.User)
			}
		}
		return names
	}
	require.Equal(t, []string{"alice", ""}, names())
	p.answers(erinsAccount, erinsRecord())
	require.Equal(t, []string{"alice", "erin"}, names())

	p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: root.ts, User: "UERIN", Text: bot + "and then?", Bot: fakeslack.Human})
	var asked atomic.Int32
	slow := func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Header.Get(inbox.AccountHeader) == "slack:T1/UERIN" {
			asked.Add(1)
			time.Sleep(whoWait + 300*time.Millisecond)
		}
		return false
	}
	p.broken.Store(&slow)
	defer p.broken.Store(nil)
	require.Equal(t, []string{"alice", "erin", "erin"}, names(), "a read waits for the answer that a click can't wait for")
	require.EqualValues(t, 1, asked.Load(), "one question for each writer, however many messages they wrote")

	p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
		refused := r.URL.Path == "/v1/admitted" && r.Header.Get(inbox.AccountHeader) == "slack:T1/UERIN"
		if refused {
			w.WriteHeader(http.StatusForbidden)
		}
		return refused
	}))
	unasked := p.bridge.Chat().ReadThread(t.Context(), chat.ReadCall{Place: chat.Place{Service: service, Workspace: "T1", Channel: "CTALK", Thread: root.ts}})
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, unasked.Result, "a bridge that may not ask makes no stranger of her")
	require.Equal(t, 1, strings.Count(p.logs.String(), "the inbox doesn't say who a Slack account is"), "and says so once")

	p.broken.Store(nil)
	guest := v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T2/UERIN"}
	p.answers(guest, record("guest", guest))
	p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: root.ts, User: "UERIN", Text: bot + "hi", Bot: fakeslack.Human, More: map[string]any{"team": "T2"}})
	require.Equal(t, "guest", names()[3], "the same ID in another workspace is another person")
}

// TestAReadAsksForItsWritersTogether has 25 people write in one thread. The server answers nobody before ten
// questions are open at once, so a read that asks about fewer at a time gets no answer.
func TestAReadAsksForItsWritersTogether(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	_, stopBridge := p.connect()
	defer stopBridge()
	bot := "<@" + fakeslack.BotUser + "> "
	root := p.sayIn("CTALK", "", "UALICE", bot+"why is it red?")
	p.untilAcked(root)
	for i := range 24 {
		p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: root.ts, User: fmt.Sprintf("UW%02d", i), Text: "me too", Bot: fakeslack.Human})
	}
	var now, most, asked atomic.Int32
	var once sync.Once
	ten := make(chan struct{})
	p.broken.Store(new(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/v1/admitted" {
			asked.Add(1)
			n := now.Add(1)
			for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
			}
			if n == 10 {
				once.Do(func() { close(ten) })
			}
			select {
			case <-ten:
				time.Sleep(20 * time.Millisecond)
			case <-r.Context().Done():
			}
			now.Add(-1)
		}
		return false
	}))
	defer p.broken.Store(nil)
	read := p.bridge.Chat().ReadThread(t.Context(), chat.ReadCall{Place: chat.Place{Service: service, Workspace: "T1", Channel: "CTALK", Thread: root.ts}})
	require.Equal(t, chat.Done, read.Outcome)
	require.Len(t, read.Messages, 25)
	require.EqualValues(t, 25, asked.Load())
	require.EqualValues(t, 10, most.Load(), "ten questions at a time")
}

// TestAReadWaitsForTheServersAnswer has erin, who has only a record, write to an agent in a reply that no event
// brings, while the server fails to say who she is. The thread reads again, so she never hears that kworkflow
// can't match her. Once the server answers, even slowly, the agent gets her message once and answers it.
func TestAReadWaitsForTheServersAnswer(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.ready.Store(true)
	p.answers(erinsAccount, erinsRecord())
	bot := "<@" + fakeslack.BotUser + "> "
	root := p.sayIn("CTALK", "", "UALICE", bot+"why is it red?")
	p.untilAcked(root)
	p.soon("the answer", func() bool { return len(p.in(root.ts, "The budget test fails.")) == 1 })

	down := func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/v1/admitted" {
			return false
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	p.broken.Store(&down)
	p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: root.ts, User: "UERIN", Text: bot + "and now?", Bot: fakeslack.Human})
	p.untilAcked(p.sayIn("CTALK", root.ts, "UALICE", bot+"and then?"))
	p.eventually("a read that got no answer about a writer", func() bool {
		return strings.Contains(p.logs.String(), `"call":"read_thread"`) && strings.Contains(p.logs.String(), `"reason":"unavailable"`)
	})
	require.Len(t, p.in(root.ts, "The budget test fails."), 1)
	var hers atomic.Int32
	slow := func(_ http.ResponseWriter, r *http.Request) bool {
		switch erins := r.Header.Get(inbox.AccountHeader) == "slack:T1/UERIN"; {
		case erins && r.URL.Path == "/v1/admitted":
			time.Sleep(whoWait + 300*time.Millisecond)
		case erins && r.Method == http.MethodPost:
			hers.Add(1)
		}
		return false
	}
	p.broken.Store(&slow)
	p.soon("an answer to each of the three", func() bool { return len(p.in(root.ts, "The budget test fails.")) == 3 })
	require.EqualValues(t, 1, hers.Load(), "the server got erin's message once, under her account")
	require.Zero(t, p.told("UERIN", runUnmapped), "she never hears that kworkflow can't match her")
}

// TestAStaleAnswerLetsNobodyAct has the bridge hear that erin's record takes her, and then the record is
// suspended. The bridge still holds the old answer, so it tries her click. The server looks her up again and
// refuses, and the run stays open.
func TestAStaleAnswerLetsNobodyAct(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	run, task := p.shipIt("stale", fromGitHub, "erin")
	p.answers(erinsAccount, erinsRecord())
	_, known := p.bridge.who(t.Context(), "T1", "UERIN")
	require.True(t, known)

	p.accounts.Store(&map[v1alpha1.Account]people.Answer{erinsAccount: {Refused: "the Person erin is suspended"}})
	_, known = p.bridge.who(t.Context(), "T1", "UERIN")
	require.True(t, known, "the bridge holds the old answer")
	p.pressAs("UERIN", task, "Approve")
	p.soon("a refusal", func() bool { return p.told("UERIN", personRefusedNote) > 0 })
	require.Contains(t, p.logs.String(), `"reason":"the Person erin is suspended"`, "the server looked her up again")
	p.stillOpen(run.GetID())
}

// TestNoAnswerIsNotUnmapped has the bridge ask the server about an account that slack.people doesn't name. Only
// the server's own "no record" makes the person unmapped, and the bridge keeps that. A failure, a wait past whoWait
// and a record that refuses let the person through to the call, where the server decides. So does a server that
// refuses the question, which the bridge logs once. The bridge sends no name for the account, and an empty one
// on every call, so a server that doesn't know the account header refuses and never takes the bridge's own
// token for the person. An account that slack.people names costs no question.
func TestNoAnswerIsNotUnmapped(t *testing.T) {
	var asked atomic.Int32
	var answer atomic.Pointer[http.HandlerFunc]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		require.Equal(t, "slack:T1/U9", r.Header.Get(inbox.AccountHeader))
		(*answer.Load())(w, r)
	}))
	defer srv.Close()
	says := func(status int, reason, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, []string{""}, r.Header.Values("Impersonate-User"))
			if reason != "" {
				w.Header().Set(httpx.ReasonHeader, reason)
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}
	}
	// before is a server that doesn't know the account header, called with the token of a person.
	before := func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Impersonate-User")) == 0 {
			says(200, "", `{"user": "alice", "source": "sign-in", "runs": [{"id": "alices"}]}`)(w, r)
			return
		}
		says(403, "", `{"error": "can't act for an empty name"}`)(w, r)
	}
	config := Config{People: map[string]Person{"slack:T1/U1": {User: "alice"}}}
	for _, c := range []struct {
		name                string
		answer              http.HandlerFunc
		known, kept, logged bool
	}{
		{"a record", says(200, "", `{"user": "erin", "source": "record"}`), true, true, false},
		{"no record", says(403, inbox.NoRecord, `{"error": "no"}`), false, true, false},
		{"a bridge without the grant", says(403, "", `{"error": "no"}`), true, true, true},
		{"a server from before the account header", before, true, true, true},
		{"a server from before records", says(200, "", `{}`), false, true, false},
		{"a record that refuses", says(403, inbox.PersonRefused, `{}`), true, true, false},
		{"a failure", says(503, "", `{}`), true, false, false},
		{"no answer in time", func(http.ResponseWriter, *http.Request) { time.Sleep(3 * whoWait) }, true, false, false},
	} {
		asked.Store(0)
		answer.Store(&c.answer)
		var logs bytes.Buffer
		b := &apis{inbox: &Inbox{URL: srv.URL, TokenFile: tokenFile(t), HTTP: srv.Client()}, config: config, logger: slog.New(slog.NewJSONHandler(&logs, nil))}
		for range 2 {
			began := time.Now()
			who, known := b.who(t.Context(), "T1", "U9")
			require.Less(t, time.Since(began), 2*whoWait, c.name)
			require.Equal(t, c.known, known, c.name)
			require.Equal(t, Person{account: "T1/U9"}, who, "the server names a person with a record itself: %s", c.name)
		}
		require.Equal(t, map[bool]int32{true: 1, false: 2}[c.kept], asked.Load(), c.name)
		require.Equal(t, map[bool]int{true: 1}[c.logged], strings.Count(logs.String(), `"level":"ERROR"`), c.name)
		who, known := b.who(t.Context(), "T1", "U1")
		require.True(t, known)
		require.Equal(t, Person{User: "alice", account: "T1/U1"}, who, "the entry as it is")
		require.Equal(t, map[bool]int32{true: 1, false: 2}[c.kept], asked.Load(), c.name)
	}

	answer.Store(new(http.HandlerFunc(before)))
	stranger, _ := config.person("T1", "U9")
	var list struct{ Runs []struct{ ID string } }
	err := (&Inbox{URL: srv.URL, TokenFile: tokenFile(t), HTTP: srv.Client()}).call(t.Context(), http.MethodGet, "/v1/runs", stranger, nil, &list)
	require.Equal(t, http.StatusForbidden, statusOf(err), "a stranger gets nothing of the person whose token the bridge has")
	require.Empty(t, list.Runs)
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Unmapped}, resultOf(&inboxError{status: http.StatusForbidden, reason: inbox.NoRecord}, true),
		"a thread's workflow tells an unknown person so, also when the bridge let them pass")
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.PersonRefused}, resultOf(&inboxError{status: http.StatusForbidden, reason: inbox.PersonRefused}, true))
}

// TestASlowAnswerKeepsAClickInTime has erin click while the server takes longer than whoWait to say who she is.
// Slack wants its acknowledgement within 3 seconds. The bridge stops waiting, lets her through, and the server
// decides on the call.
func TestASlowAnswerKeepsAClickInTime(t *testing.T) {
	onBothTransports(t, func(t *testing.T, p *wholePath) {
		defer p.serve()()
		bridge, stopBridge := p.connect()
		defer stopBridge()
		defer p.work(bridge)()
		run, task := p.shipIt("slow", fromGitHub, "erin")
		p.answers(erinsAccount, erinsRecord())
		began := time.Now()
		_, known := p.bridge.who(t.Context(), "T1", "UERIN")
		require.True(t, known)
		t.Logf("a question to the server took %s", time.Since(began))

		p.bridge.known.Clear()
		slow := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/v1/admitted" {
				time.Sleep(4 * whoWait)
			}
			return false
		}
		p.broken.Store(&slow)
		began = time.Now()
		p.pressAs("UERIN", task, "Approve")
		took := time.Since(began)
		t.Logf("the click was acknowledged after %s", took)
		require.Less(t, took, 2*whoWait, "Slack gives 3 seconds")
		require.NoError(t, run.Get(t.Context(), nil))
	})
}
