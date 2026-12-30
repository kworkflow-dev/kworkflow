package slackbridge

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// TestWhoeverStartedARunOnGitHubMayNotApproveItInSlack runs a Workflow whose reviewers exclude the starter, for an
// event that the GitHub user 583231 sent. Alice is in slack.people, which knows no GitHub account, so the inbox
// can't tell that she didn't start the run and refuses her click. With a record that lists her Slack account and
// that GitHub ID, she is the starter and is refused as such. With another GitHub ID her click approves.
func TestWhoeverStartedARunOnGitHubMayNotApproveItInSlack(t *testing.T) {
	onBothTransports(t, whoeverStartedARunOnGitHubMayNotApproveItInSlack)
}

func whoeverStartedARunOnGitHubMayNotApproveItInSlack(t *testing.T, p *wholePath) {
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()

	run, task := p.shipIt("from-github", fromGitHub, "alice")
	p.press(task, "Approve")
	p.soon("a refusal of someone with no GitHub account", func() bool { return p.told("UALICE", "knows no github account") == 1 })

	p.answers(alicesAccount, record("alice", alicesAccount, githubID("583231")))
	p.press(task, "Approve")
	p.soon("a refusal of the starter", func() bool { return p.told("UALICE", engine.StartedThis) == 1 })
	require.Equal(t, 1, p.told("UALICE", "knows no github account"))

	p.answers(alicesAccount, record("alice", alicesAccount, githubID("42")))
	p.press(task, "Approve")
	require.NoError(t, run.Get(t.Context(), nil))
}

// TestASuspensionBeforeARetryRefusesThePerson has alice ask for a run while the inbox fails every start. The
// thread's workflow keeps her request and tries again. Her record is suspended in between, so the try that
// reaches the inbox is refused, and no run starts in her name. slack.people still names her, and that lets
// nothing through.
func TestASuspensionBeforeARetryRefusesThePerson(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.answers(alicesAccount, record("alice", alicesAccount))

	starts := func() (n int) {
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, path := range p.asked {
			if strings.HasPrefix(path, "/v1/runs/team-a/") {
				n++
			}
		}
		return n
	}
	down := func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasPrefix(r.URL.Path, "/v1/runs/team-a/") || r.Method != http.MethodPost {
			return false
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	p.broken.Store(&down)
	asked := p.ask()
	p.untilAcked(asked)
	p.eventually("a start that failed", func() bool { return starts() > 0 })
	failed := starts()

	p.answers(alicesAccount, people.Answer{Refused: "the Person alice is suspended"})
	p.broken.Store(nil)
	p.eventually("another try", func() bool { return starts() > failed })
	p.eventually("a note for alice", func() bool { return len(toldTo(p.fs, "UALICE")) > 0 })
	require.Equal(t, personRefusedNote+" I may not have kept what you sent. If nothing comes of it here, try again once your account works.", toldTo(p.fs, "UALICE")[0].Text)
	require.Empty(t, p.in(asked.ts, "Run ID: "), "no run started")
	list, err := p.client.ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: "WorkflowType = '" + engine.RunWorkflowName + "' AND WorkflowId STARTS_WITH 'run/team-a/" + p.workflow + "/'"})
	require.NoError(t, err)
	require.Empty(t, list.Executions)
}

// TestTheBridgeOnlyReadsAsAReader has the bridge call the inbox for a person and read as a channel's reader. A
// person's call names their Slack account, which is the one that the server builds from their chat event, also
// for a guest from another workspace. A reader's call is a GET with the reader's name and no account. The server
// of the whole-path tests fails a test whose bridge sends anything else in a reader's name.
func TestTheBridgeOnlyReadsAsAReader(t *testing.T) {
	var last *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		last = r
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()
	c := &Inbox{URL: srv.URL, TokenFile: tokenFile(t), HTTP: srv.Client()}
	config := Config{People: map[string]Person{"slack:T1/U1": {User: "alice", Groups: []string{"dev"}}}}
	place := chat.Place{Service: service, Workspace: "T1"}
	for _, team := range []string{"T1", "T2"} {
		person, _ := config.person(team, "U1")
		require.NoError(t, c.call(t.Context(), http.MethodPost, "/v1/tasks/respond", person, struct{}{}, nil))
		require.Equal(t, "slack:"+team+"/U1", last.Header.Get(inbox.AccountHeader))
		event := personIn(place, team, "U1")
		require.Equal(t, last.Header.Get(inbox.AccountHeader), service+":"+event.Account(place), "an event names the same account")
		again, _ := (&apis{inbox: c, config: config}).whoIn(t.Context(), place, event.ID)
		require.Equal(t, person, again, "and so does a call of the thread's workflow")
	}

	require.NoError(t, c.read(t.Context(), "/v1/runs", Channel{Reader: Person{User: "watcher", Groups: []string{"readers"}}}, nil))
	require.Equal(t, http.MethodGet, last.Method)
	require.Equal(t, "watcher", last.Header.Get("Impersonate-User"))
	require.Empty(t, last.Header.Values(inbox.AccountHeader))
}

// TestNobodyApprovesTheirOwnRunUnderASecondName has slack.people call alice "alice" while the record that lists
// her Slack account calls her "alice.smith". She started the run as alice through the inbox, which compares
// names. Her message and her click are refused with words for an operator to act on, and the run stays open. Once both
// names are alice, she is refused as the starter.
func TestNobodyApprovesTheirOwnRunUnderASecondName(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()

	run, task := p.shipIt("by-alice", engine.RunInput{Initiator: "alice", InitiatorSystem: engine.SystemInbox}, "alice, alice.smith")

	p.answers(alicesAccount, record("alice.smith", alicesAccount))
	p.ask()
	p.soon("words for an operator to act on, for a message", func() bool { return p.told("UALICE", namesDifferNote) == 1 })
	p.press(task, "Approve")
	p.soon("the same words for a click", func() bool { return p.told("UALICE", namesDifferNote) == 2 })
	p.stillOpen(run.GetID())

	p.answers(alicesAccount, record("alice", alicesAccount))
	p.press(task, "Approve")
	p.soon("a refusal of the starter", func() bool { return p.told("UALICE", engine.StartedThis) == 1 })
}

// Whatever a person tried, a refusal for names that differ reads the same, and another 403 doesn't.
func TestNamesThatDifferReadTheSameEverywhere(t *testing.T) {
	differ := &inboxError{status: http.StatusForbidden, reason: inbox.NamesDiffer, message: "the inbox's words"}
	other := &inboxError{status: http.StatusForbidden, message: "the inbox's words"}
	for name, words := range map[string]func(error) string{"a message": messageRefusal, "a stop": stopRefusal, "a message to an agent": sendRefusal,
		"a start": startRefusal, "an answer": func(err error) string { return refusal("I couldn't take your answer", err) }} {
		require.Equal(t, namesDifferNote, words(differ), name)
		require.NotEqual(t, namesDifferNote, words(other), name)
	}
}

// A person whose record refuses them reads the same note whatever they tried, without the inbox's words. Everyone
// in the thread reads the answer to a message for a run, so that one doesn't mention their account.
func TestARefusedPersonReadsTheSameEverywhere(t *testing.T) {
	refused := &inboxError{status: http.StatusForbidden, reason: inbox.PersonRefused, message: "the Person alice is suspended"}
	for name, words := range map[string]func(error) string{"a stop": stopRefusal, "a message to an agent": sendRefusal,
		"a start": startRefusal, "an answer": func(err error) string { return refusal("I couldn't take your answer", err) }} {
		require.Equal(t, personRefusedNote, words(refused), name)
	}
	require.Equal(t, "I can't take messages from you here.", messageRefusal(refused))
}
