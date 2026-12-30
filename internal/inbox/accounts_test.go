package inbox

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	workflowpb "go.temporal.io/api/workflow/v1"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

const bridgeAccount = "system:serviceaccount:kworkflow:slack"

func slackAccount(id string) v1alpha1.Account {
	return v1alpha1.Account{System: v1alpha1.AccountSlack, ID: id}
}

func gitHubAccount(id string) v1alpha1.Account {
	return v1alpha1.Account{System: v1alpha1.AccountGitHub, ID: id}
}

// record is the answer of a record that lists accounts for user.
func record(user string, accounts ...v1alpha1.Account) people.Answer {
	return people.Answer{Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: accounts}}}
}

// aliceRecord is a record in the group ops with a Slack account, the GitHub ID 583231 and more accounts.
func aliceRecord(more ...v1alpha1.Account) people.Answer {
	alice := record("alice", append([]v1alpha1.Account{slackAccount("T1/U1"), gitHubAccount("583231")}, more...)...)
	alice.Person.Spec.Groups = []v1alpha1.PrincipalName{"ops"}
	return alice
}

// callFor sends a GET as token, with the account, the name and the groups that a bridge sends.
func callFor(mux *http.ServeMux, path, token, account, user string, groups ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.Header.Set("Authorization", "Bearer "+token)
	if account != "" {
		r.Header.Set(AccountHeader, account)
	}
	if user != "" || account != "" {
		r.Header.Set("Impersonate-User", user) // the bridge sends an empty name with an account alone
	}
	for _, g := range groups {
		r.Header.Add("Impersonate-Group", g)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

// admitted asks GET /v1/admitted with callFor.
func admitted(mux *http.ServeMux, token, account, user string, groups ...string) (*httptest.ResponseRecorder, Admitted) {
	w := callFor(mux, "/v1/admitted", token, account, user, groups...)
	var who Admitted
	_ = json.Unmarshal(w.Body.Bytes(), &who)
	return w, who
}

// The bridge sends alice's Slack account with a name and a group beside it. Her record lists
// the account, so its groups and accounts are hers, and not the group that the bridge sent. An
// account that two records list, or whose record is suspended, is refused, and the name that the
// bridge sent beside it lets nobody in. The same holds for a record whose user a second record
// has, for one with two GitHub IDs, of which an identity could hold only one, and for an account
// that no record lists.
func TestABridgeActsForTheRecordOfAnAccount(t *testing.T) {
	var log bytes.Buffer
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Impersonation: impersonates{
			bridgeAccount:  {"accounts:slack", "accounts:github", "accounts:githubID", "accounts:kubernetes", "user:carol", "reader:carol"},
			"plain-bridge": {"accounts:slack"},
		},
		Tokens: Tokens{"bridge-token": {User: bridgeAccount}, "plain-token": {User: "plain-bridge"}},
		People: records{
			answers: map[string]people.Answer{"carol": record("carol"), "twice": {Refused: "more than one Person has this user"}},
			accounts: map[v1alpha1.Account]people.Answer{
				slackAccount("T1/U1"): aliceRecord(),
				slackAccount("T1/U4"): record("twice"),
				slackAccount("T1/U5"): record("frank", slackAccount("T1/U5"), gitHubAccount("583231"), gitHubAccount("42"), signInAccount("f1")),
				slackAccount("T1/U6"): record("grace", slackAccount("T1/U6"), signInAccount("g1")),
				slackAccount("T1/U7"): record("hank", slackAccount("T1/U7"), slackAccount("T1/U8")),
				slackAccount("T1/U2"): {Refused: "more than one Person lists this account (Conflict)"},
				slackAccount("T1/U3"): {Refused: "the Person erin is suspended"},
			},
		},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)

	w, who := admitted(mux, "bridge-token", "slack:T1/U1", "alice", "admins")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, Admitted{Source: SourceRecord, User: "alice", Groups: []string{"ops"},
		Accounts: map[string]string{"slack": "T1/U1", engine.GitHubIDAccount: "583231"}}, who)
	require.Contains(t, log.String(), `"source":"record"`)

	w, who = admitted(mux, "bridge-token", "slack:T1/U6", "grace")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "grace", who.User)
	require.Equal(t, map[string]string{"slack": "T1/U6"}, who.Accounts, "a sign-in that the record lists isn't the account of this call")

	for name, account := range map[string]string{"two records list it": "slack:T1/U2", "suspended": "slack:T1/U3",
		"two records have its user": "slack:T1/U4", "its record has two GitHub IDs": "slack:T1/U5"} {
		w, _ := admitted(mux, "bridge-token", account, "carol", "dev")
		require.Equal(t, http.StatusForbidden, w.Code, name)
		require.Equal(t, PersonRefused, w.Header().Get(httpx.ReasonHeader), name)
		require.NotContains(t, w.Body.String(), "U", name)
	}

	w, who = admitted(mux, "bridge-token", "slack:T1/U7", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "T1/U7", who.Accounts["slack"], "the account that the bridge acts for, and not the last one that the record lists")
	for _, account := range []string{"github:carol", "githubID:42", "kubernetes:system:serviceaccount:ci:deployer"} {
		w, _ = admitted(mux, "bridge-token", account, "carol")
		require.Equal(t, http.StatusBadRequest, w.Code, "an account header names a chat account only, also for a caller with the grant: %s", account)
	}

	log.Reset()
	for _, token := range []string{"bridge-token", "plain-token"} {
		for _, name := range []string{"", "carol"} {
			w, _ = admitted(mux, token, "slack:T1/U9", name)
			require.Equal(t, http.StatusForbidden, w.Code, "an account that no record lists is neither the caller itself nor whom it names: %s, %q", token, name)
			require.Equal(t, NoRecord, w.Header().Get(httpx.ReasonHeader))
		}
	}
	require.NotContains(t, log.String(), "caller may not act", "a question about an unknown account is no refusal")
}

// A caller that sends an account without the grant for its system gets 403, whether or
// not a record lists the account, and never the person of the name beside it, whom it may act for.
func TestAnAccountNeedsTheGrant(t *testing.T) {
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.DiscardHandler),
		Impersonation: impersonates{"old-bridge": {"user:carol"}},
		Tokens:        Tokens{"old-token": {User: "old-bridge"}},
		People:        records{answers: named("carol").answers, accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): aliceRecord()}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)

	w, who := admitted(mux, "old-token", "", "carol", "dev")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, Admitted{Source: SourceRecord, User: "carol"}, who)

	for _, account := range []string{"slack:T1/U1", "slack:T1/U9"} {
		w, _ := admitted(mux, "old-token", account, "carol", "dev")
		require.Equal(t, http.StatusForbidden, w.Code, account)
		require.Empty(t, w.Header().Get(httpx.ReasonHeader), account)
		require.NotContains(t, w.Body.String(), "U1", account)
	}
	for _, account := range []string{"slack", ":T1/U1", "slack:"} {
		w, _ := admitted(mux, "old-token", account, "carol")
		require.Equal(t, http.StatusBadRequest, w.Code, account)
	}
}

// Until the records are listed, an account is nobody's and not "no record": the answer is 503,
// with a name beside the account or without one. The lookup by name works here, so the 503 is
// the account's.
func TestAnAccountBeforeThePeopleAreListed(t *testing.T) {
	ib := &Inbox{Temporal: &fakeTemporal{}, Impersonation: anyone{}, Logger: slog.New(slog.DiscardHandler),
		Tokens: Tokens{"bridge-token": {User: "bridge"}}, People: records{accountErr: people.ErrNotListed}}
	mux := http.NewServeMux()
	ib.Routes(mux)
	for _, user := range []string{"carol", ""} {
		w, _ := admitted(mux, "bridge-token", "slack:T1/U1", user)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, user)
	}
}

// A bridge calls a person "al", or by the name of somebody else with a record, and the record that
// lists their Slack account calls them "alice". The record's name counts, whatever the bridge says.
func TestAPersonActsUnderOneName(t *testing.T) {
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.DiscardHandler),
		Impersonation: impersonates{bridgeAccount: {"accounts:slack", "user:al", "user:bob", "reader:al"}},
		Tokens:        Tokens{"bridge-token": {User: bridgeAccount}},
		People:        records{answers: named("bob").answers, accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): aliceRecord()}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	for _, name := range []string{"", "alice", "al", "bob", "system:admin"} {
		w, who := admitted(mux, "bridge-token", "slack:T1/U1", name)
		require.Equal(t, http.StatusOK, w.Code, "%q: %s", name, w.Body.String())
		require.Equal(t, "alice", who.User, name)
	}
}

// A caller with the grant for a name acts as the person of the record with that user, with the
// record's groups and accounts and none that the caller sends. Without such a record it acts for
// nobody. A suspended record and one with two GitHub IDs refuse. While the records aren't listed the answer is
// 503.
func TestANameActsOnlyThroughItsRecord(t *testing.T) {
	answers := map[string]people.Answer{
		"alice": aliceRecord(),
		"dave":  {Refused: "the Person dave is suspended"},
		"frank": record("frank", gitHubAccount("583231"), gitHubAccount("42")),
	}
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.DiscardHandler),
		Impersonation: impersonates{bridgeAccount: {"user:alice", "user:carol", "user:dave", "user:frank"}},
		Tokens:        Tokens{"bridge-token": {User: bridgeAccount}},
		People:        records{answers: answers},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)

	w, who := admitted(mux, "bridge-token", "", "alice", "admins")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, Admitted{Source: SourceRecord, User: "alice", Groups: []string{"ops"}, Accounts: map[string]string{engine.GitHubIDAccount: "583231"}}, who)

	for name, reason := range map[string]string{"carol": NoRecord, "dave": PersonRefused, "frank": PersonRefused, "erin": ""} {
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
			path := "/v1/tasks"
			if method == http.MethodPost {
				path += "/respond"
			}
			w := callAs(mux, method, path, "bridge-token", `{"id": "t", "approved": true}`, name)
			require.Equal(t, http.StatusForbidden, w.Code, "%s as %s", method, name)
			require.Equal(t, reason, w.Header().Get(httpx.ReasonHeader), "%s as %s", method, name)
		}
	}

	ib.People = records{answers: answers, err: people.ErrNotListed}
	for _, name := range []string{"alice", "carol"} {
		w, _ := admitted(mux, "bridge-token", "", name)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, name)
	}
}

// A record lists two Slack accounts. The person starts a run from one, the record is replaced by
// one with another user and the same accounts, and they answer from the other account.
func TestAStarterIsKnownByEveryAccountOfTheirRecord(t *testing.T) {
	first, second := slackAccount("T1/UALICE"), slackAccount("T2/UALICE")
	inbox := func(user string) *Inbox {
		answer := record(user, first, second, v1alpha1.Account{System: "teams", ID: "alice"})
		return &Inbox{Logger: slog.New(slog.DiscardHandler), People: records{accounts: map[v1alpha1.Account]people.Answer{first: answer, second: answer}}}
	}
	alice, found, err := inbox("alice").Account(t.Context(), "slack", "T1/UALICE")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []string{"slack:T1/UALICE", "slack:T2/UALICE", "teams:alice"}, alice.ids(), "also an account in a system that is new here")

	alice2, found, err := inbox("alice2").Account(t.Context(), "slack", "T2/UALICE")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal(engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: alice.ids()}, alice2.User, alice2.Accounts, alice2.chats...))
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal(engine.Starter{Initiator: "alice", InitiatorSystem: engine.SystemInbox, InitiatorAccounts: []string{"slack:T1/UALICE"}}, alice2.User, alice2.Accounts, alice2.chats...),
		"a run that she started from T1 before she had a record knows her when she answers from T2")
}

// A record holds a person's numeric GitHub ID, and their identity has it under githubID. Under
// github, the key of a login, a run that the login "583231" started would count as alice's.
func TestARecordsGitHubIDIsNeverALogin(t *testing.T) {
	ib := &Inbox{Logger: slog.New(slog.DiscardHandler), People: records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): aliceRecord()}}}
	alice, found, err := ib.Account(t.Context(), "slack", "T1/U1")
	require.NoError(t, err)
	require.True(t, found)
	require.NotContains(t, alice.Accounts, engine.SystemGitHub)

	require.NotContains(t, engine.InitiatorRefusal(engine.Starter{Initiator: "583231", InitiatorSystem: engine.SystemGitHub, InitiatorAccounts: []string{"githubID:42"}}, alice.User, alice.Accounts), engine.StartedThis)
	require.NotContains(t, engine.InitiatorRefusal(engine.Starter{Initiator: "583231", InitiatorSystem: engine.SystemGitHub}, alice.User, alice.Accounts), engine.StartedThis)
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal(engine.Starter{Initiator: "octocat", InitiatorSystem: engine.SystemGitHub, InitiatorAccounts: []string{"githubID:583231"}}, alice.User, alice.Accounts))
	require.Empty(t, engine.InitiatorRefusal(engine.Starter{Initiator: "octocat", InitiatorSystem: engine.SystemGitHub, InitiatorAccounts: []string{"githubID:42"}}, alice.User, alice.Accounts))
}

// The gateway asks Maps whether a run's starter on GitHub can be told from the people who answer
// its tasks. A record with a GitHub ID is enough. Records with Slack accounts alone are not, and
// neither are records that aren't listed yet, so such a run's tasks fail closed.
func TestMapsCountsRecordsWithAGitHubID(t *testing.T) {
	github := gitHubAccount("583231")
	for name, c := range map[string]struct {
		people personLookup
		want   bool
	}{
		"a record with a GitHub ID":     {records{accounts: map[v1alpha1.Account]people.Answer{github: aliceRecord()}}, true},
		"records with Slack accounts":   {records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): aliceRecord()}}, false},
		"records that aren't listed":    {records{accounts: map[v1alpha1.Account]people.Answer{github: aliceRecord()}, err: people.ErrNotListed}, false},
		"no records":                    {records{}, false},
		"a server that reads no people": {nil, false},
	} {
		ib := &Inbox{People: c.people}
		require.Equal(t, c.want, ib.Maps(engine.SystemGitHub), name)
		require.False(t, ib.Maps(engine.SystemKubernetes), name)
	}
}

// A run that octocat started on GitHub has a task that excludes its starter. Carol signs in with
// no GitHub account, so nothing tells her from octocat and her list leaves the task out, also
// through the bridge. A channel's reader is a name that can hold no account, and its list has
// the task. Alice's record says that she is octocat, and her list through the bridge has none.
func TestAReaderListsATaskThatItCanNotCompare(t *testing.T) {
	fromGitHub := approval()
	fromGitHub.Initiator, fromGitHub.InitiatorAccounts, fromGitHub.InitiatorSystem = "octocat", []string{"githubID:583231"}, engine.SystemGitHub
	ib := &Inbox{
		Temporal: &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "pr", fromGitHub)}}, Logger: slog.New(slog.DiscardHandler),
		Tokens:        Tokens{"bridge-token": {User: bridgeAccount}, "carol-token": {User: "carol"}},
		People:        records{answers: named("carol").answers, accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): aliceRecord()}},
		Impersonation: impersonates{bridgeAccount: {"reader:reader", "user:carol", "accounts:slack"}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	list := func(token, account, user string) []string {
		return listedIDs(t, callFor(mux, "/v1/tasks", token, account, user))
	}
	require.Empty(t, list("carol-token", "", ""))
	require.Empty(t, list("bridge-token", "", "carol"))
	require.Equal(t, []string{"pr"}, list("bridge-token", "", "reader"))
	require.Empty(t, list("bridge-token", "slack:T1/U1", "alice"))
}
