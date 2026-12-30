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

// aliceRecord lists a Slack account and the GitHub ID 583231.
var aliceRecord = &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "alice", Groups: []v1alpha1.PrincipalName{"ops"},
	Accounts: []v1alpha1.Account{slackAccount("T1/U1"), {System: v1alpha1.AccountGitHub, ID: "583231"}}}}

// admitted asks GET /v1/admitted as token, with the account and the name that a bridge sends.
func admitted(mux *http.ServeMux, token, account, user string, groups ...string) (*httptest.ResponseRecorder, Admitted) {
	r := httptest.NewRequest(http.MethodGet, "/v1/admitted", nil)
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
	var who Admitted
	_ = json.Unmarshal(w.Body.Bytes(), &who)
	return w, who
}

// The bridge sends alice's Slack account beside what slack.people says of it. Her record lists
// the account, so its groups and accounts are hers, and not the groups that the bridge sent. An
// account that two records list, or whose record is suspended, is refused, and the name that the
// bridge sent beside it lets nobody in. The same holds for a record whose user a second record
// has, and for one with two GitHub IDs, of which an identity could hold only one. Only an account
// that no record lists gets the bridge's name and groups, and a record of that name still refuses
// a suspended person.
func TestABridgeActsForTheRecordOfAnAccount(t *testing.T) {
	var log bytes.Buffer
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Impersonation: impersonates{
			bridgeAccount:  {"accounts:slack", "accounts:github", "accounts:githubID", "accounts:kubernetes", "user:carol", "user:dave", "group:dev"},
			"plain-bridge": {"accounts:slack"},
		},
		Tokens: Tokens{"bridge-token": {User: bridgeAccount}, "plain-token": {User: "plain-bridge"}},
		People: records{
			answers: map[string]people.Answer{"dave": {Refused: "the Person dave is suspended"}, "twice": {Refused: "more than one Person has this user"}},
			accounts: map[v1alpha1.Account]people.Answer{
				slackAccount("T1/U1"): {Person: aliceRecord},
				slackAccount("T1/U4"): {Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "twice"}}},
				slackAccount("T1/U5"): {Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "frank", Accounts: []v1alpha1.Account{
					{System: v1alpha1.AccountGitHub, ID: "583231"}, {System: v1alpha1.AccountGitHub, ID: "42"}, {System: "oidc", ID: "f1"}}}}},
				slackAccount("T1/U6"): {Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "grace", Accounts: []v1alpha1.Account{{System: "oidc", ID: "g1"}}}}},
				slackAccount("T1/U7"): {Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "hank", Accounts: []v1alpha1.Account{slackAccount("T1/U7"), slackAccount("T1/U8")}}}},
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
	require.Equal(t, map[string]string{"slack": "T1/U6"}, who.Accounts, "an account in a system of a later version is no key of an identity")

	for name, account := range map[string]string{"two records list it": "slack:T1/U2", "suspended": "slack:T1/U3",
		"two records have its user": "slack:T1/U4", "its record has two GitHub IDs": "slack:T1/U5"} {
		w, _ := admitted(mux, "bridge-token", account, "carol", "dev")
		require.Equal(t, http.StatusForbidden, w.Code, name)
		require.Equal(t, PersonRefused, w.Header().Get(httpx.ReasonHeader), name)
		require.NotContains(t, w.Body.String(), "U", name)
	}

	w, who = admitted(mux, "bridge-token", "slack:T1/U9", "carol", "dev")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, Admitted{Source: SourceBridge, User: "carol", Groups: []string{"dev"}, Accounts: map[string]string{"slack": "T1/U9"}}, who,
		"a person of slack.people has the account that the bridge acts for")
	require.Contains(t, log.String(), `"source":"bridge"`)

	w, _ = admitted(mux, "bridge-token", "slack:T1/U9", "dave")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, PersonRefused, w.Header().Get(httpx.ReasonHeader))

	w, who = admitted(mux, "bridge-token", "slack:T1/U7", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "T1/U7", who.Accounts["slack"], "the account that the bridge acts for, and not the last one that the record lists")
	for _, account := range []string{"github:carol", "githubID:42", "kubernetes:system:serviceaccount:ci:deployer"} {
		w, _ = admitted(mux, "bridge-token", account, "carol")
		require.Equal(t, http.StatusBadRequest, w.Code, "an account header names a chat account only, also for a caller with the grant: %s", account)
	}

	log.Reset()
	for _, token := range []string{"bridge-token", "plain-token"} {
		w, _ = admitted(mux, token, "slack:T1/U9", "")
		require.Equal(t, http.StatusForbidden, w.Code, "an account that no record lists, and no name beside it, is not the caller itself: %s", token)
		require.Equal(t, NoRecord, w.Header().Get(httpx.ReasonHeader))
	}
	require.NotContains(t, log.String(), "caller may not act", "a question about an unknown account is no refusal")
}

// A bridge from before the account, and one that the chart didn't grant chataccounts, send a name
// and act for it as before. A caller that sends an account without the grant gets 403, whether or
// not a record lists the account, and never the person of the name beside it.
func TestAnAccountNeedsTheGrant(t *testing.T) {
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.DiscardHandler),
		Impersonation: impersonates{"old-bridge": {"user:carol", "group:dev"}},
		Tokens:        Tokens{"old-token": {User: "old-bridge"}},
		People:        records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): {Person: aliceRecord}}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)

	w, who := admitted(mux, "old-token", "", "carol", "dev")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, Admitted{Source: SourceBridge, User: "carol", Groups: []string{"dev"}}, who)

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

// slack.people calls a person "al" and the record that lists their Slack account calls them
// "alice". With the account, the server refuses the call with a reason of its own and logs both
// names, so they never act as alice while a bridge without the account, or an account that the
// record lacks, has them act as al. The three ways to act are a call with the account, a call of
// an older bridge without one, and a call from a workspace that the record doesn't list. Only a
// call that sends no name gets the record's.
func TestAPersonActsUnderOneName(t *testing.T) {
	var log bytes.Buffer
	ib := &Inbox{
		Temporal: &fakeTemporal{}, Logger: slog.New(slog.NewJSONHandler(&log, nil)),
		Impersonation: impersonates{bridgeAccount: {"accounts:slack", "user:al"}},
		Tokens:        Tokens{"bridge-token": {User: bridgeAccount}},
		People:        records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): {Person: aliceRecord}}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)

	w, _ := admitted(mux, "bridge-token", "slack:T1/U1", "al")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, NamesDiffer, w.Header().Get(httpx.ReasonHeader))
	require.NotContains(t, w.Body.String(), "alice")
	require.NotContains(t, w.Body.String(), "U1")
	require.Contains(t, log.String(), `"account":"T1/U1","person":"alice","bridge_name":"al"`)

	for way, account := range map[string]string{"an older bridge": "", "a workspace that the record lacks": "slack:T2/U7"} {
		w, who := admitted(mux, "bridge-token", account, "al")
		require.Equal(t, http.StatusOK, w.Code, way)
		require.Equal(t, "al", who.User, way)
	}

	w, who := admitted(mux, "bridge-token", "slack:T1/U1", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "alice", who.User)
}

// A record lists two Slack accounts. The person starts a run from one, the record is replaced by
// one with another user and the same accounts, and they answer from the other account.
func TestAStarterIsKnownByEveryAccountOfTheirRecord(t *testing.T) {
	record := func(user string) people.Answer {
		return people.Answer{Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: []v1alpha1.Account{slackAccount("T1/UALICE"), slackAccount("T2/UALICE")}}}}
	}
	inbox := func(user string) *Inbox {
		return &Inbox{Logger: slog.New(slog.DiscardHandler), People: records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/UALICE"): record(user), slackAccount("T2/UALICE"): record(user)}}}
	}
	alice, found, err := inbox("alice").Account(t.Context(), "slack", "T1/UALICE", "")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []string{"slack:T1/UALICE", "slack:T2/UALICE"}, alice.ids())

	alice2, found, err := inbox("alice2").Account(t.Context(), "slack", "T2/UALICE", "")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal("alice", engine.SystemInbox, alice.ids(), alice2.User, alice2.Accounts, alice2.chats...))
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal("alice", engine.SystemInbox, []string{"slack:T1/UALICE"}, alice2.User, alice2.Accounts, alice2.chats...),
		"a run that she started from T1 before she had a record knows her when she answers from T2")
}

// A record holds a person's numeric GitHub ID, and their identity has it under githubID. Under
// github, the key of a login, a run that the login "583231" started would count as alice's.
func TestARecordsGitHubIDIsNeverALogin(t *testing.T) {
	ib := &Inbox{Logger: slog.New(slog.DiscardHandler), People: records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): {Person: aliceRecord}}}}
	alice, found, err := ib.Account(t.Context(), "slack", "T1/U1", "")
	require.NoError(t, err)
	require.True(t, found)
	require.NotContains(t, alice.Accounts, engine.SystemGitHub)

	require.NotContains(t, engine.InitiatorRefusal("583231", engine.SystemGitHub, []string{"githubID:42"}, alice.User, alice.Accounts), engine.StartedThis)
	require.NotContains(t, engine.InitiatorRefusal("583231", engine.SystemGitHub, nil, alice.User, alice.Accounts), engine.StartedThis)
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal("octocat", engine.SystemGitHub, []string{"githubID:583231"}, alice.User, alice.Accounts))
	require.Empty(t, engine.InitiatorRefusal("octocat", engine.SystemGitHub, []string{"githubID:42"}, alice.User, alice.Accounts))
}

// The gateway asks Maps whether a run's starter on GitHub can be told from the people who answer
// its tasks. A record with a GitHub ID is enough. Records with Slack accounts alone are not, and
// neither are records that aren't listed yet, so such a run's tasks fail closed.
func TestMapsCountsRecordsWithAGitHubID(t *testing.T) {
	github := v1alpha1.Account{System: v1alpha1.AccountGitHub, ID: "583231"}
	for name, c := range map[string]struct {
		people personLookup
		want   bool
	}{
		"a record with a GitHub ID":     {records{accounts: map[v1alpha1.Account]people.Answer{github: {Person: aliceRecord}}}, true},
		"records with Slack accounts":   {records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): {Person: aliceRecord}}}, false},
		"records that aren't listed":    {records{accounts: map[v1alpha1.Account]people.Answer{github: {Person: aliceRecord}}, err: people.ErrNotListed}, false},
		"no records":                    {records{}, false},
		"a server that reads no people": {nil, false},
	} {
		ib := &Inbox{People: c.people}
		require.Equal(t, c.want, ib.Maps(engine.SystemGitHub), name)
		require.False(t, ib.Maps(engine.SystemKubernetes), name)
	}
}

// A run that octocat started on GitHub has a task that excludes its starter. Carol signs in with
// no GitHub account, so nothing tells her from octocat and her list leaves the task out. A
// channel's reader is a name that the bridge sends, which can hold no account, and its list has
// the task. Alice's record says that she is octocat, and her list through the bridge has none.
func TestABridgesNameListsATaskThatItCanNotCompare(t *testing.T) {
	fromGitHub := approval()
	fromGitHub.Initiator, fromGitHub.InitiatorAccounts, fromGitHub.InitiatorSystem = "octocat", []string{"githubID:583231"}, engine.SystemGitHub
	ib := &Inbox{
		Temporal: &fakeTemporal{executions: []*workflowpb.WorkflowExecutionInfo{task(t, "pr", fromGitHub)}}, Logger: slog.New(slog.DiscardHandler),
		Impersonation: anyone{}, Tokens: Tokens{"bridge-token": {User: bridgeAccount}, "carol-token": {User: "carol"}},
		People: records{accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/U1"): {Person: aliceRecord}}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	list := func(token, account, user string) []string {
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		if account != "" {
			r.Header.Set(AccountHeader, account)
		}
		if user != "" {
			r.Header.Set("Impersonate-User", user)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return listedIDs(t, w)
	}
	require.Empty(t, list("carol-token", "", ""))
	require.Equal(t, []string{"pr"}, list("bridge-token", "", "reader"))
	require.Empty(t, list("bridge-token", "slack:T1/U1", "alice"))
}
