package slackbridge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestTheStarterInSlackMayNotApproveOnTheWeb has one record for alice, with her Slack account, her sign-in at
// an identity provider and the group ops. Only that group may start and approve, and the reviewers exclude the
// starter. Alice asks for a run in Slack. On the web she signs in with a token that names her otherwise, and the
// inbox takes her for the record's alice. It hides the task from her and refuses her answer as the starter's.
// Bob's record gives him the group too, so his answer on the web ends the run. Carol has no record, and the
// inbox tells her the sign-in that a record would have to list.
func TestTheStarterInSlackMayNotApproveOnTheWeb(t *testing.T) {
	p := newWholePath(t)
	wf := &v1alpha1.Workflow{}
	require.NoError(t, p.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: p.workflow}, wf))
	wf.Spec.HumanPolicies["reviewers"] = v1alpha1.HumanPolicy{Users: []string{"watcher"}, Groups: []string{"ops"}, SeparationOfDuties: v1alpha1.SeparationExcludeInitiator}
	require.NoError(t, p.kube.Update(t.Context(), wf))

	issuer, sign := testutil.OIDCIssuer(t)
	var err error
	p.inbox.OIDC, err = inbox.NewOIDC(t.Context(), issuer, "inbox", "")
	require.NoError(t, err)
	p.inbox.OIDC.UserClaim, p.inbox.OIDC.UserPrefix = "sub", inbox.UsernamePrefix("", "sub", issuer)
	p.inbox.OIDC.GroupsClaim, p.inbox.OIDC.GroupsPrefix = "groups", inbox.GroupsPrefix("")
	signIn := func(subject string) v1alpha1.Account {
		return v1alpha1.Account{System: v1alpha1.AccountOIDC, ID: issuer + "#" + subject}
	}
	slack := v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/UALICE"}
	record := func(user string, accounts ...v1alpha1.Account) people.Answer {
		return people.Answer{Person: &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Groups: []v1alpha1.PrincipalName{"ops"}, Accounts: accounts}}}
	}
	alice := record("alice", slack, signIn("a1"))
	p.accounts.Store(&map[v1alpha1.Account]people.Answer{slack: alice, signIn("a1"): alice, signIn("b1"): record("bob", signIn("b1"))})
	p.entries = map[string]Person{}

	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	asked := p.ask()
	p.untilAcked(asked)
	p.shown(asked)
	var run string
	for _, q := range p.fs.Sent(func(q fakeslack.Post) bool { return q.Thread == asked.ts && strings.Contains(q.Text, "Run ID: ") }) {
		run = runIDIn.FindStringSubmatch(q.Text)[1]
	}

	web := func(subject, method, path, body string, out any) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+sign(map[string]any{"sub": subject, "groups": []string{"staff"}}))
		w := httptest.NewRecorder()
		p.server.ServeHTTP(w, r)
		if out != nil {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), out), w.Body.String())
		}
		return w
	}
	type tasks struct {
		User  inbox.Admitted   `json:"user"`
		Tasks []inbox.TaskItem `json:"tasks"`
	}

	var who inbox.Admitted
	web("a1", http.MethodGet, "/v1/admitted", "", &who)
	require.Equal(t, inbox.Admitted{Source: inbox.SourceRecord, SignIn: issuer + "#a1",
		User: "alice", Groups: []string{"oidc:staff", "ops"}, Accounts: map[string]string{"oidc": issuer + "#a1"}}, who)

	// The list comes from Temporal's visibility store, which other tests of this package share.
	mine := func(subject string) (ids []string) {
		var list tasks
		web(subject, http.MethodGet, "/v1/tasks", "", &list)
		for _, task := range list.Tasks {
			if strings.HasPrefix(task.ID, run+"/") {
				ids = append(ids, task.ID)
			}
		}
		return ids
	}
	p.soon("bob's group from his record to show him the task", func() bool { return len(mine("b1")) == 1 })
	require.Empty(t, mine("a1"), "the starter's own task is not in her list")

	answer := `{"id": "` + mine("b1")[0] + `", "approved": true}`
	w := web("a1", http.MethodPost, "/v1/tasks/respond", answer, nil)
	require.Contains(t, w.Body.String(), engine.StartedThis)
	require.GreaterOrEqual(t, w.Code, http.StatusBadRequest)

	var stranger inbox.Admitted
	web("c1", http.MethodGet, "/v1/admitted", "", &stranger)
	require.Equal(t, inbox.Admitted{Source: inbox.SourceSignIn, SignIn: issuer + "#c1",
		User: issuer + "#c1", Groups: []string{"oidc:staff"}}, stranger)

	var hers tasks
	web("c1", http.MethodGet, "/v1/tasks", "", &hers)
	require.Equal(t, stranger, hers.User, "the task list names the person as /v1/admitted does")

	w = web("b1", http.MethodPost, "/v1/tasks/respond", answer, nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NoError(t, p.client.GetWorkflow(t.Context(), run, "").Get(t.Context(), nil))
}
