package scim

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// pushed makes the push write a person with the address.
func (p *push) pushed(id, address string) {
	p.t.Helper()
	rest := `,"displayName":"Person ` + id + `"`
	if address != "" {
		rest += `,"emails":[{"value":"` + address + `","type":"work","primary":true}]`
	}
	p.expect(201, "POST", "/scim/v2/Users", userJSON(id, rest))
}

func (p *push) connect(user, address string) (string, bool) {
	p.t.Helper()
	name, ok, err := p.h.Connect(p.t.Context(), slack(user), address)
	require.NoError(p.t, err)
	return name, ok
}

func slackOf(p v1alpha1.Person) (out []string) {
	for _, a := range p.Spec.Accounts {
		if a.System == "slack" {
			out = append(out, a.ID)
		}
	}
	return out
}

// TestTheRuleOfAConnect has each line of the rule on a real API server: the address names exactly one pushed record,
// which is on and has no Slack account, and no record lists this account. Anything else adds nothing.
func TestTheRuleOfAConnect(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	p.pushed("alice", "Alice@example.com")
	p.pushed("bob", "bob@example.com")
	p.pushed("kay", "k@example.com")
	p.pushed("twin1", "twin@example.com")
	p.pushed("twin2", "Twin@Example.com")
	p.pushed("off", "off@example.com")
	p.pushed("held", "held@example.com")
	p.pushed("susp", "susp@example.com")
	p.pushed("uni", "ünï@example.com")
	p.pushed("nomail", "")
	p.pushed("kelvin", "\u212Az@example.com")
	require.NoError(t, admin.Create(t.Context(), &v1alpha1.Person{Namespace: namespace, Name: "other-source", Spec: v1alpha1.PersonSpec{User: "other-source",
		SCIM: &v1alpha1.PersonSCIM{Source: "okta", ExternalID: "o1", Email: "okta@example.com"}}}))
	connectedBefore := metricstest.Value(t, "kw_people_connected_total", map[string]string{"outcome": "connected"})

	// The address is compared in lower case, and the answer is the name that the push gave.
	name, ok := p.connect("U1", "alice@EXAMPLE.com")
	require.True(t, ok)
	require.Equal(t, "Person alice", name)
	require.Equal(t, []string{"T1/U1"}, slackOf(getPerson(t, admin, recordName(t, admin, "alice"))))
	require.EqualValues(t, 1, metricstest.Value(t, "kw_people_connected_total", map[string]string{"outcome": "connected"})-connectedBefore)
	require.NotContains(t, p.logs.String(), "example.com", "no log line has an address")

	// The same account again, for the same record, says the name again and changes nothing.
	name, ok = p.connect("U1", "alice@example.com")
	require.True(t, ok)
	require.Equal(t, "Person alice", name)
	require.Equal(t, []string{"T1/U1"}, slackOf(getPerson(t, admin, recordName(t, admin, "alice"))))

	// Another account for a record that has one, and the same account for another record, add nothing.
	_, ok = p.connect("U2", "alice@example.com")
	require.False(t, ok)
	_, ok = p.connect("U1", "bob@example.com")
	require.False(t, ok)
	require.Empty(t, slackOf(getPerson(t, admin, recordName(t, admin, "bob"))))
	require.Equal(t, []string{"T1/U1"}, slackOf(getPerson(t, admin, recordName(t, admin, "alice"))))

	for what, c := range map[string]struct{ user, address string }{
		"no record has the address":    {"U3", "nobody@example.com"},
		"an empty address":             {"U3", ""},
		"a Kelvin sign for the k":      {"U3", "K@example.com"},
		"two records have the address": {"U3", "twin@example.com"},
		"a record without an address":  {"U3", "nomail@example.com"},
		"non-ASCII on both sides":      {"U3", "ünï@example.com"},
		"a Kelvin sign in the record":  {"U3", "kz@example.com"},
		"another source's record":      {"U3", "okta@example.com"},
	} {
		_, ok := p.connect(c.user, c.address)
		require.False(t, ok, what)
	}
	for _, id := range []string{"kay", "twin1", "twin2", "uni", "nomail", "kelvin"} {
		require.Empty(t, slackOf(getPerson(t, admin, recordName(t, admin, id))), id)
	}

	require.Empty(t, slackOf(getPerson(t, admin, "other-source")))

	// A person who is off, removed or suspended gets nothing, and neither does one that is broken.
	p.expect(200, "PUT", "/scim/v2/Users/"+string(getPerson(t, admin, recordName(t, admin, "off")).UID), userJSON("off", `,"active":false`))
	_, ok = p.connect("U4", "off@example.com")
	require.False(t, ok, "inactive")
	susp := getPerson(t, admin, recordName(t, admin, "susp"))
	susp.Spec.Suspended = true
	require.NoError(t, admin.Update(t.Context(), &susp))
	_, ok = p.connect("U5", "susp@example.com")
	require.False(t, ok, "suspended")

	// A record made by hand has the account: nothing connects, and the log names both records.
	require.NoError(t, admin.Create(t.Context(), &v1alpha1.Person{Namespace: namespace, Name: "by-hand", Spec: v1alpha1.PersonSpec{User: "by-hand", Accounts: []v1alpha1.Account{slack("U6")}}}))
	_, ok = p.connect("U6", "held@example.com")
	require.False(t, ok)
	require.Empty(t, slackOf(getPerson(t, admin, recordName(t, admin, "held"))))
	require.Regexp(t, `level=WARN msg="slack account not connected by address: another record lists it".* record=\S+ other=by-hand`, p.logs.String())
	require.NotContains(t, p.logs.String(), "example.com")
}

func recordName(t *testing.T, admin ctrlclient.Client, externalID string) string {
	t.Helper()
	var l v1alpha1.PersonList
	require.NoError(t, admin.List(t.Context(), &l, ctrlclient.InNamespace(namespace)))
	for _, p := range l.Items {
		if p.Spec.SCIM != nil && p.Spec.SCIM.ExternalID == externalID {
			return p.Name
		}
	}
	t.Fatalf("no record of %s", externalID)
	return ""
}

// TestTwoAccountsRaceForOneRecord has both accounts read the record before either writes it. One wins, and the other
// decides again from the list and finds the record taken.
func TestTwoAccountsRaceForOneRecord(t *testing.T) {
	admin, kube := cluster(t)
	var arrived atomic.Int32
	both := make(chan struct{})
	racing := interceptor.NewClient(kube, interceptor.Funcs{
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			if arrived.Add(1) == 2 {
				close(both)
			}
			if arrived.Load() <= 2 {
				<-both
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	p := newPush(t, racing)
	p.pushed("eve", "eve@example.com")
	arrived.Store(0)

	var wins atomic.Int32
	var wg sync.WaitGroup
	for _, user := range []string{"U1", "U2"} {
		wg.Go(func() {
			if _, ok := p.connect(user, "eve@example.com"); ok {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, wins.Load())
	require.Len(t, slackOf(getPerson(t, admin, recordName(t, admin, "eve"))), 1)
}

// TestAConnectDecidesAgainWhenTheWriteFindsNothing has the first write answer that the record is gone, as it does when
// a push removes and makes it again between the list and the write.
func TestAConnectDecidesAgainWhenTheWriteFindsNothing(t *testing.T) {
	admin, kube := cluster(t)
	var patches atomic.Int32
	p := newPush(t, interceptor.NewClient(kube, interceptor.Funcs{
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			if patches.Add(1) == 1 {
				return apierrors.NewNotFound(schema.GroupResource{Group: "kworkflow.dev", Resource: "people"}, obj.GetName())
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}))
	p.pushed("fay", "fay@example.com")
	patches.Store(0)
	_, ok := p.connect("U1", "fay@example.com")
	require.True(t, ok)
	require.Equal(t, []string{"T1/U1"}, slackOf(getPerson(t, admin, recordName(t, admin, "fay"))))
}

// TestThePolicyAllowsOneSlackAccount has the API server hold the server's account to what a connect does: add one slack
// account to a record that has none and is on, and nothing else. Without the setting it adds none.
func TestThePolicyAllowsOneSlackAccount(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	p.pushed("ann", "ann@example.com")
	p.pushed("ben", "ben@example.com")
	p.pushed("cat", "cat@example.com")
	p.expect(200, "PUT", "/scim/v2/Users/"+string(getPerson(t, admin, recordName(t, admin, "cat")).UID), userJSON("cat", `,"active":false`))
	patch := func(id string, change func(*v1alpha1.Person)) error {
		old := getPerson(t, admin, recordName(t, admin, id))
		next := old.DeepCopy()
		change(next)
		return kube.Patch(t.Context(), next, ctrlclient.MergeFrom(&old))
	}
	addSlack := func(ids ...string) func(*v1alpha1.Person) {
		return func(p *v1alpha1.Person) {
			for _, id := range ids {
				p.Spec.Accounts = append(p.Spec.Accounts, slack(id))
			}
		}
	}

	require.Error(t, patch("ann", addSlack("U1", "U2")), "two accounts")
	require.Error(t, patch("ann", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"ops"} }), "a group")
	require.Error(t, patch("ann", func(p *v1alpha1.Person) { addSlack("U1")(p); p.Spec.Suspended = false; p.Spec.User = "other" }), "another user")
	require.Error(t, patch("cat", addSlack("U9")), "an inactive record")
	require.NoError(t, patch("ann", addSlack("U1")))
	require.Error(t, patch("ann", addSlack("U3")), "a second slack account")
	require.Error(t, patch("ann", func(p *v1alpha1.Person) { p.Spec.Accounts = nil }), "taking every account out")
	require.Error(t, patch("ben", func(p *v1alpha1.Person) { p.Spec.Accounts[0].ID += "x"; addSlack("U7")(p) }), "swapping the sign-in while it adds a slack account")
	require.Error(t, patch("ben", func(p *v1alpha1.Person) { p.Spec.Accounts = []v1alpha1.Account{slack("U7")} }), "swapping the sign-in for a slack account")
	require.Error(t, patch("ben", func(p *v1alpha1.Person) {
		p.Spec.Accounts = append(p.Spec.Accounts, v1alpha1.Account{System: v1alpha1.AccountGitHub, ID: "1"})
	}), "a github account")
	susp := getPerson(t, admin, recordName(t, admin, "ben"))
	susp.Spec.Suspended = true
	require.NoError(t, admin.Update(t.Context(), &susp))
	require.Error(t, patch("ben", addSlack("U4")), "a suspended record")

	// Without the setting, the server adds no slack account at all.
	admin, kube = clusterWith(t, "people.connect.byEmail=false")
	p = newPush(t, kube)
	p.pushed("dan", "dan@example.com")
	_, _, err := p.h.Connect(t.Context(), slack("U1"), "dan@example.com")
	require.Error(t, err)
	require.Contains(t, err.Error(), "ValidatingAdmissionPolicy")
	require.Empty(t, slackOf(getPerson(t, admin, recordName(t, admin, "dan"))))
}
