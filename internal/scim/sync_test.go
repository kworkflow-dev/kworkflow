package scim

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// pocketUser is one person that the provider wants on the client.
type pocketUser struct {
	id, email string
	disabled  bool
}

// sync is one user sync of Pocket ID v3.6.0, ported from its syncUsers, syncUser and scimUserUpToDate. It lists,
// POSTs a person that the list lacks, and writes one whose profile differs, where a disabled person is sent with
// the profile that the list gave, so that only `active` can differ. It DELETEs a listed person that it no
// longer wants. It returns the requests it made.
func (p *push) sync(t *testing.T, users ...pocketUser) []string {
	t.Helper()
	var remote []user
	raw, err := json.Marshal(p.expect(200, "GET", listPath, "")["Resources"])
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &remote))
	var did []string
	for _, u := range users {
		active := !u.disabled
		want := user{Schemas: []string{userSchema}, ExternalID: u.id, UserName: "u-" + u.id, Name: &name{"G", "F"}, Display: "D", Active: &active}
		if u.email != "" {
			want.Emails = []email{{u.email, "work", true}}
		}
		i := slices.IndexFunc(remote, func(r user) bool { return r.ExternalID == u.id })
		if i < 0 {
			body, err := json.Marshal(want)
			require.NoError(t, err)
			status, _ := p.call("POST", "/scim/v2/Users", string(body))
			did = append(did, fmt.Sprint("POST ", u.id, " ", status))
			continue
		}
		have := remote[i]
		if u.disabled {
			want.UserName, want.Name, want.Display, want.Emails = have.UserName, have.Name, have.Display, have.Emails
		}
		var haveName, wantName name
		if have.Name != nil {
			haveName = *have.Name
		}
		if want.Name != nil {
			wantName = *want.Name
		}
		same := func(a, b email) bool { return a.Value == b.Value && a.Primary == b.Primary }
		if have.UserName == want.UserName && haveName == wantName && have.Display == want.Display && *have.Active == *want.Active &&
			slices.EqualFunc(have.Emails, want.Emails, same) {
			continue
		}
		body, err := json.Marshal(want)
		require.NoError(t, err)
		status, _ := p.call("PUT", "/scim/v2/Users/"+have.ID, string(body))
		did = append(did, fmt.Sprint("PUT ", u.id, " ", status))
	}
	for _, r := range remote {
		if !slices.ContainsFunc(users, func(u pocketUser) bool { return u.id == r.ExternalID }) {
			status, _ := p.call("DELETE", "/scim/v2/Users/"+r.ID, "")
			did = append(did, fmt.Sprint("DELETE ", r.ExternalID, " ", status))
		}
	}
	return did
}

func handedOver(t *testing.T, admin ctrlclient.Client, id string, accounts ...v1alpha1.Account) {
	t.Helper()
	require.NoError(t, admin.Create(t.Context(), &v1alpha1.Person{Namespace: namespace, Name: id,
		Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(id), Accounts: accounts, SCIM: &v1alpha1.PersonSCIM{Source: source, ExternalID: id}}}))
}

func signIn(id string) v1alpha1.Account {
	return v1alpha1.Account{System: "oidc", ID: issuer + "#" + id}
}
func slack(id string) v1alpha1.Account { return v1alpha1.Account{System: "slack", ID: "T1/" + id} }

func getPerson(t *testing.T, admin ctrlclient.Client, id string) v1alpha1.Person {
	t.Helper()
	var person v1alpha1.Person
	require.NoError(t, admin.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: id}, &person))
	return person
}

// dropSignIn does what Helm's client-side apply does to a record.
func dropSignIn(t *testing.T, admin ctrlclient.Client, id string) {
	t.Helper()
	person := getPerson(t, admin, id)
	person.Spec.Accounts = slices.DeleteFunc(person.Spec.Accounts, func(a v1alpha1.Account) bool { return a.System == "oidc" })
	require.NoError(t, admin.Update(t.Context(), &person))
}

// A person is turned off at the provider whatever their record lists: a sign-in that a Helm apply dropped, none
// because the record was handed over, or the sign-in of another issuer. Each sync after it asks for nothing.
func TestAPersonWhoseSignInIsMissingIsStillTurnedOff(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	handedOver(t, admin, "dropped", slack("U1"))
	handedOver(t, admin, "none", slack("U2"))
	handedOver(t, admin, "foreign", slack("U3"), v1alpha1.Account{System: "oidc", ID: "https://old.example.com#foreign"})
	on := []pocketUser{{id: "dropped", email: "a@example.com"}, {id: "none"}, {id: "foreign"}}
	off := []pocketUser{{id: "dropped", email: "a@example.com", disabled: true}, {id: "none", disabled: true}, {id: "foreign", disabled: true}}

	require.Equal(t, []string{"PUT dropped 200", "PUT none 200", "PUT foreign 400"}, p.sync(t, on...))
	require.Equal(t, []string{"PUT foreign 400"}, p.sync(t, on...), "a person with another issuer's sign-in fails at each sync until an operator corrects the record")
	dropSignIn(t, admin, "dropped")

	require.Equal(t, []string{"PUT dropped 200", "PUT none 200", "PUT foreign 200"}, p.sync(t, off...))
	require.Empty(t, p.sync(t, off...))
	for _, id := range []string{"dropped", "none", "foreign"} {
		require.Equal(t, v1alpha1.InactiveDisabled, getPerson(t, admin, id).Spec.SCIM.Inactive, id)
	}

	require.ElementsMatch(t, []string{"DELETE dropped 204", "DELETE none 204", "DELETE foreign 204"}, p.sync(t))
	require.Empty(t, p.sync(t))
	for _, id := range []string{"dropped", "none", "foreign"} {
		require.Equal(t, v1alpha1.InactiveRemoved, getPerson(t, admin, id).Spec.SCIM.Inactive, id)
	}
}

// An active person whose record lost the sign-in is written again by the next sync, which puts it back, and the
// sync after that asks for nothing (TestAMissingSignInShowsInTheList).
func TestAMissingSignInShowsInTheList(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	on := []pocketUser{{id: "a1", email: "a@example.com"}, {id: "a2"}}
	require.Equal(t, []string{"POST a1 201", "POST a2 201"}, p.sync(t, on...))
	require.Empty(t, p.sync(t, on...))
	dropSignIn(t, admin, recordOf("a1"))
	dropSignIn(t, admin, recordOf("a2"))
	require.Equal(t, []string{"PUT a1 200", "PUT a2 200"}, p.sync(t, on...))
	require.Empty(t, p.sync(t, on...))
	for _, id := range []string{"a1", "a2"} {
		require.Contains(t, getPerson(t, admin, recordOf(id)).Spec.Accounts, signIn(id))
	}
}

func recordOf(id string) string { return people.NameFor(issuer + "#" + id) }

// A handed-over record that is disabled before its first push has no userName to copy, and is still accepted.
func TestADisabledPersonWithoutAUserNameIsAccepted(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	handedOver(t, admin, "early", slack("U1"))
	off := []pocketUser{{id: "early", disabled: true}}
	require.Equal(t, []string{"PUT early 200"}, p.sync(t, off...))
	require.Empty(t, p.sync(t, off...))
	require.Equal(t, v1alpha1.InactiveDisabled, getPerson(t, admin, "early").Spec.SCIM.Inactive)
	p.expect(201, "POST", "/scim/v2/Users", `{"externalId":"new","active":false}`)
}

// between runs f once, after the handler read the people and before its first write.
func between(kube ctrlclient.WithWatch, f func()) ctrlclient.Client {
	var once sync.Once
	return interceptor.NewClient(kube, interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			once.Do(f)
			return c.Create(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			once.Do(f)
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
}

// When somebody else writes between the handler's list and its write, the handler decides again from the list on.
func TestAWriteDecidesAgainAfterAConflict(t *testing.T) {
	admin, kube := cluster(t)
	ctx := t.Context()
	p := newPush(t, kube)
	holders := func(id string) int {
		var all v1alpha1.PersonList
		require.NoError(t, admin.List(ctx, &all))
		return len(slices.DeleteFunc(all.Items, func(o v1alpha1.Person) bool { return !slices.Contains(o.Spec.Accounts, signIn(id)) }))
	}
	// pushed makes the person and returns their ID, with the handler on the real client until the test hooks it.
	pushed := func(id string) string {
		p.h.Kube = kube
		return p.expect(201, "POST", "/scim/v2/Users", userJSON(id, ""))["id"].(string)
	}

	// A record made by hand takes the user of a create. The create meets "already exists", and the second try
	// finds a record with no scim block and refuses.
	p.h.Kube = between(kube, func() {
		user := issuer + "#r1"
		require.NoError(t, admin.Create(ctx, &v1alpha1.Person{Namespace: namespace, Name: recordOf("r1"),
			Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: []v1alpha1.Account{slack("U1")}}}))
	})
	p.expect(409, "POST", "/scim/v2/Users", userJSON("r1", ""))
	require.Nil(t, getPerson(t, admin, recordOf("r1")).Spec.SCIM)
	require.NotContains(t, p.logs.String(), "panic")

	// Another record lists the sign-in, and the pushed person's record lost it, in between.
	id := pushed("r2")
	p.h.Kube = between(kube, func() {
		dropSignIn(t, admin, recordOf("r2"))
		handedOver(t, admin, "thief", signIn("r2"))
	})
	p.expect(409, "PUT", "/scim/v2/Users/"+id, userJSON("r2", `,"displayName":"N"`))
	require.Equal(t, 1, holders("r2"))

	// The record is deleted in between.
	id = pushed("r3")
	p.h.Kube = between(kube, func() {
		require.NoError(t, admin.Delete(ctx, &v1alpha1.Person{Namespace: namespace, Name: recordOf("r3")}))
	})
	p.expect(404, "PUT", "/scim/v2/Users/"+id, userJSON("r3", `,"displayName":"N"`))

	// An operator adds a Slack account in between. The write that read the record before it would take the
	// account out, so it fails, and the second try keeps it.
	id = pushed("r4")
	dropSignIn(t, admin, recordOf("r4"))
	p.h.Kube = between(kube, func() {
		person := getPerson(t, admin, recordOf("r4"))
		person.Spec.Accounts = append(person.Spec.Accounts, slack("U4"))
		require.NoError(t, admin.Update(ctx, &person))
	})
	p.expect(200, "PUT", "/scim/v2/Users/"+id, userJSON("r4", `,"displayName":"N"`))
	require.ElementsMatch(t, []v1alpha1.Account{slack("U4"), signIn("r4")}, getPerson(t, admin, recordOf("r4")).Spec.Accounts)
}
