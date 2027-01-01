package scim

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

const groupsPath = "/scim/v2/Groups?count=1000&startIndex=1"

// pocketGroup is one group that the provider wants on the client, with the provider's IDs of its members.
type pocketGroup struct {
	id, name string
	members  []string
}

// syncGroups is one group sync of Pocket ID, run after its user sync: it maps the provider's IDs to this server's
// from the user list, lists the groups, POSTs one that the list lacks, writes one whose name or members differ, and
// DELETEs a listed one that it no longer wants. It returns the requests that wrote.
func (p *push) syncGroups(t *testing.T, groups ...pocketGroup) []string {
	t.Helper()
	ours := map[string]string{}
	var users []user
	raw, err := json.Marshal(p.expect(200, "GET", listPath, "")["Resources"])
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &users))
	for _, u := range users {
		ours[u.ExternalID] = u.ID
	}
	var remote []group
	raw, err = json.Marshal(p.expect(200, "GET", groupsPath, "")["Resources"])
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &remote))
	values := func(g group) []string {
		var out []string
		for _, m := range g.Members {
			out = append(out, m.Value)
		}
		slices.Sort(out)
		return out
	}
	var did []string
	for _, g := range groups {
		want := group{Schemas: []string{groupSchema}, ExternalID: g.id, Display: g.name, Members: []member{}}
		for _, m := range g.members {
			want.Members = append(want.Members, member{ours[m]})
		}
		body, err := json.Marshal(want)
		require.NoError(t, err)
		i := slices.IndexFunc(remote, func(r group) bool { return r.ExternalID == g.id })
		switch {
		case i < 0:
			status, _ := p.call("POST", "/scim/v2/Groups", string(body))
			did = append(did, fmt.Sprint("POST ", g.id, " ", status))
		case remote[i].Display != want.Display || !slices.Equal(values(remote[i]), values(want)):
			status, _ := p.call("PUT", "/scim/v2/Groups/"+remote[i].ID, string(body))
			did = append(did, fmt.Sprint("PUT ", g.id, " ", status))
		}
	}
	for _, r := range remote {
		if !slices.ContainsFunc(groups, func(g pocketGroup) bool { return g.id == r.ExternalID }) {
			status, _ := p.call("DELETE", "/scim/v2/Groups/"+r.ID, "")
			did = append(did, fmt.Sprint("DELETE ", r.ExternalID, " ", status))
		}
	}
	return did
}

func getGroup(t *testing.T, admin ctrlclient.Client, externalID string) (g v1alpha1.Group, found bool) {
	t.Helper()
	err := admin.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: people.GroupName(source, externalID)}, &g)
	return g, err == nil
}

// Pocket ID writes a group only when what our list says differs from what it wants, so an answer that differs from
// what it sent would make it write at every sync (the second sync here must write nothing).
func TestPocketIDSyncsGroups(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	ctx := t.Context()
	p.sync(t, pocketUser{id: "a"}, pocketUser{id: "b"}, pocketUser{id: "c"})
	uid := func(id string) types.UID { return getPerson(t, admin, recordOf(id)).UID }
	handMade := &v1alpha1.Group{Namespace: namespace, Name: people.GroupName("another", "x"), Spec: v1alpha1.GroupSpec{Source: "another", ExternalID: "x", DisplayName: "Other"}}
	oddName := &v1alpha1.Group{Namespace: namespace, Name: "g-" + strings.Repeat("1", 32), Spec: v1alpha1.GroupSpec{Source: source, ExternalID: "y", DisplayName: "Odd"}}
	require.NoError(t, admin.Create(ctx, handMade))
	require.NoError(t, admin.Create(ctx, oddName))
	made := sent(t, map[string]string{"resource": "groups", "method": "POST", "outcome": "ok"})

	require.Equal(t, []string{"POST g1 201", "POST g2 201"}, p.syncGroups(t, pocketGroup{"g1", "Site Team", []string{"a", "b"}}, pocketGroup{"g2", "Empty", nil}))
	require.EqualValues(t, 2, sent(t, map[string]string{"resource": "groups", "method": "POST", "outcome": "ok"})-made)
	g1, _ := getGroup(t, admin, "g1")
	require.Equal(t, v1alpha1.GroupSpec{Source: source, ExternalID: "g1", DisplayName: "Site Team", Members: []types.UID{uid("a"), uid("b")}}, g1.Spec)
	g2, _ := getGroup(t, admin, "g2")
	require.Empty(t, g2.Spec.Members)
	listed := p.expect(200, "GET", groupsPath, "")
	require.EqualValues(t, 2, listed["totalResults"], "a group of another source and one with another name aren't listed")
	for _, r := range listed["Resources"].([]any) {
		switch r := r.(map[string]any); r["externalId"] {
		case "g1":
			require.Equal(t, string(g1.UID), r["id"])
		case "g2":
			require.Equal(t, []any{}, r["members"], "an empty group says so")
		}
	}
	require.NotContains(t, p.logs.String(), "Site Team")

	require.Empty(t, p.syncGroups(t, pocketGroup{"g1", "Site Team", []string{"a", "b"}}, pocketGroup{"g2", "Empty", nil}))

	// A member goes out, another comes in, the name changes, and the empty group fills.
	require.Equal(t, []string{"PUT g1 200", "PUT g2 200"}, p.syncGroups(t, pocketGroup{"g1", "Team", []string{"b", "c"}}, pocketGroup{"g2", "Empty", []string{"a"}}))
	g1, _ = getGroup(t, admin, "g1")
	require.Equal(t, "Team", g1.Spec.DisplayName)
	require.Equal(t, []types.UID{uid("b"), uid("c")}, g1.Spec.Members)
	require.Empty(t, p.syncGroups(t, pocketGroup{"g1", "Team", []string{"b", "c"}}, pocketGroup{"g2", "Empty", []string{"a"}}))

	// A push of no groups deletes each group of the source that is named right, and no other.
	require.Equal(t, []string{"DELETE g1 204", "DELETE g2 204"}, p.syncGroups(t))
	_, found := getGroup(t, admin, "g1")
	require.False(t, found)
	for _, g := range []*v1alpha1.Group{handMade, oddName} {
		require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKeyFromObject(g), g))
		require.Empty(t, g.Spec.Members)
	}
	p.expect(404, "DELETE", "/scim/v2/Groups/"+string(g1.UID), "")
	p.expect(404, "DELETE", "/scim/v2/Groups/"+string(handMade.UID), "")
	p.expect(404, "PUT", "/scim/v2/Groups/"+string(oddName.UID), `{"externalId":"y","displayName":"Odd"}`)
}

// A member that no Person of the source has is kept and sent back, and the other members count.
func TestAMemberNobodyKnowsIsKeptAndTheRestCount(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	p.sync(t, pocketUser{id: "a"})
	hand := &v1alpha1.Person{Namespace: namespace, Name: "hand", Spec: v1alpha1.PersonSpec{User: "hand"}}
	require.NoError(t, admin.Create(t.Context(), hand))
	a := getPerson(t, admin, recordOf("a"))
	body := fmt.Sprintf(`{"externalId":"g1","displayName":"Mixed","members":[{"value":%q},{"value":%q},{"value":"no-such-uid"}]}`, a.UID, hand.UID)
	out := p.expect(201, "POST", "/scim/v2/Groups", body)
	require.Len(t, out["members"], 3, "the answer says what was sent")
	g, _ := getGroup(t, admin, "g1")
	require.Equal(t, []types.UID{a.UID, hand.UID, "no-such-uid"}, g.Spec.Members)
	require.Contains(t, p.logs.String(), "scim group has members that count for nobody")
	require.Contains(t, p.logs.String(), "members=2")
	p.expect(200, "PUT", "/scim/v2/Groups/"+out["id"].(string), body)
}

func TestAGroupPushedWrongGetsAClearAnswer(t *testing.T) {
	p := newPush(t, nil)
	long := strings.Repeat("n", 257)
	for body, want := range map[string]string{
		`{"displayName":"G"}`:                                 "externalId and displayName are required",
		`{"externalId":"g"}`:                                  "externalId and displayName are required",
		`{"externalId":"g","displayName":""}`:                 "externalId and displayName are required",
		`{"externalId":"g","displayName":" G"}`:               "can't have control characters or start or end with white space",
		`{"externalId":"g","displayName":"G\n"}`:              "can't have control characters or start or end with white space",
		`{"externalId":"g","displayName":"G\u0000H"}`:         "can't have control characters or start or end with white space",
		`{"externalId":"g","displayName":"` + long + `"}`:     "are over 256 characters",
		`{"externalId":"` + long + `","displayName":"G"}`:     "are over 256 characters",
		`{"externalId":"g","displayName":"G","members":[{}]}`: "a member's value must be the ID of a user",
		`{"externalId":"g","displayName":"G","members":[{"value":"` + strings.Repeat("u", 65) + `"}]}`:                       "a member's value must be the ID of a user",
		`{"externalId":"g","displayName":"G","members":[` + strings.Repeat(`{"value":"u"},`, MaxMembers) + `{"value":"u"}]}`: "at most 10000 in a group",
	} {
		out := p.expect(400, "POST", "/scim/v2/Groups", body)
		require.Contains(t, out["detail"], want, body)
		require.Equal(t, "invalidValue", out["scimType"])
	}
	p.expect(400, "POST", "/scim/v2/Groups", `not json`)
	p.expect(413, "POST", "/scim/v2/Groups", `{"externalId":"g","displayName":"`+strings.Repeat("u", maxGroupBody)+`"}`)
}

// Ten thousand members are stored and sent back whole, and one more is refused, not cut.
func TestAGroupOfTenThousandMembers(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	var members []string
	for i := range MaxMembers {
		members = append(members, fmt.Sprintf(`{"value":"%08d-0000-4000-8000-000000000000"}`, i))
	}
	members = append(members, `{"value":"ffffffff-0000-4000-8000-000000000000"}`)
	body := func(n int) string {
		return `{"externalId":"big","displayName":"Big","members":[` + strings.Join(members[:n], ",") + `]}`
	}
	out := p.expect(201, "POST", "/scim/v2/Groups", body(MaxMembers))
	require.Len(t, out["members"], MaxMembers)
	g, _ := getGroup(t, admin, "big")
	require.Len(t, g.Spec.Members, MaxMembers)
	listed := p.expect(200, "GET", groupsPath, "")
	require.Len(t, listed["Resources"].([]any)[0].(map[string]any)["members"], MaxMembers)
	p.expect(200, "PUT", "/scim/v2/Groups/"+out["id"].(string), body(1))
	out = p.expect(400, "POST", "/scim/v2/Groups", body(MaxMembers+1))
	require.Contains(t, out["detail"], "at most 10000 in a group")
}

// Two groups with one name stand for nobody, so the push that would make them is refused and the log says which.
func TestTwoGroupsWithOneNameAreRefused(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	first := p.expect(201, "POST", "/scim/v2/Groups", `{"externalId":"g1","displayName":"Ops"}`)
	second := p.expect(201, "POST", "/scim/v2/Groups", `{"externalId":"g2","displayName":"Dev"}`)
	out := p.expect(409, "POST", "/scim/v2/Groups", `{"externalId":"g3","displayName":"Ops"}`)
	require.Equal(t, "uniqueness", out["scimType"])
	require.Contains(t, out["detail"], "two groups with one name stand for nobody")
	_, found := getGroup(t, admin, "g3")
	require.False(t, found)
	p.expect(409, "PUT", "/scim/v2/Groups/"+second["id"].(string), `{"externalId":"g2","displayName":"Ops"}`)
	require.Contains(t, p.logs.String(), "scim push refused: another group has this name")
	require.Contains(t, p.logs.String(), people.GroupName(source, "g1"))
	require.NotContains(t, p.logs.String(), "Ops")
	// A group that stands for nobody already, made by hand or by a race, can still be emptied or renamed.
	dup := &v1alpha1.Group{Namespace: namespace, Name: people.GroupName(source, "g4"), Spec: v1alpha1.GroupSpec{Source: source, ExternalID: "g4", DisplayName: "Ops", Members: []types.UID{"x"}}}
	require.NoError(t, admin.Create(t.Context(), dup))
	p.expect(200, "PUT", "/scim/v2/Groups/"+string(dup.UID), `{"externalId":"g4","displayName":"Ops","members":[]}`)
	p.expect(200, "PUT", "/scim/v2/Groups/"+string(dup.UID), `{"externalId":"g4","displayName":"Ops2"}`)
	p.expect(200, "PUT", "/scim/v2/Groups/"+first["id"].(string), `{"externalId":"g1","displayName":"Ops","members":[{"value":"u"}]}`)
	out = p.expect(400, "PUT", "/scim/v2/Groups/"+first["id"].(string), `{"externalId":"g9","displayName":"Ops"}`)
	require.Contains(t, out["detail"], "externalId can't change")
}

func TestTheGroupLimitStopsACreate(t *testing.T) {
	_, kube := cluster(t)
	p := newPush(t, kube)
	p.h.limit = 1
	p.expect(201, "POST", "/scim/v2/Groups", `{"externalId":"g1","displayName":"A"}`)
	p.expect(201, "POST", "/scim/v2/Groups", `{"externalId":"g1","displayName":"A"}`)
	_, out := p.call("POST", "/scim/v2/Groups", `{"externalId":"g2","displayName":"B"}`)
	require.Contains(t, out["detail"], "at most 1 groups")
	require.Contains(t, p.logs.String(), "too many groups")
}

// When somebody else writes between the handler's list and its write, the handler decides again from the list on.
func TestAGroupWriteDecidesAgainAfterAConflict(t *testing.T) {
	admin, kube := cluster(t)
	ctx := t.Context()
	p := newPush(t, kube)
	made := func(externalID, name string) string {
		p.h.Kube = kube
		return p.expect(201, "POST", "/scim/v2/Groups", `{"externalId":"`+externalID+`","displayName":"`+name+`"}`)["id"].(string)
	}

	// An operator renames the group in between. The push keeps the name that it says.
	id := made("r1", "One")
	p.h.Kube = between(kube, func() {
		g, _ := getGroup(t, admin, "r1")
		g.Spec.DisplayName = "Renamed"
		require.NoError(t, admin.Update(ctx, &g))
	})
	p.expect(200, "PUT", "/scim/v2/Groups/"+id, `{"externalId":"r1","displayName":"One","members":[{"value":"m"}]}`)
	g, _ := getGroup(t, admin, "r1")
	require.Equal(t, "One", g.Spec.DisplayName)
	require.Equal(t, []types.UID{"m"}, g.Spec.Members)

	// The group is deleted in between.
	id = made("r2", "Two")
	p.h.Kube = between(kube, func() {
		require.NoError(t, admin.Delete(ctx, &v1alpha1.Group{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: people.GroupName(source, "r2")}}))
	})
	p.expect(404, "PUT", "/scim/v2/Groups/"+id, `{"externalId":"r2","displayName":"Two","members":[{"value":"m"}]}`)
	// The group is deleted and made again in between. A DELETE for the old group deletes nothing of the new one.
	id = made("r6", "Six")
	var once sync.Once
	p.h.Kube = interceptor.NewClient(kube, interceptor.Funcs{Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
		once.Do(func() {
			require.NoError(t, admin.Delete(ctx, &v1alpha1.Group{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: people.GroupName(source, "r6")}}))
			require.NoError(t, admin.Create(ctx, &v1alpha1.Group{Namespace: namespace, Name: people.GroupName(source, "r6"), Spec: v1alpha1.GroupSpec{Source: source, ExternalID: "r6", DisplayName: "Six"}}))
		})
		return c.Delete(ctx, obj, opts...)
	}})
	p.expect(404, "DELETE", "/scim/v2/Groups/"+id, "")
	_, found := getGroup(t, admin, "r6")
	require.True(t, found)
	p.h.Kube = between(kube, func() {
		require.NoError(t, admin.Create(ctx, &v1alpha1.Group{Namespace: namespace, Name: people.GroupName(source, "r3"), Spec: v1alpha1.GroupSpec{Source: source, ExternalID: "r3", DisplayName: "Three"}}))
	})

	// Another server creates the group in between: this create meets "already exists" and fills the group in.
	p.expect(201, "POST", "/scim/v2/Groups", `{"externalId":"r3","displayName":"Three","members":[{"value":"m"}]}`)
	g, _ = getGroup(t, admin, "r3")
	require.Equal(t, []types.UID{"m"}, g.Spec.Members)
}

func TestTwoServersPushTheSameGroupAtOnce(t *testing.T) {
	admin, kube := cluster(t)
	servers := []*push{newPush(t, kube), newPush(t, kube)}
	var wg sync.WaitGroup
	ids := make([]string, 8)
	for i := range ids {
		wg.Go(func() {
			status, out := servers[i%2].call("POST", "/scim/v2/Groups", `{"externalId":"g1","displayName":"Ops"}`)
			if status == 201 {
				ids[i] = out["id"].(string)
			}
		})
	}
	wg.Wait()
	for _, id := range ids {
		require.Equal(t, ids[0], id)
		require.NotEmpty(t, id)
	}
	var l v1alpha1.GroupList
	require.NoError(t, admin.List(t.Context(), &l, ctrlclient.InNamespace(namespace)))
	require.Len(t, l.Items, 1)
}

// A server that somebody took over writes only Groups of its own source, and nothing beside the spec.
func TestTheAdmissionPolicyHoldsTheServerToPushedGroups(t *testing.T) {
	admin, kube := cluster(t)
	ctx := t.Context()
	mk := func(externalID string, f func(*v1alpha1.Group)) *v1alpha1.Group {
		g := &v1alpha1.Group{Namespace: namespace, Name: people.GroupName(source, externalID), Spec: v1alpha1.GroupSpec{Source: source, ExternalID: externalID, DisplayName: externalID}}
		if f != nil {
			f(g)
		}
		return g
	}
	for what, g := range map[string]*v1alpha1.Group{
		"another source": mk("c1", func(g *v1alpha1.Group) { g.Spec.Source = "okta" }),
		"a label":        mk("c2", func(g *v1alpha1.Group) { g.Labels = map[string]string{"a": "b"} }),
		"an annotation":  mk("c3", func(g *v1alpha1.Group) { g.Annotations = map[string]string{"a": "b"} }),
		"a finalizer":    mk("c4", func(g *v1alpha1.Group) { g.Finalizers = []string{"example.com/x"} }),
		"an owner that doesn't exist": mk("c5", func(g *v1alpha1.Group) {
			g.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "gone", UID: "00000000-0000-0000-0000-000000000000"}}
		}),
	} {
		require.ErrorContains(t, kube.Create(ctx, g), "ValidatingAdmissionPolicy", what)
	}
	require.NoError(t, kube.Create(ctx, mk("ok", nil)))
	own := mk("ok", nil)
	require.NoError(t, kube.Get(ctx, ctrlclient.ObjectKeyFromObject(own), own))
	for what, change := range map[string]func(*v1alpha1.Group){
		"a label":       func(g *v1alpha1.Group) { g.Labels = map[string]string{"a": "b"} },
		"an annotation": func(g *v1alpha1.Group) { g.Annotations = map[string]string{"a": "b"} },
		"a finalizer":   func(g *v1alpha1.Group) { g.Finalizers = []string{"example.com/x"} },
	} {
		changed := own.DeepCopy()
		change(changed)
		require.ErrorContains(t, kube.Patch(ctx, changed, ctrlclient.MergeFrom(own)), "ValidatingAdmissionPolicy", what)
	}
	changed := own.DeepCopy()
	changed.Spec.Members = []types.UID{"m"}
	require.NoError(t, kube.Patch(ctx, changed, ctrlclient.MergeFrom(own)))

	// It can't change or delete a Group of another source, which an operator may have written as a grant.
	theirs := mk("x", func(g *v1alpha1.Group) { g.Spec.Source = "okta"; g.Name = "g-" + strings.Repeat("a", 32) })
	require.NoError(t, admin.Create(ctx, theirs))
	before := theirs.DeepCopy()
	theirs.Spec.Members = []types.UID{"m"}
	require.ErrorContains(t, kube.Patch(ctx, theirs, ctrlclient.MergeFrom(before)), "ValidatingAdmissionPolicy")
	require.ErrorContains(t, kube.Delete(ctx, before), "ValidatingAdmissionPolicy")
	require.NoError(t, kube.Delete(ctx, own))
}

// The answer of a task holds the groups of whoever answers, and the inbox refuses one over 64 KiB as JSON. A person in
// the most groups with the longest ASCII names still fits, with little room for a reason.
func TestTheLongestGroupNamesFitAResponse(t *testing.T) {
	name := strings.Repeat("s", 63) + ":" + strings.Repeat("n", maxName)
	r := engine.Response{Responder: "u", Approved: true}
	for range people.MaxPushedGroups {
		r.Groups = append(r.Groups, name)
	}
	require.Equal(t, 64644, r.Size(), "docs/auth.md says 64,644 bytes")
	require.Less(t, r.Size(), engine.MaxResponseSize)
	r.Groups[0] = strings.Repeat("<", maxName)
	require.Greater(t, r.Size(), engine.MaxResponseSize, "docs/auth.md says a name with < takes more")
}
