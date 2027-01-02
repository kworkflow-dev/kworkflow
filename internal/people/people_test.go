package people

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	sigsyaml "sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const namespace = "kworkflow"

// The chart derives the same names, as its test "names each record after its user" shows
// for the same users.
func TestNameFor(t *testing.T) {
	for user, want := range map[string]string{
		"alice":                          "alice",
		"alice.smith":                    "alice.smith",
		"alice@example.com":              "u-ff8d9819fc0e12bf0d24892e45987e24",
		"Alice":                          "u-3bc51062973c458d5a6f2d8d64a02324",
		"https://idp.example.com#a1b2c3": "u-2867a05d6b77a2316b7f3a9d29cf2728",
		strings.Repeat("a", 253):         strings.Repeat("a", 253),
		strings.Repeat("a", 254):         "u-136496c2a16a22b58bbd01529b66d851",
	} {
		require.Equal(t, want, NameFor(user), user)
	}
}

func TestReserved(t *testing.T) {
	for _, name := range []string{"system:admin", "kworkflow:slack-bridge", "machine:ci:build"} {
		require.True(t, Reserved(name), name)
	}
	for _, name := range []string{"alice", "oidc:system:masters", "systems", "machine"} {
		require.False(t, Reserved(name), name)
	}
}

func person(user string, change ...func(*v1alpha1.Person)) v1alpha1.Person {
	p := v1alpha1.Person{Namespace: namespace, Name: NameFor(user), Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user)}}
	for _, f := range change {
		f(&p)
	}
	return p
}

func groups(n int) []v1alpha1.PrincipalName {
	var list []v1alpha1.PrincipalName
	for i := range n {
		list = append(list, v1alpha1.PrincipalName(fmt.Sprintf("g%d", i)))
	}
	return list
}

func slack(id string) v1alpha1.Account {
	return v1alpha1.Account{System: v1alpha1.AccountSlack, ID: id}
}

func github(id string) v1alpha1.Account {
	return v1alpha1.Account{System: v1alpha1.AccountGitHub, ID: id}
}

// inactive has a person's identity provider make them inactive.
func inactive(why v1alpha1.PersonInactive) func(*v1alpha1.Person) {
	return func(p *v1alpha1.Person) {
		p.Spec.SCIM = &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "id-" + p.Name, Inactive: why}
	}
}

// listing has a person list accounts.
func listing(accounts ...v1alpha1.Account) func(*v1alpha1.Person) {
	return func(p *v1alpha1.Person) { p.Spec.Accounts = accounts }
}

// A lookup by name has three answers. Only a name that no record has gets the zero Answer,
// which lets the person in as before there were records.
func TestLookupByUser(t *testing.T) {
	records := []v1alpha1.Person{
		person("alice", func(p *v1alpha1.Person) { p.Spec.Groups = groups(MaxGroups) }),
		person("suspended", func(p *v1alpha1.Person) { p.Spec.Suspended = true }),
		person("misnamed", func(p *v1alpha1.Person) { p.Name = "someone-else" }),
		person("misnamed-and-suspended@example.com", func(p *v1alpha1.Person) { p.Name, p.Spec.Suspended = "u-1", true }),
		person("disabled", inactive(v1alpha1.InactiveDisabled)),
		person("removed", inactive(v1alpha1.InactiveRemoved)),
		person("inactive-and-suspended", inactive(v1alpha1.InactiveDisabled), func(p *v1alpha1.Person) { p.Spec.Suspended = true }),
		person("on", func(p *v1alpha1.Person) { p.Spec.SCIM = &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "1"} }),
		person("crowded", func(p *v1alpha1.Person) { p.Spec.Groups = groups(MaxGroups + 1) }),
		person("grouped", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"dev", "system:masters"} }),
		person("elsewhere", listing(v1alpha1.Account{System: "discord", ID: "a1"})),
		person("twice"),
		person("twice", func(p *v1alpha1.Person) { p.Name = "twice-again" }),
	}
	// elsewhere has an account in a system that a later version adds. A server of this version
	// lets the person in during that upgrade.
	for _, user := range []string{"alice", "elsewhere", "on"} {
		found := byUser(user, records)
		require.Empty(t, found.Refused)
		require.Equal(t, user, found.Person.Name)
	}

	for _, user := range []string{"bob", "someone-else", "Alice", ""} {
		require.Equal(t, Answer{}, byUser(user, records), user)
	}

	for user, reason := range map[string]string{
		"suspended":                          "suspended",
		"disabled":                           "inactive at its identity provider (Disabled)",
		"removed":                            "inactive at its identity provider (Removed)",
		"inactive-and-suspended":             "suspended",
		"misnamed":                           "NameMismatch",
		"misnamed-and-suspended@example.com": "NameMismatch",
		"crowded":                            "more than 32 groups",
		"grouped":                            "reserved group",
		"twice":                              "more than one Person",
		"system:admin":                       "reserved",
		"kworkflow:bridge":                   "reserved",
		"machine:ci":                         "reserved",
	} {
		answer := byUser(user, records)
		require.Nil(t, answer.Person, user)
		require.Contains(t, answer.Refused, reason, user)
	}
}

// An account that two records list stands for neither person, and each of the two still has a
// name that a sign-in finds. An account of a suspended person is refused, and only one that no
// record lists gets the zero Answer.
func TestAnAccountTwoRecordsListStandsForNobody(t *testing.T) {
	shared, own := slack("T1/U1"), slack("T1/U2")
	records := []v1alpha1.Person{
		person("alice", listing(shared, own)),
		person("bob", listing(shared)),
		person("carol", func(p *v1alpha1.Person) { p.Spec.Suspended, p.Spec.Accounts = true, []v1alpha1.Account{slack("T1/U3")} }),
		person("dave", listing(slack("T1/U4")), inactive(v1alpha1.InactiveRemoved)),
	}
	answer := byAccount(shared, records)
	require.Nil(t, answer.Person)
	require.Contains(t, answer.Refused, "Conflict")

	require.Equal(t, "alice", byAccount(own, records).Person.Name)
	require.Equal(t, Answer{}, byAccount(slack("T1/U9"), records))
	require.Equal(t, Answer{}, byAccount(github("T1/U2"), records))
	suspended := byAccount(slack("T1/U3"), records)
	require.Nil(t, suspended.Person)
	require.Contains(t, suspended.Refused, "suspended")
	gone := byAccount(slack("T1/U4"), records)
	require.Nil(t, gone.Person)
	require.Contains(t, gone.Refused, "inactive")

	require.Equal(t, "alice", byUser("alice", records).Person.Name)
	require.Equal(t, "bob", byUser("bob", records).Person.Name)

	claimed := claims(records)
	for i, want := range []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionFalse} {
		require.Equal(t, want, meta.FindStatusCondition(conditions(&records[i], claimed), ConditionConflict).Status, records[i].Name)
	}
}

func TestTwoRecordsWithOneScimIdentityConflict(t *testing.T) {
	pushed := func(id string) func(*v1alpha1.Person) {
		return func(p *v1alpha1.Person) { p.Spec.SCIM = &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: id} }
	}
	records := []v1alpha1.Person{
		person("alice", pushed("1")),
		person("bob", pushed("1"), func(p *v1alpha1.Person) { p.Spec.SCIM.Inactive = v1alpha1.InactiveDisabled }),
		person("carol", pushed("2")),
		person("dave", func(p *v1alpha1.Person) { p.Spec.SCIM = &v1alpha1.PersonSCIM{Source: "other", ExternalID: "1"} }),
		person("erin"),
	}
	claimed := claims(records)
	for i, want := range []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionFalse, metav1.ConditionFalse} {
		require.Equal(t, want, meta.FindStatusCondition(conditions(&records[i], claimed), ConditionConflict).Status, records[i].Name)
	}
	for _, user := range []string{"alice", "carol"} {
		require.Equal(t, user, byUser(user, records).Person.Name)
	}
	require.Contains(t, byUser("bob", records).Refused, "inactive")
}

// cluster is an API server with the CRDs and the namespace.
func cluster(t *testing.T, crds ...string) (*rest.Config, ctrlclient.Client) {
	t.Helper()
	if len(crds) == 0 {
		crds = []string{filepath.Join("..", "..", "deploy", "crds")}
	}
	cfg := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: crds, ErrorIfCRDPathMissing: true}).Config
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	require.NoError(t, kube.Create(t.Context(), &corev1.Namespace{Name: namespace}))
	return cfg, kube
}

// watch follows the people of cfg until the test ends.
func watch(t *testing.T, cfg *rest.Config, kube ctrlclient.Client) *Index {
	t.Helper()
	return watchWith(t, cfg, kube.Status(), slog.New(slog.DiscardHandler))
}

func watchWith(t *testing.T, cfg *rest.Config, status ctrlclient.SubResourceWriter, logger *slog.Logger) *Index {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	g, ctx := errgroup.WithContext(ctx)
	x, err := Watch(ctx, g, cfg, namespace, logger)
	require.NoError(t, err)
	g.Go(func() error { x.WriteConditions(ctx, status); return nil })
	t.Cleanup(func() {
		cancel()
		require.NoError(t, g.Wait())
	})
	return x
}

func TestTheCRDRefusesWhatItCan(t *testing.T) {
	_, kube := cluster(t)
	create := func(p v1alpha1.Person) error { return kube.Create(t.Context(), &p) }

	require.NoError(t, create(person("alice", func(p *v1alpha1.Person) {
		p.Spec.Groups, p.Spec.Accounts = groups(MaxGroups), []v1alpha1.Account{slack("T1/U1"), github("583231"),
			{System: v1alpha1.AccountOIDC, ID: "https://id.example.com#0a1b2c3d-subject"}}
	})))
	require.NoError(t, create(person("alice@example.com")))
	require.NoError(t, create(person(strings.Repeat("a", 253))))
	require.NoError(t, create(person(strings.Repeat("a", 254))))

	for name, c := range map[string]struct {
		person v1alpha1.Person
		want   string
	}{
		"a name other than a valid user":  {person("bob", func(p *v1alpha1.Person) { p.Name = "robert" }), "metadata.name must be spec.user"},
		"a readable name for an email":    {person("bob@example.com", func(p *v1alpha1.Person) { p.Name = "bob" }), "metadata.name must be spec.user"},
		"a system: user":                  {person("system:admin"), "can't start with"},
		"a kworkflow: user":               {person("kworkflow:bridge"), "can't start with"},
		"a machine: user":                 {person("machine:ci"), "can't start with"},
		"a hashed name for a valid user":  {person(strings.Repeat("b", 253), func(p *v1alpha1.Person) { p.Name = "u-" + strings.Repeat("0", 32) }), "metadata.name must be spec.user"},
		"a name error without the docs":   {person("bob", func(p *v1alpha1.Person) { p.Name = "robert" }), "docs/auth.md#people-and-their-records"},
		"a user after a space":            {person(" bob"), "white space"},
		"a user before a space":           {person("bob "), "white space"},
		"a user before a no-break space":  {person("bob\u00a0"), "white space"},
		"a user before a line break":      {person("bob\n"), "white space"},
		"a machine: group":                {person("bob", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"machine:ci"} }), "can't start with"},
		"a system: group":                 {person("bob", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"system:masters"} }), "can't start with"},
		"a kworkflow: group":              {person("bob", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"kworkflow:admins"} }), "can't start with"},
		"more than 32 groups":             {person("bob", func(p *v1alpha1.Person) { p.Spec.Groups = groups(MaxGroups + 1) }), "must have at most 32 items"},
		"an account in an unknown system": {person("bob", listing(v1alpha1.Account{System: "discord", ID: "a1"})), "Unsupported value"},
		"an account without an ID":        {person("bob", listing(v1alpha1.Account{System: v1alpha1.AccountSlack})), "spec.accounts[0].id"},
		"a GitHub login as the ID":        {person("bob", listing(github("octocat"))), "not the login"},
		"a GitHub ID of 20 digits":        {person("bob", listing(github(strings.Repeat("9", 20)))), "not the login"},
		"no user":                         {person("", func(p *v1alpha1.Person) { p.Name = "nobody" }), "spec.user"},
	} {
		require.ErrorContains(t, create(c.person), c.want, name)
	}
	for name, id := range map[string]string{"lower case": "t1/u1", "a user alone": "U1", "the user first": "U1/T1", "the header's prefix": "slack:T1/U1",
		"a blank at the end": "T1/U1 ", "an email": "bob@example.com", "a third part": "T1/U1/U2"} {
		err := create(person("bob", listing(slack(id))))
		require.ErrorContains(t, err, "a slack id is <team ID>/<user ID>", name)
	}
	const idp = "https://id.example.com#"
	var signIns []v1alpha1.Account
	for _, id := range []string{"https://id.example.com/realms/main#a1", "https://id.example.com/#a1", "https://id.example.com:8443#a1", "http://localhost:1411#a1",
		idp + "1234567890", idp + "auth0|a1", idp + "alice@example.com", idp + "a#1", idp + strings.Repeat("a", 512-len(idp))} {
		signIns = append(signIns, v1alpha1.Account{System: v1alpha1.AccountOIDC, ID: id})
	}
	require.NoError(t, create(person("dana", listing(signIns...))))
	tooLong := v1alpha1.Account{System: v1alpha1.AccountOIDC, ID: idp + strings.Repeat("a", 513-len(idp))}
	require.ErrorContains(t, create(person("bob", listing(tooLong))), "Too long")
	for name, id := range map[string]string{"a subject alone": "a1b2c3", "no subject": idp, "no issuer": "#a1b2c3",
		"an email": "bob@example.com", "a blank at the end": idp + "a1b2c3 ", "a blank in the issuer": "https://id.example.com /#a1",
		"a tab in the issuer": "https://id.example.com\t#a1", "a tab in the subject": idp + "a\t1", "a subject after a line break": idp + "\na1",
		"an issuer with a query": "https://id.example.com?tenant=a#a1"} {
		err := create(person("bob", listing(v1alpha1.Account{System: v1alpha1.AccountOIDC, ID: id})))
		require.ErrorContains(t, err, "an oidc id is <issuer>#<subject>", name)
	}
	require.NoError(t, create(person("grid", listing(slack("E0123/W0456")))))

	var alice v1alpha1.Person
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: "alice"}, &alice))
	alice.Spec.User = "alice.smith"
	require.ErrorContains(t, kube.Update(t.Context(), &alice), "user can't change")
}

// A push owns the scim block and nothing else. GitOps applies source and externalID again and again,
// and each apply leaves the inactive that the push wrote. Once set, source and externalID can't change, and
// an operator may add the block to a record that has none.
func TestAPushedInactiveSurvivesAGitOpsApply(t *testing.T) {
	_, kube := cluster(t)
	apply := func(owner string, spec map[string]any) error {
		obj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": v1alpha1.GroupVersion.String(), "kind": "Person",
			"metadata": map[string]any{"name": "jane", "namespace": namespace}, "spec": spec,
		}}
		return kube.Apply(t.Context(), ctrlclient.ApplyConfigurationFromUnstructured(obj), ctrlclient.FieldOwner(owner), ctrlclient.ForceOwnership)
	}
	handover := func(source, id string) map[string]any {
		return map[string]any{"user": "jane", "scim": map[string]any{"source": source, "externalID": id}}
	}
	get := func() v1alpha1.Person {
		var p v1alpha1.Person
		require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: "jane"}, &p))
		return p
	}

	require.NoError(t, apply("git", map[string]any{"user": "jane"}))
	require.Nil(t, get().Spec.SCIM)
	require.NoError(t, apply("git", handover("pocket-id", "1")), "an operator adds the block to a record without one")
	require.NoError(t, apply("push", map[string]any{"user": "jane", "scim": map[string]any{
		"source": "pocket-id", "externalID": "1", "inactive": "Disabled", "email": "jane@example.com"}}))
	require.NoError(t, apply("git", handover("pocket-id", "1")))
	require.Equal(t, &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "1", Inactive: v1alpha1.InactiveDisabled, Email: "jane@example.com"}, get().Spec.SCIM)

	taken := get()
	taken.Spec.SCIM = nil
	require.ErrorContains(t, kube.Update(t.Context(), &taken), "scim can't be taken out")
	require.ErrorContains(t, kube.Patch(t.Context(), &taken, ctrlclient.RawPatch(types.MergePatchType, []byte(`{"spec":{"scim":null}}`))), "scim can't be taken out")
	require.NotNil(t, get().Spec.SCIM)
	require.ErrorContains(t, apply("git", handover("pocket-id", "2")), "externalID can't change")
	require.ErrorContains(t, apply("git", handover("other", "1")), "source can't change")
	require.ErrorContains(t, apply("push", map[string]any{"user": "jane", "scim": map[string]any{"source": "pocket-id", "externalID": "1", "inactive": "Gone"}}), "Unsupported value")

	for _, source := range ReservedSources {
		fresh := map[string]any{"user": source + "-person", "scim": map[string]any{"source": source, "externalID": "1"}}
		obj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": v1alpha1.GroupVersion.String(), "kind": "Person",
			"metadata": map[string]any{"name": source + "-person", "namespace": namespace}, "spec": fresh,
		}}
		require.ErrorContains(t, kube.Create(t.Context(), obj), "source can't be system, kworkflow, machine, oidc or kubeadm", source)
	}
}

// YAML 1.1 reads off as a boolean, and helm template makes the key false of it. The values as text
// go through the chart, which refuses off and renders inactive.
func TestTheChartTakesInactiveFromYAMLText(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	render := func(key string) (string, error) {
		values := filepath.Join(t.TempDir(), "values.yaml")
		text := "people:\n  records:\n    - user: carol\n      scim: {source: pocket-id, externalID: \"1\", " + key + ": Disabled}\n"
		require.NoError(t, os.WriteFile(values, []byte(text), 0o600))
		out, err := exec.CommandContext(t.Context(), "helm", "template", "kw", filepath.Join("..", "..", "charts", "kworkflow"),
			"--set", "responseSigning.publicKeys={k}", "-s", "templates/people.yaml", "-f", values).CombinedOutput()
		return string(out), err
	}
	out, err := render("inactive")
	require.NoError(t, err, out)
	require.Contains(t, out, "inactive: Disabled")
	out, err = render("off")
	require.Error(t, err)
	require.Contains(t, out, "has the field false")
}

// The chart refuses an entry with a field that it doesn't list, so its list is the CRD's.
func TestTheChartKnowsEveryFieldOfAPerson(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_people.yaml"))
	require.NoError(t, err)
	var crd apiextensionsv1.CustomResourceDefinition
	require.NoError(t, yaml.Unmarshal(raw, &crd))
	fields := slices.Collect(maps.Keys(crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties))

	template, err := os.ReadFile(filepath.Join("..", "..", "charts", "kworkflow", "templates", "people.yaml"))
	require.NoError(t, err)
	listed := regexp.MustCompile(`omit \. ((?:"\w+" ?)+)`).FindSubmatch(template)
	require.NotNil(t, listed, "the template's list of fields")
	require.ElementsMatch(t, fields, strings.Fields(strings.ReplaceAll(string(listed[1]), `"`, "")))

	nested := slices.Collect(maps.Keys(crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["scim"].Properties))
	listed = regexp.MustCompile(`range \$field, \$_ := omit \. ((?:"\w+" ?)+)`).FindAllSubmatch(template, -1)[1]
	require.ElementsMatch(t, nested, strings.Fields(strings.ReplaceAll(string(listed[1]), `"`, "")))
}

// The API server takes each record and group of the example, and the server would mark none.
func TestTheExampleRecordsAreAccepted(t *testing.T) {
	_, kube := cluster(t)
	file, err := os.Open(filepath.Join("..", "..", "examples", "people", "people.yaml"))
	require.NoError(t, err)
	defer file.Close()
	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	users, groups := 0, 0
	for {
		var u unstructured.Unstructured
		if err := decoder.Decode(&u.Object); err == io.EOF {
			break
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, namespace, u.GetNamespace())
		require.NoError(t, kube.Create(t.Context(), &u), u.GetName())
		if u.GetKind() == "Group" {
			if spec, found, _ := unstructured.NestedMap(u.Object, "spec", "scim"); found {
				require.Equal(t, GroupName(spec["source"].(string), spec["externalID"].(string)), u.GetName())
			}
			groups++
			continue
		}
		user, _, _ := unstructured.NestedString(u.Object, "spec", "user")
		require.Equal(t, NameFor(user), u.GetName())
		users++
	}
	require.Equal(t, 5, users)
	require.Equal(t, 2, groups)
}

func acts(t *testing.T, x *Index, user string) bool {
	answer, err := x.Lookup(t.Context(), user)
	return err == nil && answer.Person != nil
}

func statusOf(t *testing.T, kube ctrlclient.Client, name, kind string) metav1.ConditionStatus {
	var p v1alpha1.Person
	if err := kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: name}, &p); err != nil {
		return metav1.ConditionStatus(err.Error())
	}
	if c := meta.FindStatusCondition(p.Status.Conditions, kind); c != nil {
		return c.Status
	}
	return ""
}

// The CRD can't check a hashed name, so the server does: the record whose name is not its
// user's hash gets NameMismatch and its user is refused. Two records that list one account
// both get Conflict, until one of them is gone.
func TestTheServerMarksWhatTheCRDCanNotRefuse(t *testing.T) {
	cfg, kube := cluster(t)
	shared := []v1alpha1.Account{slack("T1/U1")}
	for _, p := range []v1alpha1.Person{
		person("alice", func(p *v1alpha1.Person) { p.Spec.Accounts = append([]v1alpha1.Account{slack("T1/U2")}, shared...) }),
		person("bob", listing(shared...)),
		person("carol@example.com", func(p *v1alpha1.Person) {
			p.Name, p.Spec.Accounts = "u-00000000000000000000000000000000", []v1alpha1.Account{github("42")}
		}),
		person("dave", func(p *v1alpha1.Person) {
			p.Spec.Suspended, p.Spec.Accounts = true, []v1alpha1.Account{github("43")}
		}),
	} {
		require.NoError(t, kube.Create(t.Context(), &p))
	}
	x := watch(t, cfg, kube)
	wait := testutil.Scale(20 * time.Second)
	eventually := func(name, kind string, want metav1.ConditionStatus) {
		t.Helper()
		require.Eventually(t, func() bool { return statusOf(t, kube, name, kind) == want }, wait, 50*time.Millisecond,
			"%s of %s: %s", kind, name, statusOf(t, kube, name, kind))
	}
	eventually("u-00000000000000000000000000000000", ConditionNameMismatch, metav1.ConditionTrue)
	eventually("alice", ConditionNameMismatch, metav1.ConditionFalse)
	eventually("alice", ConditionConflict, metav1.ConditionTrue)
	eventually("bob", ConditionConflict, metav1.ConditionTrue)

	answer, err := x.Lookup(t.Context(), "carol@example.com")
	require.NoError(t, err)
	require.Contains(t, answer.Refused, "NameMismatch")
	answer, err = x.Lookup(t.Context(), "alice")
	require.NoError(t, err)
	require.Equal(t, "alice", answer.Person.Name)

	answer, err = x.Account(t.Context(), shared[0])
	require.NoError(t, err)
	require.Contains(t, answer.Refused, "Conflict")
	answer, err = x.Account(t.Context(), slack("T1/U2"))
	require.NoError(t, err)
	require.Equal(t, "alice", answer.Person.Name)
	answer, err = x.Account(t.Context(), slack("T1/U9"))
	require.NoError(t, err)
	require.Equal(t, Answer{}, answer)
	for system, want := range map[v1alpha1.AccountSystem]bool{v1alpha1.AccountSlack: true, v1alpha1.AccountGitHub: false} {
		holds, err := x.Holds(t.Context(), system)
		require.NoError(t, err)
		require.Equal(t, want, holds, "%s: a suspended or broken record counts for nothing", system)
	}

	bob := person("bob")
	require.NoError(t, kube.Delete(t.Context(), &bob))
	eventually("alice", ConditionConflict, metav1.ConditionFalse)
	require.Eventually(t, func() bool {
		answer, err := x.Account(t.Context(), shared[0])
		return err == nil && answer.Person != nil && answer.Person.Name == "alice"
	}, wait, 50*time.Millisecond)
}

// An upgrade that skipped the CRDs has the older kinds and no Person. The server then stops
// with what to do. An API server that doesn't answer is no reason to stop, and a lookup
// fails until it does.
func TestWatchFailsWithoutTheCRD(t *testing.T) {
	older, err := filepath.Glob(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_[^pg]*.yaml"))
	require.NoError(t, err)
	require.Len(t, older, 3)
	cfg, _ := cluster(t, older...)
	g, ctx := errgroup.WithContext(t.Context())
	_, err = Watch(ctx, g, cfg, namespace, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	stopped := make(chan error, 1)
	go func() { stopped <- g.Wait() }()
	select {
	case err := <-stopped:
		require.ErrorContains(t, err, "apply the new CRDs")
	case <-time.After(testutil.Scale(30 * time.Second)):
		t.Fatal("the watch didn't stop")
	}

	t.Run("an API server that is away", func(t *testing.T) {
		away, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		require.NoError(t, away.Close())
		ctx, cancel := context.WithCancel(t.Context())
		g, ctx := errgroup.WithContext(ctx)
		tried := make(logged, 1)
		x, err := Watch(ctx, g, &rest.Config{Host: "http://" + away.Addr().String()}, namespace, slog.New(slog.NewTextHandler(tried, nil)))
		require.NoError(t, err)
		select {
		case line := <-tried:
			require.Contains(t, line, "watch people")
		case <-time.After(testutil.Scale(30 * time.Second)):
			t.Fatal("the watch never tried the API server")
		}
		_, err = x.Lookup(t.Context(), "alice")
		require.ErrorIs(t, err, ErrNotListed)
		_, err = x.Account(t.Context(), slack("T1/U1"))
		require.ErrorIs(t, err, ErrNotListed)
		_, err = x.Holds(t.Context(), v1alpha1.AccountGitHub)
		require.ErrorIs(t, err, ErrNotListed)
		require.ErrorIs(t, x.Listed(t.Context()), ErrNotListed)
		cancel()
		require.NoError(t, g.Wait())
	})
}

// A server whose Role on people is missing watches a list that the API server refuses. The
// records never count as listed, so nobody is let in as "no record".
func TestALookupFailsWhileTheServerMayNotListPeople(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	stranger, err := env.AddUser(envtest.User{Name: "no-role"}, nil)
	require.NoError(t, err)
	kube, err := ctrlclient.New(stranger.Config(), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	x := watch(t, stranger.Config(), kube)
	require.Eventually(t, func() bool { return x.informer.Load() != nil }, testutil.Scale(30*time.Second), 20*time.Millisecond)
	require.Never(t, func() bool {
		_, err := x.Lookup(t.Context(), "alice")
		return err == nil
	}, 2*time.Second, 50*time.Millisecond)
	require.ErrorIs(t, x.Listed(t.Context()), ErrNotListed)
}

// failing is a status writer whose first updates fail with errs, in turn.
type failing struct {
	ctrlclient.SubResourceWriter
	mu   sync.Mutex
	errs []error
}

func (f *failing) Update(ctx context.Context, obj ctrlclient.Object, opts ...ctrlclient.SubResourceUpdateOption) error {
	f.mu.Lock()
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		f.mu.Unlock()
		return err
	}
	f.mu.Unlock()
	return f.SubResourceWriter.Update(ctx, obj, opts...)
}

func (f *failing) left() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.errs)
}

// The API server refuses the first two passes over three records. The server logs one line for
// each pass, with the number of records and one error, and writes the conditions after retryAfter.
func TestAConditionThatFailedToWriteIsWrittenLater(t *testing.T) {
	retry := retryAfter
	retryAfter = 50 * time.Millisecond
	t.Cleanup(func() { retryAfter = retry })
	cfg, kube := cluster(t)
	names := []string{"u-00000000000000000000000000000001", "u-00000000000000000000000000000002", "u-00000000000000000000000000000003"}
	for i, name := range names {
		p := person(fmt.Sprintf("p%d@example.com", i), func(p *v1alpha1.Person) { p.Name = name })
		require.NoError(t, kube.Create(t.Context(), &p))
	}
	status := &failing{SubResourceWriter: kube.Status()}
	for range 2 * len(names) {
		status.errs = append(status.errs, errors.New("the API server is busy"))
	}
	lines := make(logged, 1)
	watchWith(t, cfg, status, slog.New(slog.NewTextHandler(lines, nil)))
	for _, name := range names {
		require.Eventually(t, func() bool { return statusOf(t, kube, name, ConditionNameMismatch) == metav1.ConditionTrue },
			testutil.Scale(20*time.Second), 20*time.Millisecond, name)
	}
	line := <-lines
	require.Contains(t, line, "level=ERROR")
	require.Contains(t, line, "records=3")
	require.Equal(t, 1, strings.Count(line, "the API server is busy"), line)
}

// Two records that share a GitHub ID, a record with two of them, and a person whom two records
// name can't act by their account, so none of them counts. A record beside them does.
func TestOnlyAGitHubIDThatStandsForSomebodyCounts(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	misnamed := func(p *v1alpha1.Person) { p.Name = "u-00000000000000000000000000000000" }
	create := func(people ...v1alpha1.Person) {
		t.Helper()
		for i := range people {
			require.NoError(t, kube.Create(t.Context(), &people[i]))
		}
	}
	holds := func(records int) bool {
		t.Helper()
		require.Eventually(t, func() bool {
			all, err := x.records(t.Context())
			return err == nil && len(all) == records
		}, testutil.Scale(20*time.Second), 20*time.Millisecond)
		holds, err := x.Holds(t.Context(), v1alpha1.AccountGitHub)
		require.NoError(t, err)
		return holds
	}
	create(person("alice", listing(github("1"))), person("bob", listing(github("1"))))
	require.False(t, holds(2), "one ID in two records")
	create(person("carol", listing(github("2"), github("3"))))
	require.False(t, holds(3), "two IDs in one record")
	create(person("dave@example.com", listing(github("4"))), person("dave@example.com", misnamed))
	require.False(t, holds(5), "two records for one user")
	create(person("frank", listing(github("6")), inactive(v1alpha1.InactiveRemoved)))
	require.False(t, holds(6), "an inactive person")
	create(person("erin", listing(github("5"))))
	require.True(t, holds(7))
}

// The controller follows the records only once it leads, which can be long after they were
// listed. Follow then calls at once, also when there is no record, and again after a change.
func TestFollowCallsOnceAndAfterEachChange(t *testing.T) {
	cfg, kube := cluster(t)
	ctx, cancel := context.WithCancel(t.Context())
	g, ctx := errgroup.WithContext(ctx)
	x, err := Watch(ctx, g, cfg, namespace, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return x.Listed(ctx) == nil }, testutil.Scale(20*time.Second), 20*time.Millisecond)
	calls := make(chan bool)
	g.Go(func() error {
		x.Follow(ctx, func() error {
			holds, err := x.Holds(ctx, v1alpha1.AccountGitHub)
			select {
			case calls <- holds:
			case <-ctx.Done():
			}
			return err
		})
		return nil
	})
	next := func() bool {
		t.Helper()
		select {
		case holds := <-calls:
			return holds
		case <-time.After(testutil.Scale(20 * time.Second)):
			t.Fatal("Follow didn't call")
			return false
		}
	}
	require.False(t, next())
	bob := person("bob", listing(github("42")))
	require.NoError(t, kube.Create(t.Context(), &bob))
	require.True(t, next(), "the record is in the copy before the call")
	require.NoError(t, kube.Delete(t.Context(), &bob))
	require.False(t, next())
	cancel()
	require.NoError(t, g.Wait())
}

// Two servers write the same condition, and the API server refuses the later write with a
// conflict. That server logs nothing, and writes when the watch brings the newer record.
func TestAWriteThatLosesToAnotherServerIsNoError(t *testing.T) {
	cfg, kube := cluster(t)
	carol := person("carol@example.com", func(p *v1alpha1.Person) { p.Name = "u-00000000000000000000000000000000" })
	require.NoError(t, kube.Create(t.Context(), &carol))
	status := &failing{SubResourceWriter: kube.Status(),
		errs: []error{apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("people").GroupResource(), carol.Name, nil)}}
	var log strings.Builder
	logger := slog.New(slog.NewTextHandler(writer(func(p []byte) (int, error) {
		status.mu.Lock()
		defer status.mu.Unlock()
		return log.Write(p)
	}), nil))
	watchWith(t, cfg, status, logger)
	require.Eventually(t, func() bool { return status.left() == 0 }, testutil.Scale(20*time.Second), 20*time.Millisecond)

	groupless := carol.DeepCopy()
	carol.Spec.Groups = []v1alpha1.PrincipalName{"dev"}
	require.NoError(t, kube.Patch(t.Context(), &carol, ctrlclient.MergeFrom(groupless)))
	require.Eventually(t, func() bool { return statusOf(t, kube, carol.Name, ConditionNameMismatch) == metav1.ConditionTrue },
		testutil.Scale(20*time.Second), 20*time.Millisecond)
	status.mu.Lock()
	defer status.mu.Unlock()
	require.Empty(t, log.String())
}

type writer func([]byte) (int, error)

func (w writer) Write(p []byte) (int, error) { return w(p) }

// The server loses its Role after it listed the records, and its watch ends. /readyz stays
// ready and a lookup answers from the copy, so kw_kube_watch_errors_total is what shows it.
func TestAWatchThatStaysBrokenIsCounted(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	kube, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	server, err := env.AddUser(envtest.User{Name: "server"}, nil)
	require.NoError(t, err)
	alice := person("alice")
	binding := &rbacv1.RoleBinding{Namespace: namespace, Name: "server-people",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "server-people"},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "server"}}}
	for _, obj := range []ctrlclient.Object{
		&corev1.Namespace{Name: namespace}, &alice,
		&rbacv1.Role{Namespace: namespace, Name: "server-people",
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"people", "groups"}, Verbs: []string{"get", "list", "watch"}}}},
		binding,
	} {
		require.NoError(t, kube.Create(t.Context(), obj))
	}
	proxy, through := cut(t, server.Config())
	x := watchWith(t, through, kube.Status(), slog.New(slog.DiscardHandler))
	require.Eventually(t, func() bool { return acts(t, x, "alice") }, testutil.Scale(30*time.Second), 50*time.Millisecond)
	errs := func() float64 {
		return metricstest.Value(t, "kw_kube_watch_errors_total", map[string]string{"watch": "people"})
	}
	listed := errs()

	require.NoError(t, kube.Delete(t.Context(), binding))
	proxy.set(true)
	proxy.set(false)
	require.Eventually(t, func() bool { return errs() > listed }, testutil.Scale(60*time.Second), 50*time.Millisecond)
	require.True(t, acts(t, x, "alice"), "the server keeps its copy")
	require.NoError(t, x.Listed(t.Context()))
}

// logged passes on the first log line and drops the rest.
type logged chan string

func (l logged) Write(p []byte) (int, error) {
	select {
	case l <- string(p):
	default:
	}
	return len(p), nil
}

// cuttable forwards connections to an API server until cut, and again after mend.
type cuttable struct {
	net.Listener
	target string

	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

// cut returns a proxy to the API server of cfg, and cfg through the proxy.
func cut(t *testing.T, cfg *rest.Config) (*cuttable, *rest.Config) {
	t.Helper()
	target, err := url.Parse(cfg.Host)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &cuttable{Listener: listener, target: target.Host}
	go proxy.serve()
	t.Cleanup(func() {
		_ = listener.Close()
		proxy.set(true)
	})
	through := rest.CopyConfig(cfg)
	through.Host = "https://" + listener.Addr().String()
	return proxy, through
}

func (c *cuttable) serve() {
	for {
		conn, err := c.Accept()
		if err != nil {
			return
		}
		c.mu.Lock()
		if c.down {
			c.mu.Unlock()
			_ = conn.Close()
			continue
		}
		upstream, err := net.Dial("tcp", c.target)
		if err != nil {
			c.mu.Unlock()
			_ = conn.Close()
			continue
		}
		c.conns = append(c.conns, conn, upstream)
		c.mu.Unlock()
		go func() { _, _ = io.Copy(upstream, conn); _ = upstream.Close() }()
		go func() { _, _ = io.Copy(conn, upstream); _ = conn.Close() }()
	}
}

func (c *cuttable) set(down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down = down
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = nil
}

// The server's watch drops for watchOutage, and an admin suspends alice meanwhile. The
// server keeps its copy while the API server is away, so alice still acts. Once the API
// server is back, she is refused within suspensionSeen.
func TestASuspensionDuringAWatchOutageIsSeenOnceTheWatchReturns(t *testing.T) {
	const watchOutage = 3 * time.Second
	suspensionSeen := testutil.Scale(15 * time.Second)

	cfg, kube := cluster(t)
	proxy, through := cut(t, cfg)

	alice := person("alice")
	require.NoError(t, kube.Create(t.Context(), &alice))
	x := watch(t, through, kube)
	require.Eventually(t, func() bool { return acts(t, x, "alice") }, testutil.Scale(20*time.Second), 50*time.Millisecond)

	proxy.set(true)
	acting := alice.DeepCopy()
	alice.Spec.Suspended = true
	require.NoError(t, kube.Patch(t.Context(), &alice, ctrlclient.MergeFrom(acting)))
	time.Sleep(watchOutage)
	require.True(t, acts(t, x, "alice"), "the server keeps its copy while the API server is away")

	proxy.set(false)
	require.Eventually(t, func() bool {
		answer, err := x.Lookup(t.Context(), "alice")
		return err == nil && strings.Contains(answer.Refused, "suspended")
	}, suspensionSeen, 50*time.Millisecond, "alice still acts %s after the API server came back", suspensionSeen)
}

// confirm has x compare its copy with live every 20 ms and answer for a second after the last match.
func confirm(t *testing.T, x *Index, live ctrlclient.Reader) {
	t.Helper()
	x.maxAge, x.confirmEvery = time.Second, 20*time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); x.Confirm(ctx, live) }()
	t.Cleanup(func() { cancel(); <-done })
}

// The watch breaks and stays broken. While no record changes, the copy still matches and alice
// goes on. Once an admin suspends her, she and everyone else get no answer within the limit. When
// the watch is back, she is refused, and nothing lets her act in between.
func TestASuspensionThatTheWatchMissesHoldsWithinTheLimit(t *testing.T) {
	cfg, kube := cluster(t)
	proxy, through := cut(t, cfg)
	alice := person("alice", listing(slack("T1/U1"), github("42")))
	require.NoError(t, kube.Create(t.Context(), &alice))
	x := watch(t, through, kube)
	wait := testutil.Scale(30 * time.Second)
	// A broken watch can't bring the status that the server writes, so wait until the copy has it.
	require.Eventually(t, func() bool {
		var copied v1alpha1.Person
		return x.cache.Get(t.Context(), ctrlclient.ObjectKeyFromObject(&alice), &copied) == nil && meta.IsStatusConditionFalse(copied.Status.Conditions, ConditionConflict)
	}, wait, 20*time.Millisecond)
	confirm(t, x, kube)
	matched := func(after time.Time) func() bool {
		return func() bool { at := x.confirmed.Load(); return at != nil && at.After(after) }
	}
	require.Eventually(t, matched(time.Now()), wait, 5*time.Millisecond)

	proxy.set(true)
	require.Eventually(t, matched(time.Now().Add(x.maxAge)), wait, 5*time.Millisecond, "a broken watch that misses nothing")
	require.Eventually(t, func() bool { return acts(t, x, "alice") }, wait, 5*time.Millisecond)

	acting := alice.DeepCopy()
	alice.Spec.Suspended = true
	require.NoError(t, kube.Patch(t.Context(), &alice, ctrlclient.MergeFrom(acting)))
	require.Eventually(t, func() bool {
		_, err := x.Lookup(t.Context(), "alice")
		return errors.Is(err, ErrOld)
	}, wait, 5*time.Millisecond)
	_, err := x.Account(t.Context(), slack("T1/U1"))
	require.ErrorIs(t, err, ErrOld)
	holds, err := x.Holds(t.Context(), v1alpha1.AccountGitHub)
	require.NoError(t, err)
	require.True(t, holds, "the gateway goes on with the copy")
	require.NoError(t, x.Listed(t.Context()), "/readyz stays ready")

	proxy.set(false)
	deadline := time.Now().Add(testutil.Scale(60 * time.Second))
	for answer, err := x.Lookup(t.Context(), "alice"); !strings.Contains(answer.Refused, "suspended"); answer, err = x.Lookup(t.Context(), "alice") {
		require.Nil(t, answer.Person, "alice acts on the old copy")
		require.True(t, time.Now().Before(deadline), "no refusal: %v", err)
		time.Sleep(time.Millisecond)
	}
}

// away is a reader that fails while down is set.
type away struct {
	ctrlclient.Reader
	down atomic.Bool
}

func (a *away) List(ctx context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	if a.down.Load() {
		return errors.New("the API server is away")
	}
	return a.Reader.List(ctx, list, opts...)
}

// Nobody can say whether a copy is current while the API server doesn't answer, so the limit counts
// then too. The gauge says since when.
func TestACopyThatNothingConfirmsStopsAnswering(t *testing.T) {
	cfg, kube := cluster(t)
	lines := make(logged, 1)
	x := watchWith(t, cfg, kube.Status(), slog.New(slog.NewTextHandler(lines, nil)))
	live := &away{Reader: kube}
	confirm(t, x, live)
	answers := func(want error) {
		t.Helper()
		require.Eventually(t, func() bool {
			_, err := x.Lookup(t.Context(), "alice")
			return errors.Is(err, want)
		}, testutil.Scale(20*time.Second), 5*time.Millisecond)
	}
	answers(nil)
	live.down.Store(true)
	answers(ErrOld)
	line := <-lines
	require.Contains(t, line, "level=WARN")
	require.Contains(t, line, "the API server is away")
	require.InDelta(t, x.confirmed.Load().Unix(), metricstest.Value(t, "kw_people_confirmed_timestamp_seconds", nil), 0)
	live.down.Store(false)
	answers(nil)
}

// moving is a reader for Confirm while the records never rest. After each list one record changes,
// one goes and one comes, and x has all three before it compares. So no list equals the copy.
type moving struct {
	ctrlclient.Client
	x      *Index
	name   string
	starts []time.Time
	// moved is closed after 20 lists.
	moved chan struct{}
	// wrong says that a comparison confirmed another time than that of the list before it.
	wrong atomic.Bool
	// stuck, when set, makes the list hold a change that x never gets.
	stuck atomic.Pointer[func(*metav1.PartialObjectMetadataList)]
}

func (m *moving) List(ctx context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	ctx = context.WithoutCancel(ctx)
	if list.GetObjectKind().GroupVersionKind().Kind == "GroupList" {
		return m.Client.List(ctx, list, opts...)
	}
	n := len(m.starts)
	if n >= 3 && (m.x.confirmed.Load().Before(m.starts[n-3]) || m.x.confirmed.Load().After(m.starts[n-2])) {
		m.wrong.Store(true)
	}
	if m.starts = append(m.starts, time.Now()); n == 20 {
		close(m.moved)
	}
	if err := m.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if stuck := m.stuck.Load(); stuck != nil {
		(*stuck)(list.(*metav1.PartialObjectMetadataList))
	}
	changes, goes, comes := person(m.name), person(fmt.Sprintf("%s-%d", m.name, n)), person(fmt.Sprintf("%s-%d", m.name, n+1))
	round := fmt.Sprintf("round-%d", n)
	patch := fmt.Appendf(nil, `{"spec":{"groups":[%q]}}`, round)
	if err := errors.Join(m.Patch(ctx, &changes, ctrlclient.RawPatch(types.MergePatchType, patch)), m.Delete(ctx, &goes), m.Create(ctx, &comes)); err != nil {
		return err
	}
	for start := time.Now(); time.Since(start) < testutil.Scale(20*time.Second); time.Sleep(time.Millisecond) {
		records, err := m.x.records(ctx)
		if err != nil {
			return err
		}
		has := func(name string, group ...v1alpha1.PrincipalName) bool {
			return slices.ContainsFunc(records, func(p v1alpha1.Person) bool { return p.Name == name && slices.Equal(p.Spec.Groups, group) })
		}
		if has(m.name, v1alpha1.PrincipalName(round)) && has(comes.Name) && !has(goes.Name) {
			return nil
		}
	}
	return errors.New("the copy doesn't follow")
}

func move(t *testing.T, x *Index, kube ctrlclient.Client, name string) *moving {
	t.Helper()
	for _, p := range []v1alpha1.Person{person(name), person(name + "-0")} {
		require.NoError(t, kube.Create(t.Context(), &p))
	}
	m := &moving{Client: kube, x: x, name: name, moved: make(chan struct{})}
	confirm(t, x, m)
	return m
}

// An import changes records faster than the server can compare them. The copy follows, so each
// comparison still confirms the list before it.
func TestRecordsThatKeepChangingDoNotStopTheAnswers(t *testing.T) {
	cfg, kube := cluster(t)
	m := move(t, watch(t, cfg, kube), kube, "bob")
	<-m.moved
	require.False(t, m.wrong.Load(), "a comparison confirmed nothing, or the time of its own list")
}

// The watch misses one change and delivers all others.
func TestAWatchThatIsStuckOnOneRecordStopsTheAnswers(t *testing.T) {
	cfg, kube := cluster(t)
	alice := person("alice")
	require.NoError(t, kube.Create(t.Context(), &alice))
	isAlice := func(p metav1.PartialObjectMetadata) bool { return p.Name == "alice" }
	for name, stuck := range map[string]func(*metav1.PartialObjectMetadataList){
		"changed": func(l *metav1.PartialObjectMetadataList) {
			l.Items[slices.IndexFunc(l.Items, isAlice)].ResourceVersion = l.ResourceVersion
		},
		"came": func(l *metav1.PartialObjectMetadataList) {
			dave := metav1.PartialObjectMetadata{}
			dave.Name, dave.UID, dave.ResourceVersion = "dave", "dave", l.ResourceVersion
			l.Items = append(l.Items, dave)
		},
		"went": func(l *metav1.PartialObjectMetadataList) { l.Items = slices.DeleteFunc(l.Items, isAlice) },
	} {
		t.Run(name, func(t *testing.T) {
			x := watch(t, cfg, kube)
			m := move(t, x, kube, name)
			<-m.moved
			m.stuck.Store(&stuck)
			require.Eventually(t, func() bool {
				_, err := x.Lookup(t.Context(), "alice")
				return errors.Is(err, ErrOld)
			}, testutil.Scale(20*time.Second), 5*time.Millisecond)
		})
	}
}

// group is the Group of source and id, in the group name, with these members.
func group(source, id, name string, members ...types.UID) v1alpha1.Group {
	return v1alpha1.Group{Namespace: namespace, Name: GroupName(source, id),
		Spec: v1alpha1.GroupSpec{SCIM: &v1alpha1.GroupSCIM{Source: source, ExternalID: id, DisplayName: name, Members: members}}}
}

// pushed makes a person come from source.
func pushed(source string) func(*v1alpha1.Person) {
	return func(p *v1alpha1.Person) {
		p.Spec.SCIM = &v1alpha1.PersonSCIM{Source: source, ExternalID: "id-" + p.Name}
	}
}

// groupsOf is what x says of the person who is stored as name, read from the API server so that it has a UID.
func groupsOf(t *testing.T, x *Index, kube ctrlclient.Client, name string) ([]string, string, error) {
	t.Helper()
	var p v1alpha1.Person
	if err := kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: NameFor(name)}, &p); err != nil {
		return nil, "", err
	}
	return x.Groups(t.Context(), &p)
}

// becomes waits until name has exactly these groups, and nothing refused them.
func becomes(t *testing.T, x *Index, kube ctrlclient.Client, name string, want ...string) {
	t.Helper()
	var got []string
	var refused string
	require.Eventually(t, func() bool {
		var err error
		got, refused, err = groupsOf(t, x, kube, name)
		return err == nil && refused == "" && slices.Equal(got, want)
	}, testutil.Scale(30*time.Second), 10*time.Millisecond, "%s has %v (refused: %q), want %v", name, got, refused, want)
}

// A member has the record's groups and <source>:<displayName> of each group that lists the person's UID, and
// a change counts at once. A removed member, an empty group and a renamed group show.
func TestAMemberHasTheGroupsOfTheRecordAndThePushedOnes(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"), func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"ops"} })
	require.NoError(t, kube.Create(t.Context(), &alice))
	site := group("pocket-id", "g1", "Site Team", alice.UID)
	require.NoError(t, kube.Create(t.Context(), &site))
	becomes(t, x, kube, "alice", "ops", "pocket-id:Site Team")

	renamed := site.DeepCopy()
	site.Spec.SCIM.DisplayName = "Sites"
	require.NoError(t, kube.Patch(t.Context(), &site, ctrlclient.MergeFrom(renamed)))
	becomes(t, x, kube, "alice", "ops", "pocket-id:Sites")

	emptied := site.DeepCopy()
	site.Spec.SCIM.Members = nil
	require.NoError(t, kube.Patch(t.Context(), &site, ctrlclient.MergeFrom(emptied)))
	becomes(t, x, kube, "alice", "ops")
}

// Only a pushed person of the group's source is a member. A member UID that no Person has, that belongs to
// a person who was deleted and made again, or that a person of another source has, counts for nobody.
func TestOnlyAPushedMemberOfTheSameSourceCounts(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	for name, change := range map[string]func(*v1alpha1.Person){"same": pushed("pocket-id"), "other": pushed("entra"), "byhand": func(*v1alpha1.Person) {}, "again": pushed("pocket-id")} {
		p := person(name, change)
		require.NoError(t, kube.Create(t.Context(), &p))
	}
	uid := func(name string) types.UID {
		var p v1alpha1.Person
		require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: name}, &p))
		return p.UID
	}
	old := uid("again")
	require.NoError(t, kube.Delete(t.Context(), &v1alpha1.Person{Namespace: namespace, Name: "again"}))
	again := person("again", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &again))
	site := group("pocket-id", "g1", "Site Team", uid("same"), uid("other"), uid("byhand"), old, "no-such-uid")
	require.NoError(t, kube.Create(t.Context(), &site))
	becomes(t, x, kube, "same", "pocket-id:Site Team")
	for _, name := range []string{"other", "byhand", "again"} {
		becomes(t, x, kube, name)
	}
}

// A person whom the provider made inactive, or whom an admin suspended, gets nothing from a group.
func TestAnInactiveMemberGetsNothingFromAGroup(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	bob := person("bob", pushed("pocket-id"), func(p *v1alpha1.Person) { p.Spec.SCIM.Inactive = v1alpha1.InactiveDisabled })
	carol := person("carol", pushed("pocket-id"), func(p *v1alpha1.Person) { p.Spec.Suspended = true })
	for _, p := range []*v1alpha1.Person{&bob, &carol} {
		require.NoError(t, kube.Create(t.Context(), p))
	}
	site := group("pocket-id", "g1", "Site Team", bob.UID, carol.UID)
	require.NoError(t, kube.Create(t.Context(), &site))
	for _, name := range []string{"bob", "carol"} {
		require.Eventually(t, func() bool {
			got, refused, err := groupsOf(t, x, kube, name)
			return err == nil && refused != "" && got == nil
		}, testutil.Scale(30*time.Second), 10*time.Millisecond, name)
	}
}

// Two Groups with one source and displayName stand for nobody, as two Persons with one account do. Each is
// another name once one is renamed. A Group with the wrong name for its source and ID counts for nothing and
// doesn't spoil the name of a right one.
func TestTwoGroupsWithOneNameStandForNobody(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	one, two := group("pocket-id", "g1", "Site Team", alice.UID), group("pocket-id", "g2", "Site Team", alice.UID)
	for _, g := range []*v1alpha1.Group{&one, &two} {
		require.NoError(t, kube.Create(t.Context(), g))
	}
	becomes(t, x, kube, "alice")
	renamed := two.DeepCopy()
	two.Spec.SCIM.DisplayName = "Site Team 2"
	require.NoError(t, kube.Patch(t.Context(), &two, ctrlclient.MergeFrom(renamed)))
	becomes(t, x, kube, "alice", "pocket-id:Site Team", "pocket-id:Site Team 2")
}

func TestAGroupNamedWrongCountsForNobody(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	wrong := group("pocket-id", "g1", "Site Team", alice.UID)
	wrong.Name = "g-" + strings.Repeat("0", 32)
	right := group("pocket-id", "g2", "Site Team", alice.UID)
	for _, g := range []*v1alpha1.Group{&wrong, &right} {
		require.NoError(t, kube.Create(t.Context(), g))
	}
	becomes(t, x, kube, "alice", "pocket-id:Site Team")
	require.NoError(t, kube.Delete(t.Context(), &right))
	becomes(t, x, kube, "alice")
}

// A Group that an operator's finalizer keeps after its delete counts for nobody, so that a removal takes the rights away at once.
func TestAGroupBeingDeletedCountsForNobody(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	held := group("pocket-id", "g1", "Site Team", alice.UID)
	held.Finalizers = []string{"example.com/hold"}
	require.NoError(t, kube.Create(t.Context(), &held))
	becomes(t, x, kube, "alice", "pocket-id:Site Team")
	require.NoError(t, kube.Delete(t.Context(), &held))
	becomes(t, x, kube, "alice")
}

// The name of a pushed group says its source. The source has no colon, so a displayName with one makes
// no other source's name, and the CRD refuses a source that has one. An own group that equals a pushed
// name is a grant of its own, and shows once.
func TestAGroupNameSaysItsSource(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("a"), func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"a:b:c", "dev"} })
	require.NoError(t, kube.Create(t.Context(), &alice))
	tricky := group("a", "g1", "b:c", alice.UID)
	require.NoError(t, kube.Create(t.Context(), &tricky))
	becomes(t, x, kube, "alice", "a:b:c", "dev")

	colon := group("a:b", "g2", "x")
	require.ErrorContains(t, kube.Create(t.Context(), &colon), "source")
	for _, source := range []string{"oidc", "kubeadm"} {
		reserved := group(source, "g3", "x")
		require.ErrorContains(t, kube.Create(t.Context(), &reserved), "source can't be")
	}
}

// What Groups returns is sorted and has no name twice, so the same person gives the same slice each time
// and the caches of access reviews hit.
func TestGroupsComeSortedAndOnce(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"), func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"zed", "pocket-id:B", "ops"} })
	require.NoError(t, kube.Create(t.Context(), &alice))
	for i, name := range []string{"B", "Z", "A", "M"} {
		g := group("pocket-id", fmt.Sprint(i), name, alice.UID)
		require.NoError(t, kube.Create(t.Context(), &g))
	}
	want := []string{"ops", "pocket-id:A", "pocket-id:B", "pocket-id:M", "pocket-id:Z", "zed"}
	becomes(t, x, kube, "alice", want...)
	for range 20 {
		got, _, err := groupsOf(t, x, kube, "alice")
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

// A person in more than 200 pushed groups is refused, and the reason names no group.
func TestAPersonInTooManyGroupsIsRefused(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	for i := range MaxPushedGroups {
		g := group("pocket-id", fmt.Sprint(i), fmt.Sprintf("team-%d", i), alice.UID)
		require.NoError(t, kube.Create(t.Context(), &g))
	}
	require.Eventually(t, func() bool {
		got, refused, err := groupsOf(t, x, kube, "alice")
		return err == nil && refused == "" && len(got) == MaxPushedGroups
	}, testutil.Scale(60*time.Second), 20*time.Millisecond, "exactly 200 groups are not refused")
	over := group("pocket-id", "over", "team-over", alice.UID)
	require.NoError(t, kube.Create(t.Context(), &over))
	require.Eventually(t, func() bool {
		got, refused, err := groupsOf(t, x, kube, "alice")
		return err == nil && got == nil && strings.Contains(refused, "more than 200") && !strings.Contains(refused, "team-")
	}, testutil.Scale(60*time.Second), 20*time.Millisecond)
}

// Hand-made and pushed Groups count together toward the 200 of a person.
func TestAPersonInTooManyHandMadeGroupsIsRefused(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	for i := range MaxPushedGroups / 2 {
		g := group("pocket-id", fmt.Sprint(i), fmt.Sprintf("team-%d", i), alice.UID)
		require.NoError(t, kube.Create(t.Context(), &g))
	}
	for i := range MaxPushedGroups/2 + 1 {
		g := byHand(fmt.Sprintf("team-%d", i), "alice")
		require.NoError(t, kube.Create(t.Context(), &g))
	}
	require.Eventually(t, func() bool {
		got, refused, err := groupsOf(t, x, kube, "alice")
		return err == nil && got == nil && strings.Contains(refused, "more than 200")
	}, testutil.Scale(60*time.Second), 20*time.Millisecond)
}

// A group of 10,000 members fits the API server, takes under 1 MiB, and a lookup of one member in it is fast.
func TestAGroupOfTenThousandMembers(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	members := []types.UID{alice.UID}
	for i := 1; i < 10000; i++ {
		members = append(members, types.UID(fmt.Sprintf("%08d-0000-4000-8000-000000000000", i)))
	}
	big := group("pocket-id", "g1", "Everyone", members...)
	require.NoError(t, kube.Create(t.Context(), &big))
	size, err := json.Marshal(big)
	require.NoError(t, err)
	require.Less(t, len(size), 1<<20)
	becomes(t, x, kube, "alice", "pocket-id:Everyone")
	start := time.Now()
	for range 100 {
		_, _, err := groupsOf(t, x, kube, "alice")
		require.NoError(t, err)
	}
	require.Less(t, time.Since(start), testutil.Scale(10*time.Second), "100 lookups, %d bytes of JSON", len(size))
}

// The watch of the Groups misses one change and delivers all others. The copy may not answer then, and
// says so for the groups too.
func TestAWatchThatIsStuckOnAGroupStopsTheAnswers(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	alice := person("alice", pushed("pocket-id"))
	require.NoError(t, kube.Create(t.Context(), &alice))
	site := group("pocket-id", "g1", "Site Team", alice.UID)
	require.NoError(t, kube.Create(t.Context(), &site))
	becomes(t, x, kube, "alice", "pocket-id:Site Team")
	bump := func(rv string) string { n, _ := strconv.Atoi(rv); return strconv.Itoa(n + 1000) }
	for name, stuck := range map[string]func(*metav1.PartialObjectMetadataList){
		"changed": func(l *metav1.PartialObjectMetadataList) { l.Items[0].ResourceVersion = bump(l.ResourceVersion) },
		"came": func(l *metav1.PartialObjectMetadataList) {
			dave := metav1.PartialObjectMetadata{}
			dave.Name, dave.UID, dave.ResourceVersion = "dave", "dave", bump(l.ResourceVersion)
			l.Items = append(l.Items, dave)
		},
		"went": func(l *metav1.PartialObjectMetadataList) { l.Items, l.ResourceVersion = nil, bump(l.ResourceVersion) },
	} {
		t.Run(name, func(t *testing.T) {
			live := &stuckGroups{Reader: kube}
			confirm(t, x, live)
			require.Eventually(t, func() bool { _, _, err := groupsOf(t, x, kube, "alice"); return err == nil }, testutil.Scale(20*time.Second), 5*time.Millisecond)
			live.stuck.Store(&stuck)
			require.Eventually(t, func() bool {
				_, _, err := groupsOf(t, x, kube, "alice")
				return errors.Is(err, ErrOld)
			}, testutil.Scale(20*time.Second), 5*time.Millisecond)
		})
	}
}

// stuckGroups changes the list of Groups that a reader gives, once stuck is set.
type stuckGroups struct {
	ctrlclient.Reader
	stuck atomic.Pointer[func(*metav1.PartialObjectMetadataList)]
}

func (s *stuckGroups) List(ctx context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	err := s.Reader.List(ctx, list, opts...)
	if stuck := s.stuck.Load(); err == nil && list.GetObjectKind().GroupVersionKind().Kind == "GroupList" {
		if stuck != nil {
			(*stuck)(list.(*metav1.PartialObjectMetadataList))
		}
	}
	return err
}

// With no right to list Groups, the Persons listed are not enough: nobody is let in on groups that
// can't be read. Once the right is there, the index is listed.
func TestPeopleAreNotListedUntilTheGroupsAre(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	server, err := env.AddUser(envtest.User{Name: "server"}, nil)
	require.NoError(t, err)
	kube, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	role := &rbacv1.Role{Namespace: namespace, Name: "server-people",
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"people"}, Verbs: []string{"get", "list", "watch"}}}}
	for _, obj := range []ctrlclient.Object{&corev1.Namespace{Name: namespace}, role, &rbacv1.RoleBinding{Namespace: namespace, Name: "server-people",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "server-people"},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "server"}}}} {
		require.NoError(t, kube.Create(t.Context(), obj))
	}
	x := watchWith(t, server.Config(), kube.Status(), slog.New(slog.DiscardHandler))
	require.Eventually(t, func() bool { return x.informer.Load() != nil && (*x.informer.Load()).HasSynced() }, testutil.Scale(30*time.Second), 20*time.Millisecond)
	require.Never(t, func() bool { return x.Listed(t.Context()) == nil }, 2*time.Second, 50*time.Millisecond)

	role.Rules[0].Resources = []string{"people", "groups"}
	require.NoError(t, kube.Update(t.Context(), role))
	require.Eventually(t, func() bool { return x.Listed(t.Context()) == nil }, testutil.Scale(60*time.Second), 50*time.Millisecond)
}

// A cluster that has the Person CRD and lacks the Group CRD stops the watch with the message about the CRDs.
func TestWatchFailsWithoutTheGroupCRD(t *testing.T) {
	crds, err := filepath.Glob(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_[^g]*.yaml"))
	require.NoError(t, err)
	require.Len(t, crds, 4)
	cfg, _ := cluster(t, crds...)
	g, ctx := errgroup.WithContext(t.Context())
	_, err = Watch(ctx, g, cfg, namespace, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	stopped := make(chan error, 1)
	go func() { stopped <- g.Wait() }()
	select {
	case err := <-stopped:
		require.ErrorContains(t, err, "apply the new CRDs")
	case <-time.After(testutil.Scale(30 * time.Second)):
		t.Fatal("the watch didn't stop")
	}
}

// A process that reads no Groups lists and confirms with the Persons alone, also without the Group CRD.
func TestWithoutGroupsTheIndexFollowsPersonsAlone(t *testing.T) {
	crds, err := filepath.Glob(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_[^g]*.yaml"))
	require.NoError(t, err)
	cfg, kube := cluster(t, crds...)
	g, ctx := errgroup.WithContext(t.Context())
	ctx, cancel := context.WithCancel(ctx)
	x, err := Watch(ctx, g, cfg, namespace, slog.New(slog.DiscardHandler), WithoutGroups())
	require.NoError(t, err)
	t.Cleanup(func() { cancel(); require.NoError(t, g.Wait()) })
	alice := person("alice")
	require.NoError(t, kube.Create(t.Context(), &alice))
	require.Eventually(t, func() bool { return acts(t, x, "alice") }, testutil.Scale(30*time.Second), 20*time.Millisecond)
	require.NoError(t, x.Listed(t.Context()))
	confirm(t, x, kube)
	require.Eventually(t, func() bool { return x.confirmed.Load() != nil }, testutil.Scale(30*time.Second), 5*time.Millisecond)
	at := *x.confirmed.Load()
	require.Eventually(t, func() bool { return x.confirmed.Load().After(at) }, testutil.Scale(30*time.Second), 5*time.Millisecond)
}

// The reserved sources are the same in the CRDs, the chart and the server's flag check.
func TestTheListsOfReservedSourcesAgree(t *testing.T) {
	want := "['" + strings.Join(ReservedSources, "', '") + "']"
	for _, file := range []string{"kworkflow.dev_people.yaml", "kworkflow.dev_groups.yaml"} {
		crd, err := os.ReadFile(filepath.Join("..", "..", "deploy", "crds", file))
		require.NoError(t, err)
		text, err := sigsyaml.YAMLToJSON(crd)
		require.NoError(t, err)
		require.Contains(t, string(text), "!(self in "+want+")", file)
		require.Contains(t, string(text), "source can't be "+strings.Join(ReservedSources[:len(ReservedSources)-1], ", ")+" or "+ReservedSources[len(ReservedSources)-1], file)
	}
	helpers, err := os.ReadFile(filepath.Join("..", "..", "charts", "kworkflow", "templates", "_helpers.tpl"))
	require.NoError(t, err)
	list := `(list "` + strings.Join(ReservedSources, `" "`) + `")`
	require.Contains(t, string(helpers), list)
	require.Contains(t, string(helpers), "other than "+ReservedSourcesText+`"`)
	require.Equal(t, ReservedSourcesText, strings.Join(ReservedSources[:len(ReservedSources)-1], ", ")+" and "+ReservedSources[len(ReservedSources)-1])
}

// A displayName keeps umlauts and blanks inside, and the CRD refuses control characters and a blank at
// either end.
func TestADisplayNameTakesWhatPocketIDSendsAndNothingElse(t *testing.T) {
	_, kube := cluster(t)
	for name, ok := range map[string]bool{"Ärzte Süd": true, "Site  Team": true, " Site": false, "Site ": false, "Site\tTeam": false, "Site\nTeam": false, "Site\x00": false} {
		g := group("pocket-id", name, name)
		err := kube.Create(t.Context(), &g)
		if ok {
			require.NoError(t, err, name)
		} else {
			require.ErrorContains(t, err, "displayName", name)
		}
	}
}

func TestTheCRDRefusesWhatItCanOfAGroup(t *testing.T) {
	_, kube := cluster(t)
	create := func(g v1alpha1.Group) error { return kube.Create(t.Context(), &g) }
	many := make([]types.UID, 10001)
	for i := range many {
		many[i] = types.UID(fmt.Sprintf("%08d-0000-4000-8000-000000000000", i))
	}

	ok := group("pocket-id", "g1", "Site Team")
	require.NoError(t, create(ok))
	for name, c := range map[string]struct {
		group v1alpha1.Group
		want  string
	}{
		"a source in capitals":      {group("Pocket_ID", "g2", "x"), "should match"},
		"a source with a colon":     {group("a:b", "g3", "x"), "should match"},
		"a source that is reserved": {group("kubeadm", "g4", "x"), "source can't be system, kworkflow, machine, oidc or kubeadm"},
		"more than 10,000 members":  {group("pocket-id", "g6", "x", many...), "at most 10000"},
		"a blank at the end":        {group("pocket-id", "g7", "Site "), "displayName"},
		"no externalID":             {group("pocket-id", "", "x"), "spec.scim.externalID"},
	} {
		require.ErrorContains(t, create(c.group), c.want, name)
	}
	wrong := group("pocket-id", "g8", "x")
	wrong.Name = "site-team"
	require.ErrorContains(t, create(wrong), "must be g-", "a name of another shape")
	require.ErrorContains(t, create(group("pocket-id", "g9", "x", "same", "same")), "Duplicate", "a member twice")

	for name, change := range map[string]func(*v1alpha1.Group){
		"another source":     func(g *v1alpha1.Group) { g.Spec.SCIM.Source = "entra" },
		"another externalID": func(g *v1alpha1.Group) { g.Spec.SCIM.ExternalID = "g2" },
	} {
		var live v1alpha1.Group
		require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKeyFromObject(&ok), &live))
		change(&live)
		require.ErrorContains(t, kube.Update(t.Context(), &live), "can't change", name)
	}
}

// byHand is a Group that an operator wrote, with these people by name.
func byHand(name string, users ...v1alpha1.PrincipalName) v1alpha1.Group {
	return v1alpha1.Group{Namespace: namespace, Name: name, Spec: v1alpha1.GroupSpec{Users: users}}
}

// A hand-made Group gives its object name to each Person in good order that it lists, beside the record's groups
// and the pushed ones. A suspended or inactive Person and a name without a Person get nothing, and a change counts at once.
func TestAHandMadeGroupGivesItsNameToAListedPerson(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	ctx := t.Context()
	for _, p := range []v1alpha1.Person{
		person("alice", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"ops"} }),
		person("bob", func(p *v1alpha1.Person) { p.Spec.Suspended = true }),
		person("carol", pushed("pocket-id"), func(p *v1alpha1.Person) { p.Spec.SCIM.Inactive = v1alpha1.InactiveDisabled }),
		person("dave", pushed("pocket-id")),
	} {
		require.NoError(t, kube.Create(ctx, &p))
	}
	var dave v1alpha1.Person
	require.NoError(t, kube.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: "dave"}, &dave))
	site := group("pocket-id", "g1", "Site Team", dave.UID)
	hand := byHand("release-approvers", "alice", "bob", "carol", "dave", "nobody-has-this-name")
	require.NoError(t, kube.Create(ctx, &site))
	require.NoError(t, kube.Create(ctx, &hand))
	becomes(t, x, kube, "alice", "ops", "release-approvers")
	becomes(t, x, kube, "dave", "pocket-id:Site Team", "release-approvers")
	for _, name := range []string{"bob", "carol"} {
		require.Eventually(t, func() bool {
			got, refused, err := groupsOf(t, x, kube, name)
			return err == nil && got == nil && refused != ""
		}, testutil.Scale(30*time.Second), 10*time.Millisecond, name)
	}

	before := hand.DeepCopy()
	hand.Spec.Users = []v1alpha1.PrincipalName{"dave"}
	require.NoError(t, kube.Patch(ctx, &hand, ctrlclient.MergeFrom(before)))
	becomes(t, x, kube, "alice", "ops")
	becomes(t, x, kube, "dave", "pocket-id:Site Team", "release-approvers")
	require.NoError(t, kube.Delete(ctx, &hand))
	becomes(t, x, kube, "dave", "pocket-id:Site Team")
}

// A hand-made Group that is being deleted counts for nobody, and a kind can't turn into the other.
func TestAHandMadeGroupBeingDeletedCountsForNobodyAndKeepsItsKind(t *testing.T) {
	cfg, kube := cluster(t)
	x := watch(t, cfg, kube)
	ctx := t.Context()
	alice := person("alice")
	require.NoError(t, kube.Create(ctx, &alice))
	hand := byHand("ops", "alice")
	hand.Finalizers = []string{"example.com/hold"}
	require.NoError(t, kube.Create(ctx, &hand))
	becomes(t, x, kube, "alice", "ops")
	require.NoError(t, kube.Delete(ctx, &hand))
	becomes(t, x, kube, "alice")

	other := byHand("other", "alice")
	require.NoError(t, kube.Create(ctx, &other))
	before := other.DeepCopy()
	other.Spec = group("pocket-id", "g1", "Team").Spec
	require.ErrorContains(t, kube.Patch(ctx, &other, ctrlclient.MergeFrom(before)), "can't change between users and scim")
	both := byHand("both", "alice")
	both.Spec.SCIM = group("pocket-id", "g2", "Team").Spec.SCIM
	require.ErrorContains(t, kube.Create(ctx, &both), "either users or scim")
	neither := byHand("neither")
	neither.Spec.Users = nil
	require.ErrorContains(t, kube.Create(ctx, &neither), "either users or scim")
	for _, u := range []v1alpha1.PrincipalName{"system:masters", " alice"} {
		bad := byHand("bad", u)
		require.Error(t, kube.Create(ctx, &bad), u)
	}
}

// A Group written by hand with users: [] is valid, and so is one with a name that is not a Person's.
func TestAnEmptyHandMadeGroupIsValid(t *testing.T) {
	_, kube := cluster(t)
	empty := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kworkflow.dev/v1alpha1", "kind": "Group",
		"metadata": map[string]any{"namespace": namespace, "name": "nobody-yet"}, "spec": map[string]any{"users": []any{}}}}
	require.NoError(t, kube.Create(t.Context(), empty))
}
