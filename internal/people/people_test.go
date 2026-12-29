package people

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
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

// A lookup by name has three answers. Only a name that no record has gets the zero Answer,
// which lets the person in as before there were records.
func TestLookupByUser(t *testing.T) {
	records := []v1alpha1.Person{
		person("alice", func(p *v1alpha1.Person) { p.Spec.Groups = groups(MaxGroups) }),
		person("suspended", func(p *v1alpha1.Person) { p.Spec.Suspended = true }),
		person("misnamed", func(p *v1alpha1.Person) { p.Name = "someone-else" }),
		person("misnamed-and-suspended@example.com", func(p *v1alpha1.Person) { p.Name, p.Spec.Suspended = "u-1", true }),
		person("crowded", func(p *v1alpha1.Person) { p.Spec.Groups = groups(MaxGroups + 1) }),
		person("grouped", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"dev", "system:masters"} }),
		person("elsewhere", func(p *v1alpha1.Person) { p.Spec.Accounts = []v1alpha1.Account{{System: "oidc", ID: "a1"}} }),
		person("twice"),
		person("twice", func(p *v1alpha1.Person) { p.Name = "twice-again" }),
	}
	found := byUser("alice", records)
	require.Empty(t, found.Refused)
	require.Equal(t, "alice", found.Person.Name)

	for _, user := range []string{"bob", "someone-else", "Alice", ""} {
		require.Equal(t, Answer{}, byUser(user, records), user)
	}

	for user, reason := range map[string]string{
		"suspended":                          "suspended",
		"misnamed":                           "NameMismatch",
		"misnamed-and-suspended@example.com": "NameMismatch",
		"crowded":                            "more than 32 groups",
		"grouped":                            "reserved group",
		"elsewhere":                          "unknown system",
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

// An account that two records list stands for nobody. Each of the two people still has a
// name that a sign-in finds.
func TestAnAccountTwoRecordsListStandsForNobody(t *testing.T) {
	shared, own := slack("T1/U1"), slack("T1/U2")
	records := []v1alpha1.Person{
		person("alice", func(p *v1alpha1.Person) { p.Spec.Accounts = []v1alpha1.Account{shared, own} }),
		person("bob", func(p *v1alpha1.Person) { p.Spec.Accounts = []v1alpha1.Account{shared} }),
		person("carol", func(p *v1alpha1.Person) { p.Spec.Suspended, p.Spec.Accounts = true, []v1alpha1.Account{slack("T1/U3")} }),
	}
	answer := byAccount(shared, records)
	require.Nil(t, answer.Person)
	require.Contains(t, answer.Refused, "Conflict")

	require.Equal(t, "alice", byAccount(own, records).Person.Name)
	require.Equal(t, Answer{}, byAccount(slack("T1/U9"), records))
	require.Equal(t, Answer{}, byAccount(v1alpha1.Account{System: v1alpha1.AccountGitHub, ID: "T1/U2"}, records))
	require.Contains(t, byAccount(slack("T1/U3"), records).Refused, "suspended")

	require.Equal(t, "alice", byUser("alice", records).Person.Name)
	require.Equal(t, "bob", byUser("bob", records).Person.Name)

	claimed := claims(records)
	for i, want := range []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionTrue, metav1.ConditionFalse} {
		require.Equal(t, want, meta.FindStatusCondition(conditions(&records[i], claimed), ConditionConflict).Status, records[i].Name)
	}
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
	ctx, cancel := context.WithCancel(context.Background())
	g, ctx := errgroup.WithContext(ctx)
	x, err := Watch(ctx, g, cfg, namespace, kube.Status(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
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
		p.Spec.Groups, p.Spec.Accounts = groups(MaxGroups), []v1alpha1.Account{slack("T1/U1"), {System: v1alpha1.AccountGitHub, ID: "583231"}}
	})))
	require.NoError(t, create(person("alice@example.com")))

	for name, c := range map[string]struct {
		person v1alpha1.Person
		want   string
	}{
		"a name other than a valid user":  {person("bob", func(p *v1alpha1.Person) { p.Name = "robert" }), "metadata.name must be spec.user"},
		"a readable name for an email":    {person("bob@example.com", func(p *v1alpha1.Person) { p.Name = "bob" }), "metadata.name must be spec.user"},
		"a system: user":                  {person("system:admin"), "can't start with"},
		"a kworkflow: user":               {person("kworkflow:bridge"), "can't start with"},
		"a machine: user":                 {person("machine:ci"), "can't start with"},
		"a reserved group":                {person("bob", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"machine:ci"} }), "can't start with"},
		"more than 32 groups":             {person("bob", func(p *v1alpha1.Person) { p.Spec.Groups = groups(MaxGroups + 1) }), "must have at most 32 items"},
		"an account in an unknown system": {person("bob", func(p *v1alpha1.Person) { p.Spec.Accounts = []v1alpha1.Account{{System: "oidc", ID: "a1"}} }), "Unsupported value"},
		"an account without an ID":        {person("bob", func(p *v1alpha1.Person) { p.Spec.Accounts = []v1alpha1.Account{{System: v1alpha1.AccountSlack}} }), "spec.accounts[0].id"},
		"no user":                         {person("", func(p *v1alpha1.Person) { p.Name = "nobody" }), "spec.user"},
	} {
		require.ErrorContains(t, create(c.person), c.want, name)
	}

	var alice v1alpha1.Person
	require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: namespace, Name: "alice"}, &alice))
	alice.Spec.User = "alice.smith"
	require.ErrorContains(t, kube.Update(t.Context(), &alice), "user can't change")
}

// The API server takes each record of the example, and the server would mark none.
func TestTheExampleRecordsAreAccepted(t *testing.T) {
	_, kube := cluster(t)
	file, err := os.Open(filepath.Join("..", "..", "examples", "people", "people.yaml"))
	require.NoError(t, err)
	defer file.Close()
	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	users := 0
	for {
		var p v1alpha1.Person
		if err := decoder.Decode(&p); err == io.EOF {
			break
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, namespace, p.Namespace)
		require.NoError(t, kube.Create(t.Context(), &p), p.Name)
		require.Equal(t, NameFor(string(p.Spec.User)), p.Name)
		users++
	}
	require.Equal(t, 3, users)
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
		person("alice", func(p *v1alpha1.Person) { p.Spec.Accounts = shared }),
		person("bob", func(p *v1alpha1.Person) { p.Spec.Accounts = shared }),
		person("carol@example.com", func(p *v1alpha1.Person) { p.Name = "u-00000000000000000000000000000000" }),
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
	answer, err = x.Account(t.Context(), v1alpha1.AccountSlack, "T1/U1")
	require.NoError(t, err)
	require.Contains(t, answer.Refused, "Conflict")
	answer, err = x.Lookup(t.Context(), "alice")
	require.NoError(t, err)
	require.Equal(t, "alice", answer.Person.Name)

	bob := person("bob")
	require.NoError(t, kube.Delete(t.Context(), &bob))
	eventually("alice", ConditionConflict, metav1.ConditionFalse)
	require.Eventually(t, func() bool {
		answer, err := x.Account(t.Context(), v1alpha1.AccountSlack, "T1/U1")
		return err == nil && answer.Person != nil && answer.Person.Name == "alice"
	}, wait, 50*time.Millisecond)
}

// An upgrade that skipped the CRDs has the older kinds and no Person. The server then stops
// with what to do. An API server that doesn't answer is no reason to stop, and a lookup
// fails until it does.
func TestWatchFailsWithoutTheCRD(t *testing.T) {
	older, err := filepath.Glob(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_[^p]*.yaml"))
	require.NoError(t, err)
	require.Len(t, older, 3)
	cfg, kube := cluster(t, older...)
	g, ctx := errgroup.WithContext(t.Context())
	_, err = Watch(ctx, g, cfg, namespace, kube.Status(), slog.New(slog.DiscardHandler))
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
		x, err := Watch(ctx, g, &rest.Config{Host: "http://" + away.Addr().String()}, namespace, kube.Status(), slog.New(slog.NewTextHandler(tried, nil)))
		require.NoError(t, err)
		select {
		case line := <-tried:
			require.Contains(t, line, "watch people")
		case <-time.After(testutil.Scale(30 * time.Second)):
			t.Fatal("the watch never tried the API server")
		}
		_, err = x.Lookup(t.Context(), "alice")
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

	alice := person("alice")
	require.NoError(t, kube.Create(t.Context(), &alice))
	x := watch(t, through, kube)
	require.Eventually(t, func() bool {
		answer, err := x.Lookup(t.Context(), "alice")
		return err == nil && answer.Person != nil
	}, testutil.Scale(20*time.Second), 50*time.Millisecond)

	proxy.set(true)
	alice.Spec.Suspended = true
	require.NoError(t, kube.Update(t.Context(), &alice))
	time.Sleep(watchOutage)
	answer, err := x.Lookup(t.Context(), "alice")
	require.NoError(t, err)
	require.NotNil(t, answer.Person, "the server keeps its copy while the API server is away")

	proxy.set(false)
	require.Eventually(t, func() bool {
		answer, err := x.Lookup(t.Context(), "alice")
		return err == nil && strings.Contains(answer.Refused, "suspended")
	}, suspensionSeen, 50*time.Millisecond, "alice still acts %s after the API server came back", suspensionSeen)
}
