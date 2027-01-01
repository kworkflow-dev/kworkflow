package scim

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// pocketIDBinary names Pocket ID's release binary. CI fetches it, checks its SHA-256 and sets this
// variable (.github/workflows/ci.yaml, "Fetch Pocket ID").
const pocketIDBinary = "POCKET_ID_BINARY"

const staticAPIKey = "static-api-key-for-the-test"

// pocketID is a running Pocket ID that a test drives through its admin API with the static API key.
type pocketID struct {
	t   *testing.T
	url string
}

// startPocketID runs the binary on a free port with an empty database, and waits until it answers. Without
// the binary the test skips, and in CI, which sets CI, it fails.
func startPocketID(t *testing.T) *pocketID {
	t.Helper()
	bin := os.Getenv(pocketIDBinary)
	if bin == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s is not set, so CI would test nothing against a real Pocket ID", pocketIDBinary)
		}
		t.Skipf("set %s to Pocket ID's release binary to run this test", pocketIDBinary)
	}
	port, clusterPort := freePort(t), freePort(t)
	dir := t.TempDir()
	url := "http://localhost:" + port
	logs := &syncBuffer{}
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "APP_URL=" + url, "HOST=127.0.0.1", "PORT=" + port, "CLUSTER_PORT=" + clusterPort,
		"ENCRYPTION_KEY=encryption-key-for-the-test", "STATIC_API_KEY=" + staticAPIKey, "ANALYTICS_DISABLED=true", "VERSION_CHECK_DISABLED=true",
		"DISABLE_RATE_LIMITING=true", "UI_CONFIG_DISABLED=true", "FIDO_CMDS_URL=disabled"}
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = logs, logs, 5*time.Second
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("Pocket ID's output:\n%s", logs.String())
		}
	})
	require.Eventually(t, func() bool {
		resp, err := http.Get(url + "/.well-known/openid-configuration")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, testutil.Scale(30*time.Second), 200*time.Millisecond, "Pocket ID did not start")
	return &pocketID{t: t, url: url}
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

// call sends one admin request and returns its status. A status of 300 or more fails the test, except for
// want, which a caller passes for a call that may fail.
func (p *pocketID) call(method, path string, body, out any, want ...int) int {
	p.t.Helper()
	var in io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(p.t, err)
		in = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(p.t.Context(), method, p.url+"/api"+path, in)
	require.NoError(p.t, err)
	req.Header.Set("X-API-Key", staticAPIKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(p.t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(p.t, err)
	if resp.StatusCode >= 300 && !slices.Contains(want, resp.StatusCode) {
		p.t.Fatalf("%s %s: %d %.300s", method, path, resp.StatusCode, b)
	}
	if out != nil && resp.StatusCode < 300 {
		require.NoError(p.t, json.Unmarshal(b, out), string(b))
	}
	return resp.StatusCode
}

// A real Pocket ID, v3.6.0, pushes to the handler on a real API server: a user and a group come as a Person and a Group,
// and a member taken out, a renamed group, two groups that swap names and a disabled user all arrive.
func TestARealPocketIDPushesPeopleAndGroups(t *testing.T) {
	pid := startPocketID(t)
	admin, kube := cluster(t)
	p := newPush(t, kube)
	srv := httptest.NewServer(p.mux)
	t.Cleanup(srv.Close)

	type created struct {
		ID string `json:"id"`
	}
	newUser := func(name string) (u created) {
		pid.call("POST", "/admin/users", map[string]any{"username": name, "email": name + "@example.com", "firstName": name, "lastName": "L", "displayName": name + " L"}, &u)
		return u
	}
	newGroup := func(friendly, name string, members ...string) (g created) {
		pid.call("POST", "/admin/user-groups", map[string]any{"friendlyName": friendly, "name": name}, &g)
		pid.call("PUT", "/admin/user-groups/"+g.ID+"/users", map[string]any{"userIds": members}, nil)
		return g
	}
	alice, bob := newUser("alice"), newUser("bob")
	site, ops := newGroup("Site Team", "site-team", alice.ID, bob.ID), newGroup("Ops Team", "ops-team", bob.ID)
	var client, provider created
	pid.call("POST", "/admin/clients", map[string]any{"name": "kw", "callbackURLs": []string{"https://inbox.example.com/cb"}}, &client)
	pid.call("POST", "/admin/scim/service-provider", map[string]any{"endpoint": srv.URL + "/scim/v2", "token": token, "clientId": client.ID}, &provider)
	sync := func(want ...int) int {
		return pid.call("POST", "/admin/scim/service-provider/"+provider.ID+"/sync", nil, nil, want...)
	}
	member := func(g created) []types.UID {
		got, found := getGroup(t, admin, g.ID)
		require.True(t, found)
		return got.Spec.SCIM.Members
	}
	name := func(g created) string {
		got, found := getGroup(t, admin, g.ID)
		require.True(t, found)
		return got.Spec.SCIM.DisplayName
	}
	uid := func(u created) types.UID { return getPerson(t, admin, recordOf(u.ID)).UID }

	sync()
	a := getPerson(t, admin, recordOf(alice.ID))
	require.Equal(t, v1alpha1.PersonSCIM{Source: source, ExternalID: alice.ID, UserName: "alice", DisplayName: "alice L", GivenName: "alice", FamilyName: "L", Email: "alice@example.com"}, *a.Spec.SCIM)
	require.Equal(t, "Site Team", name(site))
	require.ElementsMatch(t, []types.UID{uid(alice), uid(bob)}, member(site))

	pid.call("PUT", "/admin/user-groups/"+site.ID+"/users", map[string]any{"userIds": []string{alice.ID}}, nil)
	sync()
	require.Equal(t, []types.UID{uid(alice)}, member(site))

	pid.call("PATCH", "/admin/user-groups/"+site.ID, map[string]any{"friendlyName": "Site Crew"}, nil)
	sync()
	require.Equal(t, "Site Crew", name(site))

	// The server deletes the first group that meets a name the other still has, and Pocket ID fails that sync. The next one makes it again.
	pid.call("PATCH", "/admin/user-groups/"+site.ID, map[string]any{"friendlyName": "Ops Team"}, nil)
	pid.call("PATCH", "/admin/user-groups/"+ops.ID, map[string]any{"friendlyName": "Site Crew"}, nil)
	sync(http.StatusInternalServerError)
	sync()
	require.Equal(t, "Ops Team", name(site))
	require.Equal(t, "Site Crew", name(ops))
	require.Equal(t, []types.UID{uid(alice)}, member(site))
	require.Equal(t, []types.UID{uid(bob)}, member(ops))

	pid.call("PATCH", "/admin/users/"+bob.ID, map[string]any{"disabled": true}, nil)
	sync()
	require.Equal(t, v1alpha1.InactiveDisabled, getPerson(t, admin, recordOf(bob.ID)).Spec.SCIM.Inactive)
	require.Empty(t, getPerson(t, admin, recordOf(alice.ID)).Spec.SCIM.Inactive)
}
