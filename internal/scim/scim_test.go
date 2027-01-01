package scim

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const (
	namespace = "kworkflow"
	issuer    = "https://id.example.com"
	source    = "pocket-id"
	token     = "0123456789abcdef0123456789abcdef0123456789abcdef"
	server    = "system:serviceaccount:kworkflow:kw-server"
)

// The bodies that Pocket ID v3.6.0 sent in a trial against a real one (alice and bob, as in probe/out-pocket-id.txt).
const (
	alice    = `{"externalId":"e455d2a8-9147-4203-9a82-edb3e3c85ef1","schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"alice","name":{"givenName":"Falice","familyName":"L"},"displayName":"alice L","active":true,"emails":[{"value":"Alice@example.com","type":"work","primary":true}]}`
	alice2   = `{"externalId":"e455d2a8-9147-4203-9a82-edb3e3c85ef1","schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"alice","name":{"givenName":"Falice","familyName":"L"},"displayName":"alice L","active":true,"emails":[{"value":"alice2@example.com","type":"work","primary":true}]}`
	bob      = `{"externalId":"ca53e617-c34b-4e3f-baae-823f1b593a25","schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"bob","name":{"givenName":"Fbob","familyName":"L"},"displayName":"bob L","active":true,"emails":[{"value":"bob@example.com","type":"work","primary":true}]}`
	bobOff   = `{"externalId":"ca53e617-c34b-4e3f-baae-823f1b593a25","schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"bob","name":{"givenName":"Fbob","familyName":"L"},"displayName":"bob L","active":false,"emails":[{"value":"bob@example.com","type":"work","primary":true}]}`
	aliceID  = "e455d2a8-9147-4203-9a82-edb3e3c85ef1"
	bobID    = "ca53e617-c34b-4e3f-baae-823f1b593a25"
	listPath = "/scim/v2/Users?count=1000&startIndex=1"
)

// push is a handler on a tokens file, and sends it requests as Pocket ID does.
type push struct {
	t      *testing.T
	h      *Handler
	mux    *http.ServeMux
	tokens string
	logs   *syncBuffer
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newPush(t *testing.T, kube ctrlclient.Client) *push {
	t.Helper()
	p := &push{t: t, tokens: filepath.Join(t.TempDir(), "tokens"), logs: &syncBuffer{}, mux: http.NewServeMux()}
	require.NoError(t, os.WriteFile(p.tokens, []byte(token+"\n"), 0o600))
	p.h = &Handler{Kube: kube, Namespace: namespace, Source: source, Issuer: issuer, UserPrefix: issuer + "#", TokensFile: p.tokens,
		Logger: slog.New(slog.NewTextHandler(p.logs, nil))}
	p.h.Routes(p.mux)
	return p
}

func (p *push) call(method, path, body string) (int, map[string]any) {
	return p.callWith("Bearer "+token, method, path, body)
}

func (p *push) callWith(authorization, method, path, body string) (int, map[string]any) {
	p.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Accept", "application/scim+json")
	r.Header.Set("Content-Type", "application/scim+json")
	if authorization != "" {
		r.Header.Set("Authorization", authorization)
	}
	w := httptest.NewRecorder()
	p.mux.ServeHTTP(w, r)
	require.Contains(p.t, w.Header().Get("Content-Type"), "application/scim+json")
	var out map[string]any
	if w.Body.Len() > 0 {
		require.NoError(p.t, json.Unmarshal(w.Body.Bytes(), &out), w.Body.String())
	}
	return w.Code, out
}

func (p *push) expect(status int, method, path, body string) map[string]any {
	p.t.Helper()
	got, out := p.call(method, path, body)
	require.Equal(p.t, status, got, "%s %s: %v", method, path, out)
	return out
}

func sent(t *testing.T, labels map[string]string) float64 {
	return metricstest.Value(t, "kw_scim_requests_total", labels)
}

// KworkflowPeoplePushStopped reads this gauge, which holds the server's start until a list of users answers.
func TestTheListOfUsersIsTimed(t *testing.T) {
	listed := func() float64 { return metricstest.Value(t, "kw_scim_users_listed_timestamp_seconds", nil) }
	p := newPush(t, nil)
	require.InDelta(t, time.Now().Unix(), listed(), 5)

	usersListedAt.Record(t.Context(), 0)
	for _, authorization := range []string{"", "Bearer " + strings.Repeat("x", 48)} {
		p.callWith(authorization, "GET", listPath, "")
	}
	require.Zero(t, listed(), "a refused list")
	p.h.Kube = fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).Build()
	p.expect(200, "GET", "/scim/v2/Groups", "")
	p.expect(201, "POST", "/scim/v2/Users", alice)
	require.Zero(t, listed(), "a list of groups and a write")
	p.expect(200, "GET", listPath, "")
	require.InDelta(t, time.Now().Unix(), listed(), 5)
}

// TestAFilterIsRefused answers a search with 400 and not with everybody, asks the API server nothing, and keeps the
// filter out of the log.
func TestAFilterIsRefused(t *testing.T) {
	p := newPush(t, nil)
	usersListedAt.Record(t.Context(), 0)
	for _, path := range []string{"/scim/v2/Users?filter=userName+eq+%22carol%22", "/scim/v2/Groups?count=100&filter=displayName%20eq%20%22carol%22", "/scim/v2/Users?filter=", "/scim/v2/Users?Filter=carol", "/scim/v2/Users?%66ilter=carol"} {
		require.Equal(t, "invalidFilter", p.expect(400, "GET", path, "")["scimType"], path)
	}
	p.expect(400, "GET", "/scim/v2/Users?filter=carol%zz", "")
	p.expect(400, "GET", "/scim/v2/Users?count=1;filter=carol", "")
	p.callWith("", "GET", "/scim/v2/Users?filter=userName+eq+%22carol%22", "")
	require.Zero(t, metricstest.Value(t, "kw_scim_users_listed_timestamp_seconds", nil))
	require.NotContains(t, p.logs.String(), "carol")
}

func TestTheTokens(t *testing.T) {
	p := newPush(t, nil)
	// No call here may ask the API server, whose client is nil. A wrong token is refused before anything is read.
	for what, authorization := range map[string]string{"none": "", "wrong": "Bearer " + strings.Repeat("x", 48), "basic": "Basic " + token, "short": "Bearer abc"} {
		status, out := p.callWith(authorization, "GET", listPath, "")
		require.Equal(t, 401, status, what)
		require.Equal(t, "401", out["status"])
		require.Contains(t, out["schemas"], "urn:ietf:params:scim:api:messages:2.0:Error")
	}
	p.h.Kube = fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).Build()
	status, _ := p.callWith("Bearer "+token, "GET", "/scim/v2/Groups", "")
	require.Equal(t, 200, status)

	// Any number of lines count, a line under 32 characters counts for nobody, and a change counts at the next request.
	second := strings.Repeat("b", 32)
	require.NoError(t, os.WriteFile(p.tokens, []byte("short\n\n"+second+"\n"+token+"\n"), 0o600))
	for _, t2 := range []string{second, token} {
		status, _ = p.callWith("Bearer "+t2, "GET", "/scim/v2/Groups", "")
		require.Equal(t, 200, status)
	}
	status, _ = p.callWith("Bearer short", "GET", "/scim/v2/Groups", "")
	require.Equal(t, 401, status)
	require.NoError(t, os.WriteFile(p.tokens, []byte(second+"\n"), 0o600))
	status, _ = p.callWith("Bearer "+token, "GET", "/scim/v2/Groups", "")
	require.Equal(t, 401, status, "the old token still counts after the file changed")
	status, _ = p.callWith("Bearer "+second, "GET", "/scim/v2/Groups", "")
	require.Equal(t, 200, status)

	// An empty file holds no token, and a missing one says to try later.
	require.NoError(t, os.WriteFile(p.tokens, nil, 0o600))
	status, _ = p.callWith("Bearer ", "GET", "/scim/v2/Groups", "")
	require.Equal(t, 401, status)
	require.NoError(t, os.Remove(p.tokens))
	status, _ = p.callWith("Bearer "+token, "GET", "/scim/v2/Groups", "")
	require.Equal(t, 503, status)
	// A flood of requests with the file gone gives a few lines, as a flood of strangers does.
	for range 50 {
		p.callWith("Bearer "+token, "GET", "/scim/v2/Groups", "")
	}
	require.LessOrEqual(t, strings.Count(p.logs.String(), "read the scim tokens file"), 10, p.logs.String())
	require.NotContains(t, p.logs.String(), "scim request failed")
}

func TestWhatPocketIDDoesNotSendGetsAClearAnswer(t *testing.T) {
	p := newPush(t, nil)
	for _, c := range []struct {
		method, path, allow string
		status              int
	}{
		{"PATCH", "/scim/v2/Users/u1", "PUT, DELETE", 405},
		{"GET", "/scim/v2/Users/u1", "PUT, DELETE", 405},
		{"PUT", "/scim/v2/Users", "GET, POST", 405},
		{"PUT", "/scim/v2/Groups", "GET, POST", 405},
		{"PATCH", "/scim/v2/Groups/g1", "PUT, DELETE", 405},
		{"GET", "/scim/v2/Groups/g1", "PUT, DELETE", 405},
		{"GET", "/scim/v2/ServiceProviderConfig", "", 404},
		{"GET", "/scim/v2/Users/a/b", "", 404},
		{"GET", "/scim/v2/", "", 404},
	} {
		r := httptest.NewRequest(c.method, c.path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		p.mux.ServeHTTP(w, r)
		require.Equal(t, c.status, w.Code, c.method+" "+c.path)
		require.Equal(t, c.allow, w.Header().Get("Allow"), c.method+" "+c.path)
		require.Contains(t, w.Body.String(), `"detail"`)
	}
	// Pocket ID asks for groups, and this server has none.
	p.h.Kube = fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).Build()
	out := p.expect(200, "GET", "/scim/v2/Groups?count=1000&startIndex=1", "")
	require.EqualValues(t, 0, out["totalResults"])
	require.Equal(t, []any{}, out["Resources"])
}

func TestABodyOrANameTooLongGetsAClearAnswer(t *testing.T) {
	_, kube := cluster(t)
	p := newPush(t, kube)
	long := strings.Repeat("n", 257)
	for body, want := range map[string]string{
		`{"externalId":"e1","userName":"` + long + `"}`:                                              "userName is over 256 characters",
		`{"externalId":"e1","userName":"u","displayName":"` + long + `"}`:                            "displayName is over 256 characters",
		`{"externalId":"e1","userName":"u","name":{"givenName":"` + long + `"}}`:                     "givenName is over 256 characters",
		`{"externalId":"` + long + `","userName":"u"}`:                                               "externalId is over 256 characters",
		`{"externalId":"e1","userName":"u","emails":[{"value":"` + strings.Repeat("a", 321) + `"}]}`: "the email is over 320 characters",
		`{"userName":"u"}`:    "externalId is required",
		`{"externalId":"e1"}`: "externalId is required",
		`{"externalId":"e1","userName":"u","name":{"familyName":"` + long + `"}}`: "familyName is over 256 characters",
		`{"externalId":"e1","userName":"` + strings.Repeat("ü", 257) + `"}`:       "userName is over 256 characters",
	} {
		out := p.expect(400, "POST", "/scim/v2/Users", body)
		require.Contains(t, out["detail"], want)
		require.Equal(t, "invalidValue", out["scimType"])
	}
	// The CRD counts characters: 200 umlauts are 400 bytes and fit.
	p.expect(201, "POST", "/scim/v2/Users", `{"externalId":"e2","userName":"`+strings.Repeat("ü", 200)+`","displayName":"`+strings.Repeat("ü", 256)+`"}`)
	p.expect(201, "POST", "/scim/v2/Users", `{"externalId":"e3","userName":"u","emails":[{"value":"`+strings.Repeat("ü", 300)+`@example.com"}]}`)
	p.expect(400, "POST", "/scim/v2/Users", `{"externalId":"e4","userName":"u","emails":[{"value":"`+strings.Repeat("ü", 321)+`"}]}`)
	p.expect(400, "POST", "/scim/v2/Users", `not json`)
	p.expect(413, "POST", "/scim/v2/Users", `{"externalId":"e1","userName":"`+strings.Repeat("u", maxBody)+`"}`)
	require.EqualValues(t, 2, p.expect(200, "GET", listPath, "")["totalResults"])

	// The API server's refusal of a person is logged, with the fields and no address.
	out := p.expect(400, "POST", "/scim/v2/Users", `{"externalId":"a\u0001b","userName":"u","emails":[{"value":"secret@example.com"}]}`)
	require.Contains(t, out["detail"], "spec.accounts")
	require.Contains(t, p.logs.String(), "the API server refused a pushed record")
	require.NotContains(t, p.logs.String(), "secret@example.com")
}

// A real API server, the chart's Role and admission policy, and the requests that Pocket ID sent.
func TestPocketIDSyncOnARealAPIServer(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	ctx := t.Context()
	get := func(externalID string) v1alpha1.Person {
		t.Helper()
		var person v1alpha1.Person
		user := issuer + "#" + externalID
		require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: people.NameFor(user)}, &person))
		return person
	}

	require.EqualValues(t, 0, p.expect(200, "GET", listPath, "")["totalResults"])
	created := sent(t, map[string]string{"resource": "users", "method": "POST", "outcome": "ok"})
	out := p.expect(201, "POST", "/scim/v2/Users", alice)
	p.expect(201, "POST", "/scim/v2/Users", bob)
	require.EqualValues(t, 2, sent(t, map[string]string{"resource": "users", "method": "POST", "outcome": "ok"})-created)

	a := get(aliceID)
	require.Equal(t, string(a.UID), out["id"])
	require.Equal(t, v1alpha1.PrincipalName(issuer+"#"+aliceID), a.Spec.User)
	require.Equal(t, []v1alpha1.Account{{System: "oidc", ID: issuer + "#" + aliceID}}, a.Spec.Accounts)
	require.Equal(t, v1alpha1.PersonSCIM{Source: source, ExternalID: aliceID, UserName: "alice", DisplayName: "alice L", GivenName: "Falice", FamilyName: "L", Email: "Alice@example.com"}, *a.Spec.SCIM)
	require.Empty(t, a.Spec.Groups)
	require.False(t, a.Spec.Suspended)
	// What came is what goes back.
	require.Equal(t, "Alice@example.com", out["emails"].([]any)[0].(map[string]any)["value"])
	require.Equal(t, true, out["active"])
	require.Equal(t, "alice", out["userName"])

	listed := p.expect(200, "GET", listPath, "")
	require.EqualValues(t, 2, listed["totalResults"])
	require.ElementsMatch(t, []string{string(a.UID), string(get(bobID).UID)}, []string{listed["Resources"].([]any)[0].(map[string]any)["id"].(string), listed["Resources"].([]any)[1].(map[string]any)["id"].(string)})
	one := p.expect(200, "GET", "/scim/v2/Users?count=1&startIndex=2", "")
	require.EqualValues(t, 2, one["totalResults"])
	require.Len(t, one["Resources"], 1)

	// The same again writes nothing.
	require.Equal(t, string(a.UID), p.expect(201, "POST", "/scim/v2/Users", alice)["id"])
	require.Equal(t, a.ResourceVersion, get(aliceID).ResourceVersion)
	p.expect(200, "PUT", "/scim/v2/Users/"+string(a.UID), alice)
	require.Equal(t, a.ResourceVersion, get(aliceID).ResourceVersion)

	// A change of address, and a disabled person who stays listed.
	p.expect(200, "PUT", "/scim/v2/Users/"+string(a.UID), alice2)
	require.Equal(t, "alice2@example.com", get(aliceID).Spec.SCIM.Email)
	b := get(bobID)
	require.Equal(t, false, p.expect(200, "PUT", "/scim/v2/Users/"+string(b.UID), bobOff)["active"])
	require.Equal(t, v1alpha1.InactiveDisabled, get(bobID).Spec.SCIM.Inactive)
	require.EqualValues(t, 2, p.expect(200, "GET", listPath, "")["totalResults"])
	p.expect(400, "PUT", "/scim/v2/Users/"+string(b.UID), alice)

	// A removed person keeps the record, loses the address, and is not listed. DELETE twice, and of nobody, are done.
	p.expect(204, "DELETE", "/scim/v2/Users/"+string(b.UID), "")
	p.expect(204, "DELETE", "/scim/v2/Users/"+string(b.UID), "")
	p.expect(404, "DELETE", "/scim/v2/Users/no-such-id", "")
	removed := get(bobID)
	require.Equal(t, v1alpha1.InactiveRemoved, removed.Spec.SCIM.Inactive)
	require.Empty(t, removed.Spec.SCIM.Email)
	require.Equal(t, "bob L", removed.Spec.SCIM.DisplayName)
	require.EqualValues(t, 1, p.expect(200, "GET", listPath, "")["totalResults"])

	// A later push with active true brings the person back, in the same record.
	require.Equal(t, string(b.UID), p.expect(201, "POST", "/scim/v2/Users", bob)["id"])
	back := get(bobID)
	require.Empty(t, back.Spec.SCIM.Inactive)
	require.Equal(t, "bob@example.com", back.Spec.SCIM.Email)

	// A push that removes everybody is obeyed, once per request.
	before := sent(t, map[string]string{"resource": "users", "method": "DELETE", "outcome": "ok"})
	for _, id := range []string{string(a.UID), string(b.UID)} {
		p.expect(204, "DELETE", "/scim/v2/Users/"+id, "")
	}
	require.EqualValues(t, 2, sent(t, map[string]string{"resource": "users", "method": "DELETE", "outcome": "ok"})-before)
	require.EqualValues(t, 0, p.expect(200, "GET", listPath, "")["totalResults"])
	require.Equal(t, v1alpha1.InactiveRemoved, get(aliceID).Spec.SCIM.Inactive)
	logs := p.logs.String()
	require.Equal(t, 4, strings.Count(logs, "method=DELETE outcome=ok status=204"), logs)
	require.NotContains(t, logs, "alice2@example.com")
	require.NotContains(t, logs, "Alice@example.com")
}

// The push owns the scim block and the one sign-in, and nothing else of a record.
func TestThePushLeavesWhatItDoesNotOwn(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	ctx := t.Context()
	id := p.expect(201, "POST", "/scim/v2/Users", alice)["id"].(string)
	key := ctrlclient.ObjectKey{Namespace: namespace, Name: people.NameFor(issuer + "#" + aliceID)}
	var a v1alpha1.Person
	require.NoError(t, admin.Get(ctx, key, &a))

	// An operator suspends, groups and connects Slack. A Helm upgrade then wipes the accounts, as a merge patch does.
	a.Spec.Suspended, a.Spec.Groups, a.Labels = true, []v1alpha1.PrincipalName{"ops"}, map[string]string{"team": "a"}
	a.Spec.Accounts = append(a.Spec.Accounts, v1alpha1.Account{System: "slack", ID: "T1/U1"})
	require.NoError(t, admin.Update(ctx, &a))
	p.expect(200, "PUT", "/scim/v2/Users/"+id, alice2)
	p.expect(204, "DELETE", "/scim/v2/Users/"+id, "")
	require.NoError(t, admin.Get(ctx, key, &a))
	require.True(t, a.Spec.Suspended)
	require.Equal(t, []v1alpha1.PrincipalName{"ops"}, a.Spec.Groups)
	require.Equal(t, map[string]string{"team": "a"}, a.Labels)
	require.Contains(t, a.Spec.Accounts, v1alpha1.Account{System: "slack", ID: "T1/U1"})
	require.Equal(t, v1alpha1.InactiveRemoved, a.Spec.SCIM.Inactive)

	// With the oidc account wiped, the next push puts it back and keeps the Slack account.
	a.Spec.Accounts = []v1alpha1.Account{{System: "slack", ID: "T1/U1"}}
	require.NoError(t, admin.Update(ctx, &a))
	p.expect(201, "POST", "/scim/v2/Users", alice)
	require.NoError(t, admin.Get(ctx, key, &a))
	require.ElementsMatch(t, []v1alpha1.Account{{System: "slack", ID: "T1/U1"}, {System: "oidc", ID: issuer + "#" + aliceID}}, a.Spec.Accounts)
	require.True(t, a.Spec.Suspended, "a push never lifts a suspension")
	require.Empty(t, a.Spec.SCIM.Inactive)
}

func TestAPushForSomebodyWithARecordIsRefused(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	ctx := t.Context()
	record := func(name string, spec v1alpha1.PersonSpec) *v1alpha1.Person {
		person := &v1alpha1.Person{Namespace: namespace, Name: name, Spec: spec}
		require.NoError(t, admin.Create(ctx, person))
		return person
	}
	count := func() int {
		var l v1alpha1.PersonList
		require.NoError(t, admin.List(ctx, &l, ctrlclient.InNamespace(namespace)))
		return len(l.Items)
	}
	user := func(externalID string) string {
		return `{"externalId":"` + externalID + `","userName":"u","active":true}`
	}
	conflicts := sent(t, map[string]string{"resource": "users", "outcome": "conflict"})

	// Somebody's record has their sign-in under another user, or has the name that a push would give.
	record("jan", v1alpha1.PersonSpec{User: "jan", Accounts: []v1alpha1.Account{{System: "oidc", ID: issuer + "#j1"}, {System: "slack", ID: "T1/U1"}}})
	named := record(people.NameFor(issuer+"#j2"), v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(issuer + "#j2")})
	out := p.expect(409, "POST", "/scim/v2/Users", user("j1"))
	require.Equal(t, "uniqueness", out["scimType"])
	p.expect(409, "POST", "/scim/v2/Users", user("j2"))
	require.Equal(t, 2, count())
	require.EqualValues(t, 2, sent(t, map[string]string{"resource": "users", "outcome": "conflict"})-conflicts)
	require.Contains(t, p.logs.String(), "record=jan pushed=u-")
	require.Contains(t, p.logs.String(), "record="+named.Name)

	// An operator hands a record over with source and externalID. The push fills the rest, and adds the sign-in it has none of.
	joe := record("joe", v1alpha1.PersonSpec{User: "joe", Groups: []v1alpha1.PrincipalName{"ops"}, Accounts: []v1alpha1.Account{{System: "slack", ID: "T1/U2"}},
		SCIM: &v1alpha1.PersonSCIM{Source: source, ExternalID: "j3"}})
	require.Equal(t, string(joe.UID), p.expect(201, "POST", "/scim/v2/Users", user("j3"))["id"])
	require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKeyFromObject(joe), joe))
	require.Equal(t, v1alpha1.PrincipalName("joe"), joe.Spec.User)
	require.Equal(t, []v1alpha1.PrincipalName{"ops"}, joe.Spec.Groups)
	require.ElementsMatch(t, []v1alpha1.Account{{System: "slack", ID: "T1/U2"}, {System: "oidc", ID: issuer + "#j3"}}, joe.Spec.Accounts)
	require.Equal(t, "u", joe.Spec.SCIM.UserName)
	require.Equal(t, 3, count())

	// Two records that hold one identity: neither a push of it nor a change of one goes through.
	record("twin1", v1alpha1.PersonSpec{User: "twin1", SCIM: &v1alpha1.PersonSCIM{Source: source, ExternalID: "j4"}})
	twin := record("twin2", v1alpha1.PersonSpec{User: "twin2", SCIM: &v1alpha1.PersonSCIM{Source: source, ExternalID: "j4"}})
	p.expect(409, "POST", "/scim/v2/Users", user("j4"))
	p.expect(409, "PUT", "/scim/v2/Users/"+string(twin.UID), user("j4"))
	require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKeyFromObject(twin), twin))
	require.Empty(t, twin.Spec.Accounts)

	// A hand-made record, and a record of another source, are never listed, changed or removed.
	hand := record("hand", v1alpha1.PersonSpec{User: "hand"})
	other := record("other", v1alpha1.PersonSpec{User: "other", SCIM: &v1alpha1.PersonSCIM{Source: "okta", ExternalID: "o1"}})
	listed := p.expect(200, "GET", listPath, "")
	require.EqualValues(t, 3, listed["totalResults"], "joe and the twins")
	for _, person := range []*v1alpha1.Person{hand, other} {
		p.expect(404, "PUT", "/scim/v2/Users/"+string(person.UID), user("o1"))
		p.expect(404, "DELETE", "/scim/v2/Users/"+string(person.UID), "")
		before := person.ResourceVersion
		require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKeyFromObject(person), person))
		require.Equal(t, before, person.ResourceVersion)
	}
}

func TestThePushStopsAtTheLimit(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	p.h.limit = 2
	for _, id := range []string{"o1", "o2", "o3"} {
		require.NoError(t, admin.Create(t.Context(), &v1alpha1.Person{Namespace: namespace, Name: id,
			Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(id), SCIM: &v1alpha1.PersonSCIM{Source: "okta", ExternalID: id}}}))
	}
	p.expect(201, "POST", "/scim/v2/Users", alice)
	p.expect(201, "POST", "/scim/v2/Users", bob)
	out := p.expect(403, "POST", "/scim/v2/Users", `{"externalId":"third","userName":"c"}`)
	require.Contains(t, out["detail"], "at most 2 people")
	// A person who has a record is still pushed, though the limit is full.
	p.expect(201, "POST", "/scim/v2/Users", alice2)
	require.EqualValues(t, 1, sent(t, map[string]string{"resource": "users", "method": "POST", "outcome": "limit"}))
	require.Equal(t, 10000, MaxPeople)
}

func TestTwoServersPushTheSamePersonAtOnce(t *testing.T) {
	admin, kube := cluster(t)
	servers := []*push{newPush(t, kube), newPush(t, kube)}
	var wg sync.WaitGroup
	ids := make([]string, 8)
	for i := range ids {
		wg.Go(func() {
			status, out := servers[i%2].call("POST", "/scim/v2/Users", alice)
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
	var l v1alpha1.PersonList
	require.NoError(t, admin.List(t.Context(), &l, ctrlclient.InNamespace(namespace)))
	require.Len(t, l.Items, 1)
}

// A server that somebody took over writes only what a push writes.
func TestTheAdmissionPolicyHoldsTheServerToAPush(t *testing.T) {
	admin, kube := clusterWith(t, "people.connect.byEmail=false")
	ctx := t.Context()
	p := newPush(t, kube)
	p.expect(201, "POST", "/scim/v2/Users", alice)
	handMade := &v1alpha1.Person{Namespace: namespace, Name: "hand", Spec: v1alpha1.PersonSpec{User: "hand"}}
	require.NoError(t, admin.Create(ctx, handMade))
	signIn := issuer + "#" + aliceID
	pushed := func(externalID string, f func(*v1alpha1.Person)) *v1alpha1.Person {
		user := issuer + "#" + externalID
		person := &v1alpha1.Person{Namespace: namespace, Name: people.NameFor(user), Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user),
			Accounts: []v1alpha1.Account{{System: "oidc", ID: user}}, SCIM: &v1alpha1.PersonSCIM{Source: source, ExternalID: externalID}}}
		if f != nil {
			f(person)
		}
		return person
	}
	update := func(f func(*v1alpha1.Person)) error {
		var a v1alpha1.Person
		require.NoError(t, kube.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: people.NameFor(signIn)}, &a))
		before := a.DeepCopy()
		f(&a)
		return kube.Patch(ctx, &a, ctrlclient.MergeFrom(before))
	}

	require.NoError(t, kube.Create(ctx, pushed("c1", nil)))
	for what, person := range map[string]*v1alpha1.Person{
		"a record without scim":     {ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "mallory"}, Spec: v1alpha1.PersonSpec{User: "mallory"}},
		"another user than the sub": pushed("c2", func(p *v1alpha1.Person) { p.Spec.User = "ceo@example.com" }),
		"another source":            pushed("c3", func(p *v1alpha1.Person) { p.Spec.SCIM.Source = "okta" }),
		"groups":                    pushed("c4", func(p *v1alpha1.Person) { p.Spec.Groups = []v1alpha1.PrincipalName{"admins"} }),
		"a suspension":              pushed("c5", func(p *v1alpha1.Person) { p.Spec.Suspended = true }),
		"an owner that doesn't exist": pushed("c9", func(p *v1alpha1.Person) {
			p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "gone", UID: "00000000-0000-0000-0000-000000000000"}}
		}),
		"a finalizer": pushed("c10", func(p *v1alpha1.Person) { p.Finalizers = []string{"example.com/x"} }),
		"a slack account": pushed("c6", func(p *v1alpha1.Person) {
			p.Spec.Accounts = append(p.Spec.Accounts, v1alpha1.Account{System: "slack", ID: "T1/U1"})
		}),
		"another sign-in": pushed("c7", func(p *v1alpha1.Person) { p.Spec.Accounts[0].ID = issuer + "#another" }),
		"two sign-ins": pushed("c8", func(p *v1alpha1.Person) {
			p.Spec.Accounts = append(p.Spec.Accounts, v1alpha1.Account{System: "oidc", ID: issuer + "#x"})
		}),
	} {
		require.ErrorContains(t, kube.Create(ctx, person), "ValidatingAdmissionPolicy", what)
	}
	for what, change := range map[string]func(*v1alpha1.Person){
		"groups":        func(a *v1alpha1.Person) { a.Spec.Groups = []v1alpha1.PrincipalName{"admins"} },
		"a suspension":  func(a *v1alpha1.Person) { a.Spec.Suspended = true },
		"a label":       func(a *v1alpha1.Person) { a.Labels = map[string]string{"a": "b"} },
		"an annotation": func(a *v1alpha1.Person) { a.Annotations = map[string]string{"a": "b"} },
		"an owner that doesn't exist": func(a *v1alpha1.Person) {
			a.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "gone", UID: "00000000-0000-0000-0000-000000000000"}}
		},
		"a finalizer": func(a *v1alpha1.Person) { a.Finalizers = []string{"example.com/x"} },
		"a slack account": func(a *v1alpha1.Person) {
			a.Spec.Accounts = append(a.Spec.Accounts, v1alpha1.Account{System: "slack", ID: "T1/U1"})
		},
		"the sign-in out": func(a *v1alpha1.Person) { a.Spec.Accounts = nil },
		"the source":      func(a *v1alpha1.Person) { a.Spec.SCIM.Source = "okta" },
		"the scim block":  func(a *v1alpha1.Person) { a.Spec.SCIM = nil },
	} {
		require.Error(t, update(change), what)
	}
	require.NoError(t, update(func(a *v1alpha1.Person) {
		a.Spec.SCIM.DisplayName, a.Spec.SCIM.Inactive = "Alice", v1alpha1.InactiveDisabled
	}))

	// It may not change a record made by hand, hand it over, or delete anything.
	before := handMade.DeepCopy()
	handMade.Spec.SCIM = &v1alpha1.PersonSCIM{Source: source, ExternalID: "hand"}
	require.ErrorContains(t, kube.Patch(ctx, handMade, ctrlclient.MergeFrom(before)), "ValidatingAdmissionPolicy")
	handMade.Spec.SCIM, handMade.Spec.Groups = nil, []v1alpha1.PrincipalName{"x"}
	require.ErrorContains(t, kube.Patch(ctx, handMade, ctrlclient.MergeFrom(before)), "ValidatingAdmissionPolicy")
	require.ErrorContains(t, kube.Delete(ctx, handMade), "forbidden")
	var a v1alpha1.Person
	require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: people.NameFor(signIn)}, &a))
	require.Equal(t, "Alice", a.Spec.SCIM.DisplayName)
}

// cluster starts an API server with the CRDs, and the chart's Role and admission policy for a push. It returns an
// administrator's client and the server's.
func cluster(t *testing.T) (admin ctrlclient.Client, kube ctrlclient.WithWatch) {
	t.Helper()
	return clusterWith(t, "people.connect.byEmail=true")
}

// clusterWith is cluster with more chart values, as helm's --set takes them.
func clusterWith(t *testing.T, values string) (admin ctrlclient.Client, kube ctrlclient.WithWatch) {
	t.Helper()
	_, admin, kube = clusterCfg(t, values)
	return admin, kube
}

// clusterCfg is clusterWith that also returns the administrator's config.
func clusterCfg(t *testing.T, values string) (cfg *rest.Config, admin ctrlclient.Client, kube ctrlclient.WithWatch) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	admin, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	require.NoError(t, admin.Create(t.Context(), &corev1.Namespace{Name: namespace}))
	out, err := exec.CommandContext(t.Context(), "helm", "template", "kw", filepath.Join("..", "..", "charts", "kworkflow"), "--namespace", namespace,
		"-s", "templates/server-people.yaml", "--set", "responseSigning.publicKeys={k},responseSigning.secret=s",
		"--set", "server.oidc.issuer="+issuer+",server.oidc.clientID=kworkflow,server.oidc.usernameClaim=sub,people.scim.tokensSecret=scim-tokens,people.scim.source="+source+","+values).Output()
	require.NoError(t, err)
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var u unstructured.Unstructured
		require.NoError(t, yaml.Unmarshal([]byte(doc), &u.Object))
		if u.GetKind() == "Role" || u.GetKind() == "RoleBinding" {
			u.SetNamespace(namespace)
		}
		require.NoError(t, admin.Create(t.Context(), &u), u.GetKind())
	}
	user, err := env.AddUser(envtest.User{Name: server}, nil)
	require.NoError(t, err)
	kube, err = ctrlclient.NewWithWatch(user.Config(), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	// The policy takes a moment to apply. Until it does, the server may write a record of no use.
	probe := &v1alpha1.Person{Namespace: namespace, Name: "probe", Spec: v1alpha1.PersonSpec{User: "probe"}}
	require.NoError(t, admin.Create(t.Context(), probe))
	require.Eventually(t, func() bool {
		next := probe.DeepCopy()
		next.Spec.Groups = []v1alpha1.PrincipalName{"probe"}
		err := kube.Patch(t.Context(), next, ctrlclient.MergeFrom(probe), ctrlclient.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "ValidatingAdmissionPolicy")
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, admin.Delete(t.Context(), probe))
	return env.Config, admin, kube
}

func counted(kube ctrlclient.WithWatch, writes *atomic.Int32) ctrlclient.Client {
	return interceptor.NewClient(kube, interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			writes.Add(1)
			return c.Create(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			writes.Add(1)
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
			writes.Add(1)
			return c.Delete(ctx, obj, opts...)
		},
	})
}

func userJSON(id string, rest string) string {
	return `{"externalId":"` + id + `","userName":"u-` + id + `"` + rest + `}`
}

func TestThePushReadsWhatPocketIDSends(t *testing.T) {
	admin, kube := cluster(t)
	var writes atomic.Int32
	p := newPush(t, counted(kube, &writes))
	ctx := t.Context()
	get := func(id string) v1alpha1.Person {
		var person v1alpha1.Person
		require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: people.NameFor(issuer + "#" + id)}, &person))
		return person
	}

	// The primary address counts, and no active means active.
	secondary := `,"emails":[{"value":"home@example.com","type":"home"},{"value":"work@example.com","type":"work","primary":true}]`
	out := p.expect(201, "POST", "/scim/v2/Users", userJSON("m1", secondary))
	require.Equal(t, true, out["active"])
	require.Equal(t, "work@example.com", get("m1").Spec.SCIM.Email)
	require.Empty(t, get("m1").Spec.SCIM.Inactive)

	// The same again, by POST and by PUT, sends no write.
	writes.Store(0)
	for range 2 {
		p.expect(201, "POST", "/scim/v2/Users", userJSON("m1", secondary))
		p.expect(200, "PUT", "/scim/v2/Users/"+out["id"].(string), userJSON("m1", secondary))
	}
	require.EqualValues(t, 0, writes.Load())
	p.expect(200, "PUT", "/scim/v2/Users/"+out["id"].(string), userJSON("m1", `,"displayName":"New"`))
	require.EqualValues(t, 1, writes.Load())

	// A person who is disabled and unchanged sends none either, with no sign-in asked for.
	p.expect(200, "PUT", "/scim/v2/Users/"+out["id"].(string), userJSON("m1", `,"active":false`))
	writes.Store(0)
	p.expect(200, "PUT", "/scim/v2/Users/"+out["id"].(string), userJSON("m1", `,"active":false`))
	require.EqualValues(t, 0, writes.Load())

	// A page that starts below 1 starts at 1.
	for _, start := range []string{"0", "-5"} {
		page := p.expect(200, "GET", "/scim/v2/Users?startIndex="+start+"&count=1", "")
		require.EqualValues(t, 1, page["startIndex"])
		require.Len(t, page["Resources"], 1)
	}
}

// A push that takes access away is never refused for the sign-in.
func TestTakingAccessAwayAlwaysWorks(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	ctx := t.Context()
	hand := func(name string, spec v1alpha1.PersonSpec) *v1alpha1.Person {
		person := &v1alpha1.Person{Namespace: namespace, Name: name, Spec: spec}
		require.NoError(t, admin.Create(ctx, person))
		return person
	}
	inactive := func(person *v1alpha1.Person) v1alpha1.PersonInactive {
		require.NoError(t, admin.Get(ctx, ctrlclient.ObjectKeyFromObject(person), person))
		return person.Spec.SCIM.Inactive
	}
	handedOver := func(id string) *v1alpha1.PersonSCIM { return &v1alpha1.PersonSCIM{Source: source, ExternalID: id} }

	// A handed-over record with the sign-in of another issuer can't take ours, and can be turned off.
	kim := hand("kim", v1alpha1.PersonSpec{User: "kim", SCIM: handedOver("k1"),
		Accounts: []v1alpha1.Account{{System: "oidc", ID: "https://old.example.com#k1"}, {System: "slack", ID: "T1/U1"}}})
	refused := p.expect(400, "PUT", "/scim/v2/Users/"+string(kim.UID), userJSON("k1", ""))
	require.Contains(t, refused["detail"], "the API server refused the person. ")
	require.NotContains(t, refused["detail"], "Fields: ,")
	require.Contains(t, refused["detail"], "oidc sign-in", "a refusal by the policy gives the policy's message")
	require.Contains(t, p.logs.String(), "reason=")
	p.expect(200, "PUT", "/scim/v2/Users/"+string(kim.UID), userJSON("k1", `,"active":false`))
	require.Equal(t, v1alpha1.InactiveDisabled, inactive(kim))
	p.expect(204, "DELETE", "/scim/v2/Users/"+string(kim.UID), "")
	require.Equal(t, v1alpha1.InactiveRemoved, inactive(kim))
	require.Len(t, kim.Spec.Accounts, 2)

	// Another record that lists the sign-in refuses letting her in, and not turning her off.
	lea := hand("lea", v1alpha1.PersonSpec{User: "lea", SCIM: handedOver("l1"), Accounts: []v1alpha1.Account{{System: "slack", ID: "T1/U2"}}})
	hand("lea-old", v1alpha1.PersonSpec{User: "lea-old", Accounts: []v1alpha1.Account{{System: "oidc", ID: issuer + "#l1"}}})
	p.expect(409, "PUT", "/scim/v2/Users/"+string(lea.UID), userJSON("l1", ""))
	p.expect(200, "PUT", "/scim/v2/Users/"+string(lea.UID), userJSON("l1", `,"active":false`))
	require.Equal(t, v1alpha1.InactiveDisabled, inactive(lea))

	// The username prefix and the issuer changed after the first push. The policy still holds the old ones for a
	// new sign-in, and a person can still be turned off.
	fay := p.expect(201, "POST", "/scim/v2/Users", userJSON("f1", ""))["id"].(string)
	p.h.UserPrefix, p.h.Issuer = "oidc:", issuer+"/"
	p.expect(200, "PUT", "/scim/v2/Users/"+fay, userJSON("f1", `,"active":false`))
	p.expect(204, "DELETE", "/scim/v2/Users/"+fay, "")
}

// Somebody else who owns a field of the scim block doesn't keep the push from clearing it.
func TestThePushClearsWhatSomebodyElseAlsoOwns(t *testing.T) {
	admin, kube := cluster(t)
	p := newPush(t, kube)
	ctx := t.Context()
	id := p.expect(201, "POST", "/scim/v2/Users", userJSON("d1", `,"emails":[{"value":"d1@example.com","primary":true}]`))["id"].(string)
	var d v1alpha1.Person
	key := ctrlclient.ObjectKey{Namespace: namespace, Name: people.NameFor(issuer + "#d1")}
	// GitOps applies the same record with fields that the push writes too.
	apply := func(scim map[string]any) {
		u := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kworkflow.dev/v1alpha1", "kind": "Person",
			"metadata": map[string]any{"name": key.Name, "namespace": namespace}, "spec": map[string]any{"scim": scim}}}
		require.NoError(t, admin.Apply(ctx, ctrlclient.ApplyConfigurationFromUnstructured(u), ctrlclient.FieldOwner("flux"), ctrlclient.ForceOwnership))
	}
	apply(map[string]any{"source": source, "externalID": "d1", "inactive": "Disabled", "email": "d1@example.com"})
	p.expect(200, "PUT", "/scim/v2/Users/"+id, userJSON("d1", `,"emails":[{"value":"d1@example.com","primary":true}]`))
	require.NoError(t, admin.Get(ctx, key, &d))
	require.Empty(t, d.Spec.SCIM.Inactive, "active:true clears what an administrator also wrote")
	apply(map[string]any{"source": source, "externalID": "d1", "email": "d1@example.com"})
	p.expect(204, "DELETE", "/scim/v2/Users/"+id, "")
	require.NoError(t, admin.Get(ctx, key, &d))
	require.Empty(t, d.Spec.SCIM.Email, "a removal drops an address that an administrator also wrote")
	require.Equal(t, v1alpha1.InactiveRemoved, d.Spec.SCIM.Inactive)
}
