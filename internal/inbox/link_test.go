package inbox

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

const linkNamespace = "kw"

// person is a record of user in the namespace that links write to.
func person(user string, accounts ...v1alpha1.Account) v1alpha1.Person {
	return v1alpha1.Person{
		Namespace: linkNamespace, Name: people.NameFor(user), UID: types.UID(user),
		Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: accounts},
	}
}

// signedUp lists the sign-in of the subject s1, which alice's token carries.
var signedUp = signInAccount("s1")

// linkWorld is a server with links on, over a fake API server that holds the records.
type linkWorld struct {
	t      *testing.T
	ib     *Inbox
	mux    *http.ServeMux
	kube   ctrlclient.Client
	sign   func(map[string]any) string
	log    *bytes.Buffer
	mu     sync.Mutex
	writes []string
	now    time.Time
	// forbid makes the API server refuse each patch, as an admission policy would.
	forbid bool
}

func newLinkWorld(t *testing.T, persons ...v1alpha1.Person) *linkWorld {
	t.Helper()
	w := &linkWorld{t: t, log: &bytes.Buffer{}, now: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)}
	builder := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			w.wrote("create")
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.UpdateOption) error {
			w.wrote("update")
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
			w.wrote("delete")
			return c.Delete(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			if w.forbid {
				return apierrors.NewForbidden(schema.GroupResource{Group: "kworkflow.dev", Resource: "people"}, obj.GetName(), errors.New("ValidatingAdmissionPolicy denied it"))
			}
			dry := (&ctrlclient.PatchOptions{}).ApplyOptions(opts).DryRun != nil
			if !dry {
				w.wrote("patch")
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	for i := range persons {
		builder = builder.WithObjects(&persons[i])
	}
	w.kube = builder.Build()
	o, sign := testIssuer(t)
	w.sign = sign
	key := newSigningKey(t)
	w.ib = &Inbox{OIDC: o, People: recordsOf(persons), Impersonation: anyone{}, SigningKey: key, Now: func() time.Time { return w.now },
		Logger: slog.New(slog.NewJSONHandler(w.log, nil)), Tokens: Tokens{"bridge-token": {User: bridgeAccount}, "alice-token": {User: "alice@example.com"}},
		Links: &Links{URL: "https://inbox.example.com/", Kube: w.kube, Namespace: linkNamespace}}
	w.mux = http.NewServeMux()
	w.ib.Routes(w.mux)
	return w
}

func (w *linkWorld) wrote(verb string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes = append(w.writes, verb)
}

func newSigningKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	return key
}

// recordsOf answers lookups as the index does: by name and by account, and a broken record refuses.
func recordsOf(persons []v1alpha1.Person) records {
	r := records{answers: map[string]people.Answer{}, accounts: map[v1alpha1.Account]people.Answer{}}
	for i := range persons {
		p := &persons[i]
		answer := people.Answer{Person: p}
		if reason := people.Broken(p); reason != "" {
			answer = people.Answer{Refused: reason}
		}
		r.answers[string(p.Spec.User)] = answer
		for _, a := range p.Spec.Accounts {
			r.accounts[a] = answer
		}
	}
	return r
}

// link is what the bridge would give for the Slack account T1/U1 whose confirmed address is address.
func (w *linkWorld) link(address string) string {
	w.t.Helper()
	l := connectLink{Account: "T1/U1", Handle: "@jane", Workspace: "Acme", Issued: w.now.Unix()}
	if lower, ok := people.LowerASCII(address); ok {
		l.Address = w.ib.addressMac(lower)
	}
	return w.ib.signLink(l)
}

// token is an ID token of alice, who signed in as subject s1 and whose address the provider confirmed.
func (w *linkWorld) token(claims map[string]any) string {
	all := map[string]any{"sub": "s1", "email_verified": true}
	maps.Copy(all, claims)
	return w.sign(standard(all))
}

func (w *linkWorld) post(token, body string) *httptest.ResponseRecorder {
	return postLink(w.mux, token, body)
}

func postLink(mux *http.ServeMux, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/v1/connect/link", strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	return rec
}

func (w *linkWorld) answer(token, link string, connect bool) (int, linkAnswer) {
	w.t.Helper()
	body, _ := json.Marshal(map[string]any{"link": link, "connect": connect})
	rec := w.post(token, string(body))
	var out linkAnswer
	if rec.Code == http.StatusOK {
		require.NoError(w.t, json.Unmarshal(rec.Body.Bytes(), &out), rec.Body.String())
	}
	return rec.Code, out
}

func (w *linkWorld) slackOf(user string) (ids []string) {
	w.t.Helper()
	var p v1alpha1.Person
	require.NoError(w.t, w.kube.Get(w.t.Context(), ctrlclient.ObjectKey{Namespace: linkNamespace, Name: people.NameFor(user)}, &p))
	for _, a := range p.Spec.Accounts {
		if a.System == v1alpha1.AccountSlack {
			ids = append(ids, a.ID)
		}
	}
	return ids
}

// TestALinkAddsOneSlackAccount has each row of the rule: the record is the one that lists the sign-in, or else the one
// of the token's name with no sign-in, and a link adds the account only when nothing else is in the way. Asking first
// writes nothing.
func TestALinkAnswerNamesTheSignInOfItsOwnRequest(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	link := w.link("alice@example.com")
	for _, sub := range []string{"s1", "s2"} {
		code, out := w.answer(w.token(map[string]any{"sub": sub}), link, false)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, w.ib.OIDC.Issuer+"#"+sub, out.SignIn)
	}
}

func TestALinkAddsOneSlackAccount(t *testing.T) {
	jane := func(more ...v1alpha1.Account) v1alpha1.Person {
		return person("jane", append([]v1alpha1.Account{signedUp}, more...)...)
	}
	suspended := jane()
	suspended.Spec.Suspended = true
	inactive := jane()
	inactive.Spec.SCIM = &v1alpha1.PersonSCIM{Source: "pocket", ExternalID: "s1", Inactive: v1alpha1.InactiveDisabled}
	nameSuspended := person("alice@example.com")
	nameSuspended.Spec.Suspended = true
	for name, c := range map[string]struct {
		persons []v1alpha1.Person
		address string
		claim   map[string]any
		// userClaim is the claim that names the person, when it isn't the address.
		userClaim string
		code      int
		state     string
		// added is the user whose record gets the account, or empty when none does.
		added string
	}{
		"a record with the sign-in":                  {persons: []v1alpha1.Person{jane()}, state: "connected", added: "jane"},
		"the address in other letters":               {persons: []v1alpha1.Person{jane()}, address: "Alice@EXAMPLE.com", state: "connected", added: "jane"},
		"a record of the token's name, made by hand": {persons: []v1alpha1.Person{person("alice@example.com")}, state: "connected", added: "alice@example.com"},
		"another address at Slack":                   {persons: []v1alpha1.Person{jane()}, address: "other@example.com", state: "no_match"},
		"two records, the sign-in says which": {persons: []v1alpha1.Person{jane(), person("bob", signInAccount("s2"))},
			state: "connected", added: "jane"},
		"another Slack account":                     {persons: []v1alpha1.Person{jane(slackAccount("T1/U9"))}, state: "has_account"},
		"another record lists the account":          {persons: []v1alpha1.Person{jane(), person("bob", slackAccount("T1/U1"))}, state: "taken"},
		"the same record lists it":                  {persons: []v1alpha1.Person{jane(slackAccount("T1/U1"))}, state: "connected"},
		"no record":                                 {state: "no_record"},
		"two records list the sign-in":              {persons: []v1alpha1.Person{jane(), person("bob", signedUp)}, state: "refused"},
		"a name that passes to somebody else":       {persons: []v1alpha1.Person{person("alice@example.com")}, userClaim: "preferred_username", claim: map[string]any{"preferred_username": "alice@example.com"}, state: "no_record"},
		"a name from sub":                           {persons: []v1alpha1.Person{person("s1")}, userClaim: "sub", state: "connected", added: "s1"},
		"a record of the name that lists a sign-in": {persons: []v1alpha1.Person{person("alice@example.com", signInAccount("other"))}, code: http.StatusForbidden},
		"a suspended record with the sign-in":       {persons: []v1alpha1.Person{suspended}, code: http.StatusForbidden},
		"an inactive record":                        {persons: []v1alpha1.Person{inactive}, code: http.StatusForbidden},
		"a suspended record of the name":            {persons: []v1alpha1.Person{nameSuspended}, code: http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			w := newLinkWorld(t, c.persons...)
			if c.userClaim != "" {
				w.ib.OIDC.UserClaim = c.userClaim
			}
			link := w.link(cmpOr(c.address, "alice@example.com"))
			token := w.token(c.claim)
			code, out := w.answer(token, link, false)
			if c.code != 0 {
				require.Equal(t, c.code, code)
				code, _ = w.answer(token, link, true)
				require.Equal(t, c.code, code)
				require.Empty(t, w.writes)
				return
			}
			require.Equal(t, http.StatusOK, code)
			wantFirst := c.state
			if c.added != "" {
				wantFirst = "ready"
			}
			require.Equal(t, wantFirst, out.State, "asking first")
			require.Equal(t, "@jane", out.Slack.Handle)
			if c.userClaim == "" {
				require.Equal(t, "alice@example.com", out.User)
			}
			require.Empty(t, w.writes, "asking writes nothing")
			if c.added != "" {
				require.Empty(t, w.slackOf(c.added), "asking adds nothing")
			}

			code, out = w.answer(token, link, true)
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, c.state, out.State)
			if c.added != "" {
				require.Equal(t, []string{"T1/U1"}, w.slackOf(c.added))
				require.Equal(t, []string{"patch"}, w.writes)
			} else if c.state != "connected" {
				require.Empty(t, w.writes)
			}
		})
	}
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// TestALinkMakesNoRecordAndNoGroup has a link change one thing in one record, the accounts, and never create, update
// or delete: a person without a record gets none, and a record keeps its groups.
func TestALinkMakesNoRecordAndNoGroup(t *testing.T) {
	jane := person("jane", signedUp)
	jane.Spec.Groups = []v1alpha1.PrincipalName{"dev"}
	w := newLinkWorld(t, jane)
	code, out := w.answer(w.token(nil), w.link("alice@example.com"), true)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "connected", out.State)
	var got v1alpha1.Person
	require.NoError(t, w.kube.Get(t.Context(), ctrlclient.ObjectKeyFromObject(&jane), &got))
	require.Equal(t, []v1alpha1.PrincipalName{"dev"}, got.Spec.Groups)
	require.Equal(t, []v1alpha1.Account{signedUp, slackAccount("T1/U1")}, got.Spec.Accounts)
	require.Nil(t, got.Spec.SCIM)

	w = newLinkWorld(t)
	code, out = w.answer(w.token(nil), w.link("alice@example.com"), true)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "no_record", out.State)
	var all v1alpha1.PersonList
	require.NoError(t, w.kube.List(t.Context(), &all))
	require.Empty(t, all.Items)
	require.Empty(t, w.writes)
}

// TestALinkNeedsTheSameVerifiedAddress has a match need email_verified of exactly true and the same ASCII address, so
// the Kelvin sign doesn't pass for k, and a Slack address that isn't ASCII matches nothing.
func TestALinkNeedsTheSameVerifiedAddress(t *testing.T) {
	for name, c := range map[string]struct {
		linked string
		claims map[string]any
		match  bool
	}{
		"the same":                   {"alice@example.com", nil, true},
		"the same in other letters":  {"ALICE@example.com", nil, true},
		"another address":            {"bob@example.com", nil, false},
		"the Kelvin sign for k":      {"kay@example.com", map[string]any{"email": "\u212Aay@example.com"}, false},
		"the Kelvin sign at Slack":   {"\u212Aay@example.com", map[string]any{"email": "kay@example.com"}, false},
		"a non-ASCII address, equal": {"ünï@example.com", map[string]any{"email": "ünï@example.com"}, false},
		"no address in the token":    {"alice@example.com", map[string]any{"email": nil}, false},
		"email_verified missing":     {"alice@example.com", map[string]any{"email_verified": nil}, false},
		"email_verified false":       {"alice@example.com", map[string]any{"email_verified": false}, false},
		`email_verified "true"`:      {"alice@example.com", map[string]any{"email_verified": "true"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			w := newLinkWorld(t, person("jane", signedUp))
			// The name comes from sub, so that a token whose address isn't verified still signs in.
			w.ib.OIDC.UserClaim = "sub"
			code, out := w.answer(w.token(c.claims), w.link(c.linked), true)
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, c.match, out.Match)
			if c.match {
				require.Equal(t, "connected", out.State)
				return
			}
			require.Equal(t, "no_match", out.State)
			require.Empty(t, w.writes)
			require.Empty(t, w.slackOf("jane"))
		})
	}
}

// TestAnOldOrChangedLinkIsRefused has a link work for 30 minutes and only as this inbox's key signed it, under the
// link's own label.
func TestAnOldOrChangedLinkIsRefused(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	token := w.token(nil)
	link := w.link("alice@example.com")
	w.now = w.now.Add(linkLife)
	code, _ := w.answer(token, link, false)
	require.Equal(t, http.StatusOK, code, "30 minutes old")
	w.now = w.now.Add(time.Second)
	rec := w.post(token, `{"link":"`+link+`","connect":true}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, linkExpired, rec.Header().Get(httpx.ReasonHeader))
	w.now = w.now.Add(-linkLife - time.Second)

	body, signature, _ := strings.Cut(strings.TrimPrefix(link, linkPrefix), ".")
	raw, err := base64.RawURLEncoding.DecodeString(body)
	require.NoError(t, err)
	enc := base64.RawURLEncoding
	altered := strings.Replace(string(raw), "T1/U1", "T1/U2", 1)
	other := newSigningKey(t)
	for what, bad := range map[string]string{
		"another account":      linkPrefix + enc.EncodeToString([]byte(altered)) + "." + signature,
		"no signature":         linkPrefix + body,
		"no prefix":            body + "." + signature,
		"another prefix":       "kw2." + body + "." + signature,
		"nothing":              "",
		"signed by a stranger": linkPrefix + body + "." + enc.EncodeToString(ed25519.Sign(other, append([]byte(linkLabel), raw...))),
		"signed with no label": linkPrefix + body + "." + enc.EncodeToString(ed25519.Sign(w.ib.SigningKey, raw)),
		"signed as a response": linkPrefix + body + "." + enc.EncodeToString(ed25519.Sign(w.ib.SigningKey, append([]byte("kagent-workflows respond v1\n"), raw...))),
		"not base64":           linkPrefix + "!!." + signature,
	} {
		rec := w.post(token, `{"link":"`+bad+`","connect":true}`)
		require.Equal(t, http.StatusBadRequest, rec.Code, what)
		require.Equal(t, linkInvalid, rec.Header().Get(httpx.ReasonHeader), what)
	}
	require.Empty(t, w.writes)
	require.Empty(t, w.slackOf("jane"))
}

// TestTwoServersTakeOneLink has a link that one server made open at another with the same key, and not at one with
// another.
func TestTwoServersTakeOneLink(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	token, link := w.token(nil), w.link("alice@example.com")
	body := `{"link":"` + link + `"}`
	serve := func(key ed25519.PrivateKey) *http.ServeMux {
		second := *w.ib
		second.SigningKey = key
		mux := http.NewServeMux()
		second.Routes(mux)
		return mux
	}
	require.Equal(t, http.StatusOK, postLink(serve(w.ib.SigningKey), token, body).Code)
	require.Equal(t, http.StatusBadRequest, postLink(serve(newSigningKey(t)), token, body).Code)
}

// TestOnlyASignInTakesALink has the route refuse a static token, a ServiceAccount's, a person acted for, a missing
// token and a server without the setting.
func TestOnlyASignInTakesALink(t *testing.T) {
	w := newLinkWorld(t, person("alice@example.com"))
	link := w.link("alice@example.com")
	body := `{"link":"` + link + `","connect":true}`
	for what, headers := range map[string]map[string]string{
		"a static token":            {"Authorization": "Bearer alice-token"},
		"the bridge's token":        {"Authorization": "Bearer bridge-token"},
		"the bridge for a person":   {"Authorization": "Bearer bridge-token", "Impersonate-User": "alice@example.com", AccountHeader: "slack:T1/U1"},
		"a static token for a name": {"Authorization": "Bearer alice-token", "Impersonate-User": "alice@example.com"},
		"no token":                  {},
		"text that isn't a token":   {"Authorization": "Bearer nonsense"},
	} {
		r := httptest.NewRequest(http.MethodPost, "/v1/connect/link", strings.NewReader(body))
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		w.mux.ServeHTTP(rec, r)
		require.Equal(t, http.StatusUnauthorized, rec.Code, what)
	}
	require.Empty(t, w.writes)
	require.Empty(t, w.slackOf("alice@example.com"))

	code, out := w.answer(w.token(nil), link, true)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "connected", out.State)

	w.ib.Links = nil
	rec := w.post(w.token(nil), body)
	require.Equal(t, http.StatusNotFound, rec.Code)

	cross := httptest.NewRequest(http.MethodPost, "https://inbox.example/v1/connect/link", strings.NewReader(body))
	cross.Header.Set("Authorization", "Bearer "+w.token(nil))
	cross.Header.Set("Sec-Fetch-Site", "cross-site")
	rec = httptest.NewRecorder()
	w.mux.ServeHTTP(rec, cross)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, CrossSite, rec.Header().Get(httpx.ReasonHeader))
}

// TestABridgeWithoutAHandleGetsNoLink has the bridge get a link only when it sends a handle, the account has no
// record, and connecting by address didn't work.
func TestABridgeWithoutAHandleGetsNoLink(t *testing.T) {
	ask := func(w *linkWorld, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/connect", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer bridge-token")
		r.Header.Set(AccountHeader, "slack:T1/U1")
		rec := httptest.NewRecorder()
		w.mux.ServeHTTP(rec, r)
		return rec
	}
	w := newLinkWorld(t)
	rec := ask(w, `{"address":"jane@example.com","handle":"@jane","workspace":"Acme"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var out map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	require.True(t, strings.HasPrefix(out["url"], "https://inbox.example.com/?link=kw1."), out["url"])
	require.NotContains(t, rec.Body.String(), "jane@example.com")
	require.NotContains(t, out["url"], "jane")

	rec = ask(w, `{"address":"jane@example.com"}`)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, NoRecord, rec.Header().Get(httpx.ReasonHeader))
	require.Equal(t, http.StatusBadRequest, ask(w, `{"address":"jane@example.com","handle":"`+strings.Repeat("a", 129)+`"}`).Code)

	listed := newLinkWorld(t, person("jane", slackAccount("T1/U1")))
	require.Equal(t, http.StatusConflict, ask(listed, `{"address":"jane@example.com","handle":"@jane"}`).Code, "a record lists the account")

	c := &connects{name: "Jane", ok: true}
	w.ib.Connector = c
	rec = ask(w, `{"address":"jane@example.com","handle":"@jane"}`)
	require.JSONEq(t, `{"name":"Jane"}`, rec.Body.String(), "by address first")
	c.ok = false
	require.Contains(t, ask(w, `{"address":"jane@example.com","handle":"@jane"}`).Body.String(), `"url"`)

	w.ib.Links = nil
	require.Equal(t, http.StatusForbidden, ask(w, `{"address":"jane@example.com","handle":"@jane"}`).Code, "no link without the setting")
}

// TestNoAddressGetsIntoALogOrAnAnswer has no address in a link, an answer, a log line, or the error text of a refusal.
func TestNoAddressGetsIntoALogOrAnAnswer(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	// The name comes from sub, as it does where the address isn't the name.
	w.ib.OIDC.UserClaim = "sub"
	const address = "unique.address@example.com"
	link := w.link(address)
	raw, err := base64.RawURLEncoding.DecodeString(strings.Split(strings.TrimPrefix(link, linkPrefix), ".")[0])
	require.NoError(t, err)
	require.NotContains(t, string(raw), "unique")
	require.NotContains(t, link, "unique")

	var answers strings.Builder
	for _, claims := range []map[string]any{{"email": address}, {"email": address, "email_verified": false}} {
		body, _ := json.Marshal(map[string]any{"link": link, "connect": true})
		rec := w.post(w.token(claims), string(body))
		answers.WriteString(rec.Body.String())
		rec = w.post(w.token(claims), `{"link":"kw1.`+address+`"}`)
		answers.WriteString(rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/admitted", nil)
	req.Header.Set("Authorization", "Bearer "+w.token(map[string]any{"email": address}))
	rec := httptest.NewRecorder()
	w.mux.ServeHTTP(rec, req)
	answers.WriteString(rec.Body.String())
	require.NotContains(t, answers.String(), "unique")
	require.NotContains(t, w.log.String(), "unique")
	require.NotContains(t, w.log.String(), "kw1.")
}

// TestALinkCountsByHowItFoundThePerson has a connect by link count under by=link.
func TestALinkCountsByHowItFoundThePerson(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	labels := map[string]string{"by": "link", "outcome": "connected"}
	before := metricstest.Value(t, "kw_people_connected_total", labels)
	_, _ = w.answer(w.token(nil), w.link("alice@example.com"), false)
	require.EqualValues(t, 0, metricstest.Value(t, "kw_people_connected_total", labels)-before, "asking counts nothing")
	_, _ = w.answer(w.token(nil), w.link("alice@example.com"), true)
	require.EqualValues(t, 1, metricstest.Value(t, "kw_people_connected_total", labels)-before)
}

// TestAWriteThatTheAPIServerForbidsGivesOperator has a record that the policy keeps the server from writing answer
// operator, with the API server's reason in the log and no address.
func TestAWriteThatTheAPIServerForbidsGivesOperator(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	w.forbid = true
	code, out := w.answer(w.token(nil), w.link("alice@example.com"), true)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "operator", out.State)
	require.Contains(t, w.log.String(), "ValidatingAdmissionPolicy denied it")
	require.NotContains(t, w.log.String(), "alice@example.com")
}

// TestALinkFromTheFutureIsRefused has a link dated more than a minute ahead fail, so a clock that is wrong or a link
// made by hand doesn't last longer than 30 minutes.
func TestALinkFromTheFutureIsRefused(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	link := w.link("alice@example.com")
	w.now = w.now.Add(-2 * time.Minute)
	rec := w.post(w.token(nil), `{"link":"`+link+`","connect":true}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, linkInvalid, rec.Header().Get(httpx.ReasonHeader))
	w.now = w.now.Add(time.Minute)
	code, _ := w.answer(w.token(nil), link, false)
	require.Equal(t, http.StatusOK, code, "a minute of clock difference between servers is allowed")
	require.Empty(t, w.writes)
}

// TestABodyOver4KiBIsRefused has the route read no more than 4 KiB.
func TestABodyOver4KiBIsRefused(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	rec := w.post(w.token(nil), `{"link":"`+strings.Repeat("a", 4<<10)+`"}`)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
}

// TestAMacUnderAnotherLabelDoesNotMatch has a link whose address mac is made under the label of the signature fail to
// match, though the inbox signed the link.
func TestAMacUnderAnotherLabelDoesNotMatch(t *testing.T) {
	w := newLinkWorld(t, person("jane", signedUp))
	mac := hmac.New(sha256.New, w.ib.SigningKey.Seed())
	mac.Write([]byte(linkLabel + "alice@example.com"))
	link := w.ib.signLink(connectLink{Account: "T1/U1", Handle: "@jane", Issued: w.now.Unix(), Address: mac.Sum(nil)})
	code, out := w.answer(w.token(nil), link, true)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "no_match", out.State)
	require.Empty(t, w.writes)
}
