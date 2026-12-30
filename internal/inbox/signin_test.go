package inbox

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

func signInAccount(subject string) v1alpha1.Account {
	return v1alpha1.Account{System: v1alpha1.AccountOIDC, ID: issuer + "#" + subject}
}

func signInInbox(t *testing.T, r records) (*Inbox, *http.ServeMux, func(claims map[string]any) string) {
	t.Helper()
	o, sign := testIssuer(t)
	ib := &Inbox{OIDC: o, People: r, Impersonation: anyone{}, Logger: slog.New(slog.DiscardHandler),
		Tokens: Tokens{"bridge-token": {User: bridgeAccount}, "alice-token": {User: "alice@example.com"}}}
	mux := http.NewServeMux()
	ib.Routes(mux)
	return ib, mux, func(claims map[string]any) string { return sign(standard(claims)) }
}

// Alice's record lists her sign-in, her Slack account and her GitHub ID. Whatever name her token
// computes, she is the record's alice, with the record's groups beside the token's, also at
// /codec/. A run that she starts knows her by each of those accounts. Carol's record lists no
// sign-in, so her token's name finds it and gives her nothing of it. A subject compares whole:
// one that only starts like alice's is not alice, and one with a # in it is the person whose
// record lists exactly that.
func TestASignInIsThePersonOfItsRecord(t *testing.T) {
	alice := aliceRecord.DeepCopy()
	alice.Spec.Accounts = append(alice.Spec.Accounts, signInAccount("a1"))
	dana := &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "dana", Accounts: []v1alpha1.Account{signInAccount("a1#b")}}}
	carol := &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "carol@example.com", Groups: []v1alpha1.PrincipalName{"dev"}, Accounts: []v1alpha1.Account{slackAccount("T1/U3")}}}
	ib, mux, sign := signInInbox(t, records{
		answers:  map[string]people.Answer{"alice": {Person: alice}, "dana": {Person: dana}, "carol@example.com": {Person: carol}},
		accounts: map[v1alpha1.Account]people.Answer{signInAccount("a1"): {Person: alice}, signInAccount("a1#b"): {Person: dana}},
	})
	ib.Temporal = &fakeTemporal{}
	who := func(claims map[string]any) (Admitted, []string) {
		token := sign(claims)
		w, a := admitted(mux, token, "", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		r := httptest.NewRequest(http.MethodGet, "/v1/tasks", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w = httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var list struct {
			User Admitted `json:"user"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &list), w.Body.String())
		require.Equal(t, a, list.User, "the task list names the person as /v1/admitted does")
		id, err := ib.identify(r)
		require.NoError(t, err)
		return a, id.ids()
	}

	a, ids := who(map[string]any{"sub": "a1", "email": "someone.else@example.com"})
	require.Equal(t, "alice", a.User)
	require.Equal(t, []string{"oidc:reviewers", "oidc:team-a", "ops"}, a.Groups)
	require.Equal(t, map[string]string{"githubID": "583231", "oidc": issuer + "#a1"}, a.Accounts)
	require.Equal(t, SourceRecord, a.Source)
	require.Equal(t, []string{"githubID:583231", "oidc:" + issuer + "#a1", "slack:T1/U1"}, ids)

	r := httptest.NewRequest(http.MethodPost, "/codec/decode", nil)
	r.Header.Set("Authorization", "Bearer "+sign(map[string]any{"sub": "a1"}))
	user, err := ib.Authorize(r, ir.Policy{Groups: []string{"ops"}})
	require.NoError(t, err)
	require.Equal(t, "alice", user)

	a, ids = who(map[string]any{"sub": "c1", "email": "carol@example.com"})
	require.Equal(t, "carol@example.com", a.User)
	require.Equal(t, issuer+"#c1", a.SignIn)
	require.Equal(t, []string{"oidc:team-a", "oidc:reviewers"}, a.Groups)
	require.Empty(t, a.Accounts)
	require.Equal(t, SourceSignIn, a.Source)
	require.Equal(t, []string{"oidc:" + issuer + "#c1"}, ids, "a later record under another name still knows the starter by the sign-in")

	for _, subject := range []string{"a", "a1x", "a1#", "a1#bb"} {
		a, _ = who(map[string]any{"sub": subject})
		require.Equal(t, "alice@example.com", a.User, subject)
		require.Equal(t, SourceSignIn, a.Source, subject)
	}
	a, _ = who(map[string]any{"sub": "a1#b"})
	require.Equal(t, "dana", a.User)
}

// A sign-in whose record refuses it gets 403 and never the token's own name. While the records
// can't be read it gets 503. A bridge can't name a sign-in as the account that it acts for.
func TestARefusedSignInDoesNotFallBackToItsName(t *testing.T) {
	suspended := records{accounts: map[v1alpha1.Account]people.Answer{signInAccount("b1"): {Refused: refusalReason}}}
	_, mux, sign := signInInbox(t, suspended)
	w, _ := admitted(mux, sign(map[string]any{"sub": "b1"}), "", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, PersonRefused, w.Header().Get(httpx.ReasonHeader))

	suspended.accountErr = errors.New("not listed")
	_, mux, sign = signInInbox(t, suspended)
	w, _ = admitted(mux, sign(map[string]any{"sub": "b1"}), "", "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)

	w, _ = admitted(mux, "bridge-token", "oidc:"+issuer+"#b1", "")
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
}

// Alice's record lists her sign-in. Another sign-in whose token computes her name is refused. A
// static token of that name is the operator's own word and works as before.
func TestASignInUnderTheNameOfAnotherSignInIsRefused(t *testing.T) {
	alice := &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "alice@example.com", Accounts: []v1alpha1.Account{signInAccount("a1")}}}
	_, mux, sign := signInInbox(t, records{
		answers:  map[string]people.Answer{"alice@example.com": {Person: alice}},
		accounts: map[v1alpha1.Account]people.Answer{signInAccount("a1"): {Person: alice}},
	})
	w, _ := admitted(mux, sign(map[string]any{"sub": "x9", "email": "alice@example.com"}), "", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, PersonRefused, w.Header().Get(httpx.ReasonHeader))

	w, a := admitted(mux, sign(map[string]any{"sub": "a1", "email": "alice@example.com"}), "", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, SourceRecord, a.Source)

	w, a = admitted(mux, "alice-token", "", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "alice@example.com", a.User)
}

func identified(t *testing.T, ib *Inbox, token string) Identity {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	id, err := ib.identify(r)
	require.NoError(t, err)
	return id
}

// Carol starts a run on the web before she has a record. Then a record under another name lists that sign-in,
// a second sign-in and a Slack account. From Slack and from the second sign-in she is still the starter. The
// same holds the other way: a run that she starts in Slack as the record's person knows her on the web after
// the record is gone.
func TestAStarterOnTheWebIsKnownUnderALaterRecord(t *testing.T) {
	ib, _, sign := signInInbox(t, records{})
	carol := identified(t, ib, sign(map[string]any{"sub": "c1", "email": "carol@example.com"}))
	require.Equal(t, []string{"oidc:" + issuer + "#c1"}, carol.ids())

	carla := &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "carla", Accounts: []v1alpha1.Account{slackAccount("T1/U9"), signInAccount("c1"), signInAccount("c2")}}}
	ib.People = records{answers: map[string]people.Answer{"carla": {Person: carla}}, accounts: map[v1alpha1.Account]people.Answer{
		slackAccount("T1/U9"): {Person: carla}, signInAccount("c1"): {Person: carla}, signInAccount("c2"): {Person: carla}}}
	inSlack, found, err := ib.Account(t.Context(), "slack", "T1/U9", "")
	require.NoError(t, err)
	require.True(t, found)
	second := identified(t, ib, sign(map[string]any{"sub": "c2"}))
	for name, id := range map[string]Identity{"from Slack": inSlack, "from her second sign-in": second} {
		require.Equal(t, "carla", id.User, name)
		require.Equal(t, engine.StartedThis, engine.InitiatorRefusal(carol.User, engine.SystemInbox, carol.ids(), id.User, id.Accounts, id.chats...), name)
	}

	ib.People = records{}
	again := identified(t, ib, sign(map[string]any{"sub": "c1", "email": "carol@example.com"}))
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal("carla", engine.SystemInbox, inSlack.ids(), again.User, again.Accounts, again.chats...))
}

// go-oidc takes a token of Google with iss accounts.google.com for the issuer https://accounts.google.com. The
// sign-in is named by the issuer that the server is configured with, so it is the string that a record lists.
func TestASignInIsNamedByTheConfiguredIssuer(t *testing.T) {
	const google = "https://accounts.google.com"
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	require.NoError(t, err)
	o := &OIDC{Issuer: google, UserClaim: "email", Verifier: oidc.NewVerifier(google, &oidc.StaticKeySet{PublicKeys: []crypto.PublicKey{key.Public()}}, &oidc.Config{ClientID: "inbox"})}
	claims := standard(map[string]any{"iss": "accounts.google.com", "sub": "g1"})
	token, err := jwt.Signed(signer).Claims(claims).Serialize()
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	id, err := o.identify(r)
	require.NoError(t, err)
	require.Equal(t, google+"#g1", id.signIn)
}

// Alice's record has one GitHub ID, and her token's claims give another and a login. She acts with the record's
// ID and without the login. A run that either ID started knows her as its starter. The log says that the two
// disagree, without the IDs. When the two IDs are the same she keeps the login, so a run that the login started
// with no ID knows her. Dana's record has no GitHub ID, so the token's claims are hers.
func TestARecordAndATokenThatDisagreeOnGitHub(t *testing.T) {
	alice := aliceRecord.DeepCopy()
	alice.Spec.Accounts = append(alice.Spec.Accounts, signInAccount("a1"))
	dana := &v1alpha1.Person{Spec: v1alpha1.PersonSpec{User: "dana", Accounts: []v1alpha1.Account{signInAccount("d1")}}}
	ib, _, sign := signInInbox(t, records{
		answers:  map[string]people.Answer{"alice": {Person: alice}, "dana": {Person: dana}},
		accounts: map[v1alpha1.Account]people.Answer{signInAccount("a1"): {Person: alice}, signInAccount("d1"): {Person: dana}},
	})
	var log bytes.Buffer
	ib.Logger = slog.New(slog.NewJSONHandler(&log, nil))
	ib.OIDC.AccountClaims = map[string]string{engine.GitHubIDAccount: "github_id", engine.SystemGitHub: "login"}

	id := identified(t, ib, sign(map[string]any{"sub": "a1", "github_id": 424242, "login": "octocat"}))
	require.Equal(t, map[string]string{"githubID": "583231", "oidc": issuer + "#a1"}, id.Accounts)
	for _, started := range []string{"githubID:583231", "githubID:424242"} {
		require.Equal(t, engine.StartedThis, engine.InitiatorRefusal("octocat", engine.SystemGitHub, []string{started}, id.User, id.Accounts, id.chats...), started)
	}
	require.Equal(t, 1, bytes.Count(log.Bytes(), []byte("two GitHub IDs")), log.String())
	require.NotContains(t, log.String(), "424242")
	require.NotContains(t, log.String(), "583231")

	log.Reset()
	id = identified(t, ib, sign(map[string]any{"sub": "a1", "github_id": 583231, "login": "octocat"}))
	require.Equal(t, map[string]string{"githubID": "583231", "github": "octocat", "oidc": issuer + "#a1"}, id.Accounts)
	require.Empty(t, log.String(), "the same ID twice is no contradiction")
	require.Equal(t, engine.StartedThis, engine.InitiatorRefusal("octocat", engine.SystemGitHub, nil, id.User, id.Accounts, id.chats...))

	id = identified(t, ib, sign(map[string]any{"sub": "d1", "github_id": 424242, "login": "octocat"}))
	require.Equal(t, map[string]string{"githubID": "424242", "github": "octocat", "oidc": issuer + "#d1"}, id.Accounts)
}
