package inbox

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

type connects struct {
	account v1alpha1.Account
	address string
	name    string
	ok      bool
	err     error
}

func (c *connects) Connect(_ context.Context, account v1alpha1.Account, address string) (string, bool, error) {
	c.account, c.address = account, address
	return c.name, c.ok, c.err
}

// TestABridgeConnectsAnAccountByAddress has the route take the bridge's grant on the accounts of Slack and nothing
// else, and give the name or no_record.
func TestABridgeConnectsAnAccountByAddress(t *testing.T) {
	grants := map[string]bool{"slack": true, "github": true}
	ask := func(b *Inbox, token, account, body string) *httptest.ResponseRecorder {
		mux := http.NewServeMux()
		b.Routes(mux)
		r := httptest.NewRequest(http.MethodPost, "/v1/connect", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set(AccountHeader, account)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	inbox := func(c connector) *Inbox {
		return &Inbox{Connector: c, Logger: slog.New(slog.DiscardHandler),
			Tokens: Tokens{"alice": {User: "alice"}, "bridge": {User: "system:serviceaccount:kw:slack"}, "other": {User: "system:serviceaccount:kw:other"}},
			Impersonation: &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
					review := obj.(*authorizationv1.SubjectAccessReview)
					// alice, a person, holds the grant too, so that only the route's own check keeps her out.
					review.Status.Allowed = (review.Spec.User == "system:serviceaccount:kw:slack" || review.Spec.User == "alice") && grants[review.Spec.ResourceAttributes.Name]
					return nil
				},
			}).Build()}}
	}
	body := `{"address":"jane@example.com"}`

	c := &connects{name: "Jane Doe", ok: true}
	w := ask(inbox(c), "bridge", "slack:T1/U1", body)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.JSONEq(t, `{"name":"Jane Doe"}`, w.Body.String())
	require.Equal(t, v1alpha1.Account{System: "slack", ID: "T1/U1"}, c.account)
	require.Equal(t, "jane@example.com", c.address)

	c = &connects{}
	w = ask(inbox(c), "bridge", "slack:T1/U1", body)
	require.Equal(t, 403, w.Code)
	require.Equal(t, NoRecord, w.Header().Get(httpx.ReasonHeader))

	c = &connects{err: errors.New("the API server is down")}
	require.Equal(t, 503, ask(inbox(c), "bridge", "slack:T1/U1", body).Code)

	person := &connects{ok: true}
	require.Equal(t, http.StatusForbidden, ask(inbox(person), "alice", "slack:T1/U1", body).Code, "a person with the grant")
	require.Empty(t, person.address, "a person connects nothing")
	for what, w := range map[string]*httptest.ResponseRecorder{
		"a person":                   ask(inbox(&connects{ok: true}), "alice", "slack:T1/U1", body),
		"a bridge without the grant": ask(inbox(&connects{ok: true}), "other", "slack:T1/U1", body),
		"no account header":          ask(inbox(&connects{ok: true}), "bridge", "", body),
		"no token":                   ask(inbox(&connects{ok: true}), "", "slack:T1/U1", body),
	} {
		require.GreaterOrEqual(t, w.Code, 400, what)
		require.Less(t, w.Code, 500, what)
	}
	c = &connects{ok: true}
	require.Equal(t, 400, ask(inbox(c), "bridge", "github:1", body).Code, "only Slack connects by address")
	require.Equal(t, 400, ask(inbox(c), "bridge", "slack:T1/U1", `{"address":""}`).Code)
	require.Equal(t, 400, ask(inbox(c), "bridge", "slack:T1/U1", `nope`).Code)
	require.Equal(t, 413, ask(inbox(c), "bridge", "slack:T1/U1", `{"address":"`+strings.Repeat("a", 2000)+`"}`).Code)
	require.Empty(t, c.address, "none of these reached the connector")

	cross := &connects{ok: true}
	mux := http.NewServeMux()
	inbox(cross).Routes(mux)
	r := httptest.NewRequest(http.MethodPost, "https://inbox.example/v1/connect", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer bridge")
	r.Header.Set(AccountHeader, "slack:T1/U1")
	r.Header.Set("Sec-Fetch-Site", "cross-site")
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, CrossSite, w.Header().Get(httpx.ReasonHeader))
	require.Empty(t, cross.address)

	require.Equal(t, 404, ask(inbox(nil), "bridge", "slack:T1/U1", body).Code, "a server without the setting")
}
