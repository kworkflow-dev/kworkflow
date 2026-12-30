package inbox

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestOnlyAServiceAccountIsAChatBridge(t *testing.T) {
	const bridge = "system:serviceaccount:kw:slack"
	b := &Inbox{Tokens: Tokens{"alice": {User: "alice"}, "bridge": {User: bridge}}, Logger: slog.New(slog.DiscardHandler)}
	for token, want := range map[string]error{"alice": errNoBridge, "": errUnauthenticated, "bridge": nil} {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		id, err := b.ServiceAccount(r)
		require.Equal(t, want, err, token)
		if want == nil {
			require.Equal(t, bridge, id.User)
		}
	}
}

// TestWhatABridgeMayDoIsAGrant has an API server that grants one name of each resource.
func TestWhatABridgeMayDoIsAGrant(t *testing.T) {
	granted := map[authorizationv1.ResourceAttributes]bool{
		{Verb: "create", Group: "inbox.kworkflow.dev", Resource: "chatevents", Name: "slack/C1"}:     true,
		{Verb: "impersonate", Group: "inbox.kworkflow.dev", Resource: "people", Name: "alice"}:       true,
		{Verb: "impersonate", Group: "inbox.kworkflow.dev", Resource: "chataccounts", Name: "slack"}: true,
	}
	i := &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			review := obj.(*authorizationv1.SubjectAccessReview)
			review.Status.Allowed = review.Spec.User == "bridge" && granted[*review.Spec.ResourceAttributes]
			return nil
		},
	}).Build()}
	for _, c := range []struct {
		may  func(context.Context, Identity, string) (bool, error)
		who  string
		name string
		want bool
	}{
		{i.MayReport, "bridge", "slack/C1", true},
		{i.MayReport, "bridge", "slack/C2", false},
		{i.MayReport, "other", "slack/C1", false},
		{i.mayImpersonate, "bridge", "alice", true},
		{i.mayImpersonate, "bridge", "bob", false},
		{i.MayActForAccounts, "bridge", "slack", true},
		{i.MayActForAccounts, "bridge", "alice", false},
	} {
		ok, err := c.may(t.Context(), Identity{User: c.who}, c.name)
		require.NoError(t, err)
		require.Equal(t, c.want, ok, "%s %s", c.who, c.name)
	}
}
