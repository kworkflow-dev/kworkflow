package main

import (
	"flag"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

func TestTheServerAcceptsEachClientOfItsFlag(t *testing.T) {
	issuer, sign := testutil.OIDCIssuer(t)
	var f serverFlags
	flags := flag.NewFlagSet("server", flag.ContinueOnError)
	f.register(flags)
	require.NoError(t, flags.Parse([]string{"--oidc-issuer", issuer, "--oidc-client-id", "inbox, kw"}))
	accounts := map[string]string{"githubID": "github_id"}
	o, err := f.oidc(t.Context(), accounts, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.Equal(t, accounts, o.AccountClaims)
	b := &inbox.Inbox{OIDC: o, Logger: slog.New(slog.DiscardHandler)}
	for client, ok := range map[string]bool{"inbox": true, "kw": true, "other": false, "inbox, kw": false} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+sign(map[string]any{"aud": client, "email": "alice@example.com"}))
		_, err := b.Authorize(r, ir.Policy{Users: []string{"alice@example.com"}})
		require.Equal(t, ok, err == nil, "%s: %v", client, err)
	}
}
