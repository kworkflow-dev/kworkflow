package inbox

import (
	"context"
	"encoding/json"
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// connector adds a Slack account to the pushed person that an address names. *scim.Handler does.
type connector interface {
	Connect(ctx context.Context, account v1alpha1.Account, address string) (name string, ok bool, err error)
}

// maxConnect bounds the body of POST /v1/connect. An address is at most 320 characters.
const maxConnect = 1 << 10

// connect has a chat bridge connect an account that no record lists. By address, it answers {name}. With the
// link on and a handle in the body, it answers {url} when that adds nothing. Otherwise it answers 403 no_record.
// The bridge's grant on the accounts of the system is all it needs (TestABridgeConnectsAnAccountByAddress).
func (b *Inbox) connect() http.HandlerFunc { return b.connectRoute("connect", b.connectAccount) }

// connectLink takes a person's sign-in and a link, and connects their Slack account with connect: true.
func (b *Inbox) connectLink() http.HandlerFunc { return b.connectRoute("connect_link", b.linkRequest) }

func (b *Inbox) connectRoute(route string, serve func(http.ResponseWriter, *http.Request) error) http.HandlerFunc {
	requests.Add(context.Background(), 0, metric.WithAttributes(attribute.String("route", route), attribute.String("outcome", "unavailable")))
	return httpx.Handler(b.Logger, func(w http.ResponseWriter, r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		var err error = errCrossSite
		if crossOrigin.Check(r) == nil {
			err = serve(w, r)
		}
		outcome := outcomeOf(err)
		requests.Add(ctx, 1, metric.WithAttributes(attribute.String("route", route), attribute.String("outcome", outcome)))
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.outcome", outcome))
		return err
	})
}

func (b *Inbox) connectAccount(w http.ResponseWriter, r *http.Request) error {
	caller, err := b.ServiceAccount(r)
	if err != nil {
		return err
	}
	if b.Connector == nil && b.Links == nil {
		return httpx.Error(http.StatusNotFound, "this server doesn't connect accounts by address")
	}
	system, id, err := b.grantedAccount(r.Context(), caller, r.Header.Get(AccountHeader))
	if err != nil {
		return err
	}
	if system != string(v1alpha1.AccountSlack) {
		return httpx.Error(http.StatusBadRequest, "only a Slack account connects by address")
	}
	body, err := httpx.ReadBody(w, r, maxConnect, httpx.Error(http.StatusRequestEntityTooLarge, "the body is over 1 KiB"))
	if err != nil {
		return err
	}
	var in struct{ Address, Handle, Workspace string }
	if err := json.Unmarshal(body, &in); err != nil || in.Address == "" {
		return httpx.Error(http.StatusBadRequest, `the body must be {"address": "<the account's address>"}, and for a link also "handle" and "workspace"`)
	}
	account := v1alpha1.Account{System: v1alpha1.AccountSlack, ID: id}
	if b.Connector != nil {
		name, ok, err := b.Connector.Connect(r.Context(), account, in.Address)
		if err != nil {
			b.Logger.ErrorContext(r.Context(), "connect an account by address", "error", err)
			return errUnavailable
		}
		if ok {
			httpx.WriteJSON(w, http.StatusOK, map[string]string{"name": name})
			return nil
		}
	}
	// A bridge that sends no handle doesn't know links, and would take a {url} for a connect.
	if b.Links == nil || in.Handle == "" {
		return errNoRecord
	}
	return b.offerLink(w, r, account, in.Handle, in.Workspace, in.Address)
}
