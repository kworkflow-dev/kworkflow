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

// connect has a chat bridge connect an account that no record lists to the pushed person with an address, and
// answers {name}, or 403 no_record when it adds nothing. The bridge's grant on the accounts of the system is all
// it needs (TestABridgeConnectsAnAccountByAddress).
func (b *Inbox) connect() http.HandlerFunc {
	requests.Add(context.Background(), 0, metric.WithAttributes(attribute.String("route", "connect"), attribute.String("outcome", "unavailable")))
	return httpx.Handler(b.Logger, func(w http.ResponseWriter, r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		var err error = errCrossSite
		if crossOrigin.Check(r) == nil {
			err = b.connectAccount(w, r)
		}
		outcome := outcomeOf(err)
		requests.Add(ctx, 1, metric.WithAttributes(attribute.String("route", "connect"), attribute.String("outcome", outcome)))
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.outcome", outcome))
		return err
	})
}

func (b *Inbox) connectAccount(w http.ResponseWriter, r *http.Request) error {
	caller, err := b.ServiceAccount(r)
	if err != nil {
		return err
	}
	if b.Connector == nil {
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
	var in struct{ Address string }
	if err := json.Unmarshal(body, &in); err != nil || in.Address == "" {
		return httpx.Error(http.StatusBadRequest, `the body must be {"address": "<the account's address>"}`)
	}
	name, ok, err := b.Connector.Connect(r.Context(), v1alpha1.Account{System: v1alpha1.AccountSlack, ID: id}, in.Address)
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "connect an account by address", "error", err)
		return errUnavailable
	}
	if !ok {
		return errNoRecord
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"name": name})
	return nil
}
