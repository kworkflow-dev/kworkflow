package inbox

import (
	"context"
	"net/http"

	"go.opentelemetry.io/otel/metric"
	authorizationv1 "k8s.io/api/authorization/v1"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var chatReviews, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_inbox_chat_reviews_total",
	metric.WithDescription("SubjectAccessReviews the inbox sent to check which channels a chat bridge serves, by outcome."))

var errNoBridge = httpx.Error(http.StatusForbidden, "only a chat bridge's ServiceAccount may call this")

// ServiceAccount is the ServiceAccount that calls r, such as a chat bridge's. It refuses everyone else.
func (b *Inbox) ServiceAccount(r *http.Request) (Identity, error) {
	id, err := b.identify(r)
	if err == nil && !isServiceAccount(id.User) {
		return Identity{}, errNoBridge
	}
	return id, err
}

// MayReport says whether bridge may tell what happens in channel, such as slack/C1.
func (i *Impersonators) MayReport(ctx context.Context, bridge Identity, channel string) (bool, error) {
	return i.allowed(ctx, bridge, authorizationv1.ResourceAttributes{Verb: "create", Group: inboxGroup, Resource: "chatevents", Name: channel}, chatReviews)
}

// MayActFor says whether bridge may act for user.
func (i *Impersonators) MayActFor(ctx context.Context, bridge Identity, user string) (bool, error) {
	return i.mayImpersonate(ctx, bridge, user, nil)
}
