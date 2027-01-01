package scim

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

var connected, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_people_connected_total",
	metric.WithDescription("Requests to connect a chat account to a pushed person by address, by outcome."))

// Connect adds the chat account to the one pushed record that has address, and says whom it is. ok is false when
// it adds nothing, and the log says why without the address. A second call for the same account and record says
// the name again. When somebody else writes the record meanwhile, it decides again from the list on, up to five
// times (TestTwoAccountsRaceForOneRecord).
func (h *Handler) Connect(ctx context.Context, account v1alpha1.Account, address string) (name string, ok bool, err error) {
	for try := 1; ; try++ {
		var outcome string
		if name, outcome, err = h.connectOnce(ctx, account, address); err == nil || try == 5 || !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			if err != nil {
				outcome = "failed"
			}
			connected.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
			trace.SpanFromContext(ctx).SetAttributes(attribute.String("people.connect.outcome", outcome))
			return name, name != "", err
		}
	}
}

func (h *Handler) connectOnce(ctx context.Context, account v1alpha1.Account, address string) (name, outcome string, err error) {
	all, err := h.records(ctx)
	if err != nil {
		return "", "", err
	}
	// Both sides ASCII, so that no letter folds to another, such as the Kelvin sign to k (TestTheRuleOfAConnect).
	var found []*v1alpha1.Person
	for i := range all {
		if p := &all[i]; address != "" && h.mine(p) && ascii(address) && ascii(p.Spec.SCIM.Email) && strings.EqualFold(p.Spec.SCIM.Email, address) {
			found = append(found, p)
		}
	}
	no := func(outcome, reason string, about ...any) (string, string, error) {
		h.Logger.InfoContext(ctx, "slack account not connected by address", append([]any{"audit", true, "source", h.Source, "account", account.ID, "reason", reason}, about...)...)
		return "", outcome, nil
	}
	switch len(found) {
	case 0:
		return no("none", "no pushed record has the address")
	case 1:
	default:
		return no("several", "more than one pushed record has the address")
	}
	record := found[0]
	if reason := people.Broken(record); reason != "" {
		return no("refused", reason)
	}
	for i := range all {
		if other := &all[i]; other.UID != record.UID && slices.Contains(other.Spec.Accounts, account) {
			h.Logger.WarnContext(ctx, "slack account not connected by address: another record lists it", "audit", true, "source", h.Source, "account", account.ID, "record", record.Name, "other", other.Name)
			return "", "taken", nil
		}
	}
	name = cmp.Or(record.Spec.SCIM.DisplayName, strings.TrimSpace(record.Spec.SCIM.GivenName+" "+record.Spec.SCIM.FamilyName), record.Spec.SCIM.UserName, record.Name)
	if slices.Contains(record.Spec.Accounts, account) {
		return name, "again", nil
	}
	if slices.ContainsFunc(record.Spec.Accounts, func(a v1alpha1.Account) bool { return a.System == account.System }) {
		return no("has_account", "the record lists another account of this kind", "record", record.Name)
	}
	saved := record.DeepCopy()
	saved.Spec.Accounts = append(saved.Spec.Accounts, account)
	if err := h.Kube.Patch(ctx, saved, ctrlclient.MergeFromWithOptions(record, ctrlclient.MergeFromWithOptimisticLock{})); err != nil {
		return "", "", err
	}
	h.Logger.InfoContext(ctx, "slack account connected by address", "audit", true, "source", h.Source, "record", record.Name, "system", account.System, "account", account.ID)
	return name, "connected", nil
}

func ascii(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return r >= 0x80 })
}
