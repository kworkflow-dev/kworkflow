package scim

import (
	"cmp"
	"context"
	"strings"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// Connect adds the chat account to the one pushed record that has address, and says whom it is. ok is false when
// it adds nothing, and the log says why without the address. A second call for the same account and record says
// the name again.
func (h *Handler) Connect(ctx context.Context, account v1alpha1.Account, address string) (name string, ok bool, err error) {
	added, err := people.AddAccount(ctx, h.Kube, h.Namespace, account, func(all []v1alpha1.Person) (*v1alpha1.Person, string) {
		return h.byAddress(ctx, account, all, address)
	})
	outcome := added.Outcome
	if err != nil {
		outcome = "failed"
	}
	if record := added.Record; record != nil {
		name = cmp.Or(record.Spec.SCIM.DisplayName, strings.TrimSpace(record.Spec.SCIM.GivenName+" "+record.Spec.SCIM.FamilyName), record.Spec.SCIM.UserName, record.Name)
		switch added.Outcome {
		case "refused":
			h.Logger.InfoContext(ctx, "slack account not connected by address", "audit", true, "source", h.Source, "account", account.ID, "reason", added.Reason)
			name = ""
		case "taken":
			h.Logger.WarnContext(ctx, "slack account not connected by address: another record lists it", "audit", true, "source", h.Source, "account", account.ID, "record", record.Name, "other", added.Other)
			name = ""
		case "has_account":
			h.Logger.InfoContext(ctx, "slack account not connected by address", "audit", true, "source", h.Source, "account", account.ID, "reason", "the record lists another account of this kind", "record", record.Name)
			name = ""
		case "connected":
			h.Logger.InfoContext(ctx, "slack account connected by address", "audit", true, "source", h.Source, "record", record.Name, "system", account.System, "account", account.ID)
		}
	}
	people.CountConnect(ctx, "address", outcome)
	return name, name != "", err
}

// byAddress chooses the one pushed record that has address.
func (h *Handler) byAddress(ctx context.Context, account v1alpha1.Account, all []v1alpha1.Person, address string) (*v1alpha1.Person, string) {
	// Both sides ASCII, so that no letter folds to another, such as the Kelvin sign to k (TestTheRuleOfAConnect).
	var found []*v1alpha1.Person
	for i := range all {
		if p := &all[i]; address != "" && h.mine(p) && sameAddress(p.Spec.SCIM.Email, address) {
			found = append(found, p)
		}
	}
	no := func(outcome, reason string) (*v1alpha1.Person, string) {
		h.Logger.InfoContext(ctx, "slack account not connected by address", "audit", true, "source", h.Source, "account", account.ID, "reason", reason)
		return nil, outcome
	}
	switch len(found) {
	case 0:
		return no("none", "no pushed record has the address")
	case 1:
	default:
		return no("several", "more than one pushed record has the address")
	}
	return found[0], ""
}

func sameAddress(a, b string) bool {
	a, okA := people.LowerASCII(a)
	b, okB := people.LowerASCII(b)
	return okA && okB && a == b
}
