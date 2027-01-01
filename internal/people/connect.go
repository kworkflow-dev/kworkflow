package people

import (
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
)

var connected, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_people_connected_total",
	metric.WithDescription("Requests to connect a chat account to a Person, by how the person was found (address or link) and outcome."))

// CountConnect counts one request to connect an account. by is "address" or "link".
func CountConnect(ctx context.Context, by, outcome string) {
	connected.Add(ctx, 1, metric.WithAttributes(attribute.String("by", by), attribute.String("outcome", outcome)))
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("people.connect.by", by), attribute.String("people.connect.outcome", outcome))
}

// LowerASCII is s in lower case, and false when s has a character past ASCII, so that no letter folds to
// another, such as the Kelvin sign to k.
func LowerASCII(s string) (string, bool) {
	if strings.ContainsFunc(s, func(r rune) bool { return r >= 0x80 }) {
		return "", false
	}
	return strings.ToLower(s), true
}

// Pick chooses the record to add an account to from the live list. It returns nil and the outcome when no
// record fits.
type Pick func(all []v1alpha1.Person) (record *v1alpha1.Person, outcome string)

// Added is what AddAccount did. Other names the record that lists the account when Outcome is "taken", and Reason
// says what is wrong with the record when it is "refused".
type Added struct {
	Record                 *v1alpha1.Person
	Outcome, Other, Reason string
}

// AddAccount adds the account to the record that pick chooses, unless the record is Broken or another one lists
// the account. When somebody else writes the record meanwhile, it decides again from the list on
// (TestTwoAccountsRaceForOneRecord). Options such as ctrlclient.DryRunAll go to the patch, so that the same
// decision can be asked for without the write.
func AddAccount(ctx context.Context, kube ctrlclient.Client, namespace string, account v1alpha1.Account, pick Pick, opts ...ctrlclient.PatchOption) (Added, error) {
	for try := 1; ; try++ {
		added, err := addOnce(ctx, kube, namespace, account, pick, opts)
		if err == nil || try == 5 || !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			return added, err
		}
	}
}

func addOnce(ctx context.Context, kube ctrlclient.Client, namespace string, account v1alpha1.Account, pick Pick, opts []ctrlclient.PatchOption) (Added, error) {
	var l v1alpha1.PersonList
	if err := kube.List(ctx, &l, ctrlclient.InNamespace(namespace)); err != nil {
		return Added{}, err
	}
	all := l.Items
	record, outcome := pick(all)
	if record == nil {
		return Added{Outcome: outcome}, nil
	}
	if reason := Broken(record); reason != "" {
		return Added{Record: record, Outcome: "refused", Reason: reason}, nil
	}
	for i := range all {
		if other := &all[i]; other.UID != record.UID && slices.Contains(other.Spec.Accounts, account) {
			return Added{Record: record, Outcome: "taken", Other: other.Name}, nil
		}
	}
	if slices.Contains(record.Spec.Accounts, account) {
		return Added{Record: record, Outcome: "again"}, nil
	}
	if slices.ContainsFunc(record.Spec.Accounts, func(a v1alpha1.Account) bool { return a.System == account.System }) {
		return Added{Record: record, Outcome: "has_account"}, nil
	}
	saved := record.DeepCopy()
	saved.Spec.Accounts = append(saved.Spec.Accounts, account)
	if err := kube.Patch(ctx, saved, ctrlclient.MergeFromWithOptions(record, ctrlclient.MergeFromWithOptimisticLock{}), opts...); err != nil {
		return Added{}, err
	}
	return Added{Record: record, Outcome: "connected"}, nil
}
