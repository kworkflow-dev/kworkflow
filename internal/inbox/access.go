package inbox

import (
	"context"
	"maps"
	"strings"
	"sync"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// Access says which of the served namespaces a person may read, by asking the API
// server's authorizer whether their user and groups may get Workflows there. A tenant is a
// namespace, so this hides one team's runs from another, as
// TestListRunsShowsOnlyReadableNamespaces shows.
type Access struct {
	Kube       ctrlclient.Client
	Namespaces []string

	mu     sync.Mutex
	cached map[string]access
}

type access struct {
	readable map[string]bool
	until    time.Time
}

// accessTTL is how long a removed RoleBinding still shows a namespace's runs. It counts from
// when the SubjectAccessReviews that read the binding finish. A review in flight during the
// removal adds its own time.
const accessTTL = time.Minute

// checkNamespace returns notFound when tenancy is on and id may not read ns.
func (b *Inbox) checkNamespace(ctx context.Context, id Identity, ns string, notFound error) error {
	if b.Access == nil {
		return nil
	}
	readable, err := b.Access.readable(ctx, id)
	if err != nil {
		b.Logger.ErrorContext(ctx, "check namespace access", "user", id.User, "error", err)
		return errUnavailable
	}
	if !readable[ns] {
		return notFound
	}
	return nil
}

func (a *Access) readable(ctx context.Context, id Identity) (map[string]bool, error) {
	key := id.User + "\x00" + strings.Join(id.Groups, "\x00")
	a.mu.Lock()
	if c, ok := a.cached[key]; ok && time.Now().Before(c.until) {
		a.mu.Unlock()
		return c.readable, nil
	}
	a.mu.Unlock()
	readable := map[string]bool{}
	for _, ns := range a.Namespaces {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   id.User,
			Groups: id.Groups,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: ns, Verb: "get", Group: "kworkflow.dev", Resource: "workflows",
			},
		}}
		if err := a.Kube.Create(ctx, review); err != nil {
			return nil, err
		}
		readable[ns] = review.Status.Allowed
	}
	a.mu.Lock()
	if a.cached == nil {
		a.cached = map[string]access{}
	}
	now := time.Now()
	maps.DeleteFunc(a.cached, func(_ string, c access) bool { return now.After(c.until) })
	a.cached[key] = access{readable: readable, until: now.Add(accessTTL)}
	a.mu.Unlock()
	return readable, nil
}
