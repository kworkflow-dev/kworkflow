// Package people reads the Person records in the server's namespace and says who may act.
package people

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

const (
	// MaxGroups is the most groups a Person may list.
	MaxGroups = 32

	ConditionNameMismatch = "NameMismatch"
	ConditionConflict     = "Conflict"
)

var reservedPrefixes = []string{"system:", "kworkflow:", "machine:"}

// Reserved says whether name starts with a prefix that no person or group may use.
func Reserved(name string) bool {
	return slices.ContainsFunc(reservedPrefixes, func(prefix string) bool { return strings.HasPrefix(name, prefix) })
}

// NameFor is the object name of the Person whose spec.user is user.
func NameFor(user string) string {
	if len(validation.IsDNS1123Subdomain(user)) == 0 {
		return user
	}
	return "u-" + ids.Short(user)
}

// Answer is what a lookup found. The zero Answer says that no record matches.
type Answer struct {
	// Person is the record, when the person may act.
	Person *v1alpha1.Person
	// Refused says why the person may not act. It is for the log, not for the caller.
	Refused string
}

// ErrNotListed says that the records aren't listed yet, so a lookup has no answer.
var ErrNotListed = errors.New("the Person records are not listed yet")

// broken says why p may not act, or "".
func broken(p *v1alpha1.Person) string {
	switch {
	case p.Name != NameFor(string(p.Spec.User)):
		return fmt.Sprintf("the Person %s should be named %s (NameMismatch)", p.Name, NameFor(string(p.Spec.User)))
	case p.Spec.Suspended:
		return "the Person " + p.Name + " is suspended"
	case len(p.Spec.Groups) > MaxGroups:
		return fmt.Sprintf("the Person %s lists more than %d groups", p.Name, MaxGroups)
	case slices.ContainsFunc(p.Spec.Groups, func(g v1alpha1.PrincipalName) bool { return g == "" || Reserved(string(g)) }):
		return "the Person " + p.Name + " lists an empty or reserved group"
	case slices.ContainsFunc(p.Spec.Accounts, func(a v1alpha1.Account) bool {
		return a.System != v1alpha1.AccountSlack && a.System != v1alpha1.AccountGitHub
	}):
		return "the Person " + p.Name + " lists an account in an unknown system"
	}
	return ""
}

// one answers for the records that match a lookup.
func one(matches []*v1alpha1.Person, several string) Answer {
	switch {
	case len(matches) == 0:
		return Answer{}
	case len(matches) > 1:
		return Answer{Refused: several}
	}
	if reason := broken(matches[0]); reason != "" {
		return Answer{Refused: reason}
	}
	return Answer{Person: matches[0]}
}

func byUser(user string, records []v1alpha1.Person) Answer {
	if Reserved(user) {
		return Answer{Refused: "the name is reserved"}
	}
	var matches []*v1alpha1.Person
	for i := range records {
		if string(records[i].Spec.User) == user {
			matches = append(matches, &records[i])
		}
	}
	return one(matches, "more than one Person has this user")
}

// claims counts the records that list each account.
func claims(records []v1alpha1.Person) map[v1alpha1.Account]int {
	n := map[v1alpha1.Account]int{}
	for i := range records {
		for _, account := range records[i].Spec.Accounts {
			n[account]++
		}
	}
	return n
}

func byAccount(account v1alpha1.Account, records []v1alpha1.Person) Answer {
	var matches []*v1alpha1.Person
	for i := range records {
		if slices.Contains(records[i].Spec.Accounts, account) {
			matches = append(matches, &records[i])
		}
	}
	return one(matches, "more than one Person lists this account (Conflict)")
}

// condition is True with reason and message, or False when there is no message.
func condition(kind string, generation int64, reason, message string) metav1.Condition {
	c := metav1.Condition{Type: kind, Status: metav1.ConditionFalse, Reason: "AsExpected", ObservedGeneration: generation}
	if message != "" {
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, reason, message
	}
	return c
}

// conditions are the conditions that p should have, given how many records list each account.
func conditions(p *v1alpha1.Person, claimed map[v1alpha1.Account]int) []metav1.Condition {
	mismatch, conflict := "", ""
	if want := NameFor(string(p.Spec.User)); p.Name != want {
		mismatch = "The server refuses this record's user. The record must be named " + want
	}
	for _, account := range p.Spec.Accounts {
		if claimed[account] > 1 {
			conflict = fmt.Sprintf("Another Person lists the %s account %s, so it stands for nobody", account.System, account.ID)
			break
		}
	}
	return []metav1.Condition{
		condition(ConditionNameMismatch, p.Generation, "NameMismatch", mismatch),
		condition(ConditionConflict, p.Generation, "AccountListedTwice", conflict),
	}
}

// Index is the server's copy of the Person records in one namespace.
type Index struct {
	cache     ctrlcache.Cache
	namespace string
	status    ctrlclient.SubResourceWriter
	logger    *slog.Logger
	informer  atomic.Pointer[ctrlcache.Informer]
	changed   chan struct{}
}

// discoveryTimeout bounds each discovery request, as in gateway.WatchTriggers.
const discoveryTimeout = 32 * time.Second

// statusRetry is how long the Index waits after it failed to write a condition.
const statusRetry = 10 * time.Second

// Watch starts following the Persons in namespace and writing their conditions through
// status. It returns before they are listed, and until then a lookup returns ErrNotListed.
// When the API server doesn't serve the kind, g fails with a message that says to apply the
// CRDs (TestWatchFailsWithoutTheCRD).
func Watch(ctx context.Context, g *errgroup.Group, cfg *rest.Config, namespace string, status ctrlclient.SubResourceWriter, logger *slog.Logger) (*Index, error) {
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	discoveryCfg := rest.CopyConfig(cfg)
	discoveryCfg.Timeout = discoveryTimeout
	discoveryClient, err := rest.HTTPClientFor(discoveryCfg)
	if err != nil {
		return nil, err
	}
	mapper, err := apiutil.NewDynamicRESTMapper(discoveryCfg, discoveryClient)
	if err != nil {
		return nil, err
	}
	c, err := ctrlcache.New(cfg, ctrlcache.Options{Scheme: v1alpha1.Scheme, HTTPClient: httpClient, Mapper: mapper,
		DefaultNamespaces: map[string]ctrlcache.Config{namespace: {}}})
	if err != nil {
		return nil, err
	}
	x := &Index{cache: c, namespace: namespace, status: status, logger: logger, changed: make(chan struct{}, 1)}
	g.Go(func() error { return c.Start(ctx) })
	// Not in g, because discovery ignores ctx and ends only at discoveryTimeout.
	followed := make(chan error, 1)
	go func() {
		for {
			err := x.follow(ctx, mapper)
			if err == nil || meta.IsNoMatchError(err) {
				followed <- err
				return
			}
			logger.ErrorContext(ctx, "watch people", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	g.Go(func() error {
		select {
		case <-ctx.Done():
			return nil
		case err := <-followed:
			if err != nil {
				return fmt.Errorf("the API server doesn't serve Person: apply the new CRDs, then start the server again: %w", err)
			}
		}
		x.writeConditions(ctx)
		return nil
	})
	return x, nil
}

// follow starts the informer. It discovers the kind first, for the reason
// gateway.informersListed gives.
func (x *Index) follow(ctx context.Context, mapper meta.RESTMapper) error {
	gvk := v1alpha1.GroupVersion.WithKind("Person")
	if _, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version); err != nil {
		return err
	}
	informer, err := x.cache.GetInformer(ctx, &v1alpha1.Person{}, ctrlcache.BlockUntilSynced(false))
	if err != nil {
		return err
	}
	if _, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { x.poke() }, UpdateFunc: func(_, _ any) { x.poke() }, DeleteFunc: func(any) { x.poke() },
	}); err != nil {
		return err
	}
	x.informer.Store(&informer)
	return nil
}

// poke asks writeConditions for another pass.
func (x *Index) poke() {
	select {
	case x.changed <- struct{}{}:
	default:
	}
}

func (x *Index) records(ctx context.Context) ([]v1alpha1.Person, error) {
	informer := x.informer.Load()
	if informer == nil || !(*informer).HasSynced() {
		return nil, ErrNotListed
	}
	var list v1alpha1.PersonList
	// The records are only read, and a lookup runs on every request.
	err := x.cache.List(ctx, &list, ctrlclient.InNamespace(x.namespace), ctrlclient.UnsafeDisableDeepCopy)
	return list.Items, err
}

// Listed fails until the records are listed, for the server's readiness.
func (x *Index) Listed(ctx context.Context) error {
	_, err := x.records(ctx)
	return err
}

// Lookup answers for the person named user. It fails when the records aren't listed.
// shortcut: it scans every record, index them by user when an install has tens of thousands.
func (x *Index) Lookup(ctx context.Context, user string) (Answer, error) {
	records, err := x.records(ctx)
	if err != nil {
		return Answer{}, err
	}
	return byUser(user, records), nil
}

// Account answers for the person who has the account id in system.
func (x *Index) Account(ctx context.Context, system v1alpha1.AccountSystem, id string) (Answer, error) {
	records, err := x.records(ctx)
	if err != nil {
		return Answer{}, err
	}
	return byAccount(v1alpha1.Account{System: system, ID: id}, records), nil
}

// writeConditions brings the conditions of every record up to date after each change, until
// ctx ends.
func (x *Index) writeConditions(ctx context.Context) {
	if !toolscache.WaitForCacheSync(ctx.Done(), (*x.informer.Load()).HasSynced) {
		return
	}
	x.poke()
	for {
		select {
		case <-ctx.Done():
			return
		case <-x.changed:
		}
		records, err := x.records(ctx)
		claimed := claims(records)
		for i := range records {
			p := records[i].DeepCopy()
			changed := false
			for _, condition := range conditions(p, claimed) {
				changed = meta.SetStatusCondition(&p.Status.Conditions, condition) || changed
			}
			if changed {
				err = errors.Join(err, x.status.Update(ctx, p))
			}
		}
		if err != nil && ctx.Err() == nil {
			x.logger.ErrorContext(ctx, "write the conditions of people", "error", err)
			time.AfterFunc(statusRetry, x.poke)
		}
	}
}
