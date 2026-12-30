// Package people reads the Person records in the server's namespace and says who may act.
package people

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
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
	// A record from before the CRD refused it keeps such a group through later updates.
	case slices.ContainsFunc(p.Spec.Groups, func(g v1alpha1.PrincipalName) bool { return Reserved(string(g)) }):
		return "the Person " + p.Name + " lists a reserved group"
	}
	return ""
}

// byUser answers for user from records, which may hold other people's.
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
	switch {
	case len(matches) == 0:
		return Answer{}
	case len(matches) > 1:
		return Answer{Refused: "more than one Person has this user"}
	}
	if reason := broken(matches[0]); reason != "" {
		return Answer{Refused: reason}
	}
	return Answer{Person: matches[0]}
}

// byAccount answers for the person whose record lists account, from records, which may hold
// other people's.
func byAccount(account v1alpha1.Account, records []v1alpha1.Person) Answer {
	var found *v1alpha1.Person
	for i := range records {
		if !slices.Contains(records[i].Spec.Accounts, account) {
			continue
		}
		if found != nil {
			return Answer{Refused: "more than one Person lists this account (Conflict)"}
		}
		found = &records[i]
	}
	if found == nil {
		return Answer{}
	}
	if reason := broken(found); reason != "" {
		return Answer{Refused: reason}
	}
	return Answer{Person: found}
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

// Index is one process's copy of the Person records in one namespace.
type Index struct {
	cache     ctrlcache.Cache
	namespace string
	logger    *slog.Logger
	informer  atomic.Pointer[ctrlcache.Informer]
	changed   chan struct{}
}

// discoveryTimeout bounds each discovery request, as in gateway.WatchTriggers.
const discoveryTimeout = 32 * time.Second

// retryAfter is how long Follow waits after its do failed.
var retryAfter = 10 * time.Second

// The cache's indexes of the records: by spec.user, by each account, and by each account's system.
const (
	userField    = "spec.user"
	accountField = "spec.accounts"
	systemField  = "spec.accounts.system"
)

func accountKey(a v1alpha1.Account) string { return string(a.System) + "/" + a.ID }

// Watch starts following the Persons in namespace. It returns before they are listed, and
// until then a lookup returns ErrNotListed. When the API server doesn't serve the kind, g
// fails with a message that says to apply the CRDs (TestWatchFailsWithoutTheCRD).
func Watch(ctx context.Context, g *errgroup.Group, cfg *rest.Config, namespace string, logger *slog.Logger) (*Index, error) {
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
		DefaultNamespaces: map[string]ctrlcache.Config{namespace: {}}, DefaultWatchErrorHandler: metrics.WatchErrors("people")})
	if err != nil {
		return nil, err
	}
	x := &Index{cache: c, namespace: namespace, logger: logger, changed: make(chan struct{}, 1)}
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
				return fmt.Errorf("the API server doesn't serve Person: apply the new CRDs, then start this process again: %w", err)
			}
			return nil
		}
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
	if err := x.cache.IndexField(ctx, &v1alpha1.Person{}, userField, func(o ctrlclient.Object) []string {
		return []string{string(o.(*v1alpha1.Person).Spec.User)}
	}); err != nil {
		return err
	}
	accounts := func(key func(v1alpha1.Account) string) ctrlclient.IndexerFunc {
		return func(o ctrlclient.Object) []string {
			var keys []string
			for _, a := range o.(*v1alpha1.Person).Spec.Accounts {
				keys = append(keys, key(a))
			}
			return keys
		}
	}
	if err := x.cache.IndexField(ctx, &v1alpha1.Person{}, accountField, accounts(accountKey)); err != nil {
		return err
	}
	if err := x.cache.IndexField(ctx, &v1alpha1.Person{}, systemField, accounts(func(a v1alpha1.Account) string { return string(a.System) })); err != nil {
		return err
	}
	x.informer.Store(&informer)
	return nil
}

// poke has Follow call its do again.
func (x *Index) poke() {
	select {
	case x.changed <- struct{}{}:
	default:
	}
}

// records lists the records that match, or all of them.
func (x *Index) records(ctx context.Context, match ...ctrlclient.ListOption) ([]v1alpha1.Person, error) {
	if err := x.Listed(ctx); err != nil {
		return nil, err
	}
	var list v1alpha1.PersonList
	// The records are only read, and a lookup runs on every request.
	err := x.cache.List(ctx, &list, append(match, ctrlclient.InNamespace(x.namespace), ctrlclient.UnsafeDisableDeepCopy)...)
	return list.Items, err
}

// Listed fails until the records are listed, for the process's readiness.
func (x *Index) Listed(context.Context) error {
	if informer := x.informer.Load(); informer == nil || !(*informer).HasSynced() {
		return ErrNotListed
	}
	return nil
}

// Lookup answers for the person named user. It fails when the records aren't listed.
func (x *Index) Lookup(ctx context.Context, user string) (Answer, error) {
	records, err := x.records(ctx, ctrlclient.MatchingFields{userField: user})
	if err != nil {
		return Answer{}, err
	}
	return byUser(user, records), nil
}

// Account answers for the person whose record lists account. It fails when the records aren't
// listed.
func (x *Index) Account(ctx context.Context, account v1alpha1.Account) (Answer, error) {
	records, err := x.records(ctx, ctrlclient.MatchingFields{accountField: accountKey(account)})
	if err != nil {
		return Answer{}, err
	}
	return byAccount(account, records), nil
}

// Holds says whether a record lists an account in system of somebody who may act by it. The inbox
// acts for nobody whose account or user a second record has, or whose record lists two GitHub IDs,
// so such a record counts for nothing (TestOnlyAGitHubIDThatStandsForSomebodyCounts). It fails
// when the records aren't listed.
func (x *Index) Holds(ctx context.Context, system v1alpha1.AccountSystem) (bool, error) {
	records, err := x.records(ctx, ctrlclient.MatchingFields{systemField: string(system)})
	for i := range records {
		accounts := slices.DeleteFunc(slices.Clone(records[i].Spec.Accounts), func(a v1alpha1.Account) bool { return a.System != system })
		if broken(&records[i]) != "" || system == v1alpha1.AccountGitHub && len(accounts) > 1 {
			continue
		}
		user := string(records[i].Spec.User)
		named, err := x.records(ctx, ctrlclient.MatchingFields{userField: user})
		if err != nil {
			return false, err
		}
		if byUser(user, named).Person != nil && slices.ContainsFunc(accounts, func(a v1alpha1.Account) bool { return byAccount(a, records).Person != nil }) {
			return true, nil
		}
	}
	return false, err
}

// Follow calls do once the records are listed, and again after they change or after do failed,
// until ctx ends. Changes during a call share the next one. An Index has one Follow,
// WriteConditions included.
func (x *Index) Follow(ctx context.Context, do func() error) {
	if !toolscache.WaitForCacheSync(ctx.Done(), func() bool { return x.Listed(ctx) == nil }) {
		return
	}
	x.poke()
	for {
		select {
		case <-ctx.Done():
			return
		case <-x.changed:
			if do() != nil {
				time.AfterFunc(retryAfter, x.poke)
			}
		}
	}
}

// WriteConditions brings the conditions of every record up to date through status after each
// change, until ctx ends.
func (x *Index) WriteConditions(ctx context.Context, status ctrlclient.SubResourceWriter) {
	x.Follow(ctx, func() error {
		records, err := x.records(ctx)
		claimed := claims(records)
		failed := 0
		for i := range records {
			// The cache's record is shared, so only a copy changes.
			next := v1alpha1.PersonStatus{Conditions: slices.Clone(records[i].Status.Conditions)}
			changed := false
			for _, condition := range conditions(&records[i], claimed) {
				changed = meta.SetStatusCondition(&next.Conditions, condition) || changed
			}
			if !changed {
				continue
			}
			p := records[i].DeepCopy()
			p.Status = next
			// A conflict means a newer record, which the watch brings with another pass
			// (TestAWriteThatLosesToAnotherServerIsNoError).
			if werr := status.Update(ctx, p); werr != nil && !apierrors.IsConflict(werr) {
				failed++
				err = cmp.Or(err, werr)
			}
		}
		if err != nil && ctx.Err() == nil {
			x.logger.ErrorContext(ctx, "write the conditions of people", "records", failed, "error", err)
		}
		return err
	})
}
