// Package people reads the Person records in the server's namespace and says who may act.
package people

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/errgroup"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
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
	// MaxPushedGroups is the most Groups, pushed or by hand, that a Person may be in.
	MaxPushedGroups = 200

	ConditionNameMismatch = "NameMismatch"
	ConditionConflict     = "Conflict"
)

// ReservedSources are the names that no pushed source may have: the reserved prefixes, oidc, which is the
// prefix of the groups of a token unless the server sets another, and kubeadm, whose cluster-admins group
// is a real cluster group (TestTheListsOfReservedSourcesAgree).
var ReservedSources = []string{"system", "kworkflow", "machine", "oidc", "kubeadm"}

// ReservedSourcesText is ReservedSources as a message lists them.
const ReservedSourcesText = "system, kworkflow, machine, oidc and kubeadm"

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

// GroupName is the object name of the Group with this source and externalID.
func GroupName(source, externalID string) string {
	return "g-" + ids.Short(source+"\x00"+externalID)
}

// pushedName is the group that a member of g has. A source has no colon, so the name
// says which source it comes from, whatever the displayName holds (TestAGroupNameSaysItsSource).
func pushedName(g *v1alpha1.Group) string { return g.Spec.SCIM.Source + ":" + g.Spec.SCIM.DisplayName }

// Answer is what a lookup found. The zero Answer says that no record matches.
type Answer struct {
	// Person is the record, when the person may act.
	Person *v1alpha1.Person
	// Refused says why the person may not act. It is for the log, not for the caller.
	Refused string
}

// ErrNotListed says that the records aren't listed yet, so a lookup has no answer.
var ErrNotListed = errors.New("the Person records are not listed yet")

// ErrOld says that the copy of the records may be too old to say who may act.
var ErrOld = errors.New("the copy of the Person records may be out of date")

// Broken says why p may not act, or "".
func Broken(p *v1alpha1.Person) string {
	switch {
	case p.Name != NameFor(string(p.Spec.User)):
		return fmt.Sprintf("the Person %s should be named %s (NameMismatch)", p.Name, NameFor(string(p.Spec.User)))
	case p.Spec.Suspended:
		return "the Person " + p.Name + " is suspended"
	case p.Spec.SCIM != nil && p.Spec.SCIM.Inactive != "":
		return fmt.Sprintf("the Person %s is inactive at its identity provider (%s)", p.Name, p.Spec.SCIM.Inactive)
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
	return only(records, func(p *v1alpha1.Person) bool { return string(p.Spec.User) == user }, "more than one Person has this user")
}

// byAccount answers for the person whose record lists account, from records, which may hold
// other people's.
func byAccount(account v1alpha1.Account, records []v1alpha1.Person) Answer {
	return only(records, func(p *v1alpha1.Person) bool { return slices.Contains(p.Spec.Accounts, account) }, "more than one Person lists this account (Conflict)")
}

// only answers for the one record that matches. When more than one does, it refuses with several.
func only(records []v1alpha1.Person, matches func(*v1alpha1.Person) bool, several string) Answer {
	var found *v1alpha1.Person
	for i := range records {
		if !matches(&records[i]) {
			continue
		}
		if found != nil {
			return Answer{Refused: several}
		}
		found = &records[i]
	}
	if found == nil {
		return Answer{}
	}
	if reason := Broken(found); reason != "" {
		return Answer{Refused: reason}
	}
	return Answer{Person: found}
}

// held is what p can be claimed by: its accounts, and its scim source and externalID as an account of
// the system scim:<source>. It returns a copy, because the cache shares the record.
func held(p *v1alpha1.Person) []v1alpha1.Account {
	accounts := slices.Clone(p.Spec.Accounts)
	if s := p.Spec.SCIM; s != nil {
		accounts = append(accounts, v1alpha1.Account{System: "scim:" + v1alpha1.AccountSystem(s.Source), ID: s.ExternalID})
	}
	return accounts
}

// claims counts the records that hold each account or scim identity.
func claims(records []v1alpha1.Person) map[v1alpha1.Account]int {
	n := map[v1alpha1.Account]int{}
	for i := range records {
		for _, account := range held(&records[i]) {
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
	for _, account := range held(p) {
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
	groups    atomic.Pointer[ctrlcache.Informer]
	// noGroups says that this process reads no Groups.
	noGroups bool
	changed  chan struct{}

	// confirmed is when the copy last matched the API server's records, or nil before Confirm runs.
	confirmed atomic.Pointer[time.Time]
	// maxAge is how long after that a lookup still answers.
	maxAge time.Duration
	// confirmEvery is the time between two reads of the API server's records.
	confirmEvery time.Duration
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

// The cache's indexes of the Groups that are named after their source and externalID: by member UID
// and by pushed name.
const (
	memberField     = "spec.scim.members"
	pushedNameField = "pushedName"
	usersField      = "spec.users"
)

// named says whether g may count. A pushed Group must have the name that its source and externalID give
// (TestAGroupNamedWrongCountsForNobody). One that is being deleted is in no index
// (TestAGroupBeingDeletedCountsForNobody).
func named(g *v1alpha1.Group) bool {
	return g.Spec.SCIM == nil || g.Name == GroupName(g.Spec.SCIM.Source, g.Spec.SCIM.ExternalID)
}

func accountKey(a v1alpha1.Account) string { return string(a.System) + "/" + a.ID }

// Option changes what Watch follows.
type Option func(*Index)

// WithoutGroups has Watch follow the Persons alone. Listed and Confirm then leave Groups out
// (TestWithoutGroupsTheIndexFollowsPersonsAlone). Don't call Groups on such an index.
func WithoutGroups() Option { return func(x *Index) { x.noGroups = true } }

// Watch starts following the Persons and the Groups in namespace. It returns before they are listed, and
// until then a lookup returns ErrNotListed. When the API server doesn't serve the kind, g
// fails with a message that says to apply the CRDs (TestWatchFailsWithoutTheCRD).
func Watch(ctx context.Context, g *errgroup.Group, cfg *rest.Config, namespace string, logger *slog.Logger, options ...Option) (*Index, error) {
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
	x := &Index{cache: c, namespace: namespace, logger: logger, changed: make(chan struct{}, 1),
		maxAge: 5 * time.Minute, confirmEvery: 30 * time.Second}
	for _, option := range options {
		option(x)
	}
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
				return fmt.Errorf("the API server doesn't serve Person and Group: apply the new CRDs, then start this process again: %w", err)
			}
			return nil
		}
	})
	return x, nil
}

// follow starts the informer. It discovers the kind first, for the reason
// gateway.informersListed gives.
func (x *Index) follow(ctx context.Context, mapper meta.RESTMapper) error {
	for _, kind := range x.kinds() {
		if _, err := mapper.RESTMapping(v1alpha1.GroupVersion.WithKind(kind).GroupKind(), v1alpha1.GroupVersion.Version); err != nil {
			return err
		}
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
	if x.noGroups {
		return nil
	}
	groups, err := x.cache.GetInformer(ctx, &v1alpha1.Group{}, ctrlcache.BlockUntilSynced(false))
	if err != nil {
		return err
	}
	// valid keeps a Group whose kind is the one asked for, whose name is right and that isn't being deleted.
	valid := func(pushed bool, key func(*v1alpha1.Group) []string) ctrlclient.IndexerFunc {
		return func(o ctrlclient.Object) []string {
			if g := o.(*v1alpha1.Group); (g.Spec.SCIM != nil) == pushed && named(g) && g.DeletionTimestamp == nil {
				return key(g)
			}
			return nil
		}
	}
	for field, index := range map[string]ctrlclient.IndexerFunc{
		memberField: valid(true, func(g *v1alpha1.Group) []string {
			members := make([]string, len(g.Spec.SCIM.Members))
			for i, m := range g.Spec.SCIM.Members {
				members[i] = string(m)
			}
			return members
		}),
		pushedNameField: valid(true, func(g *v1alpha1.Group) []string { return []string{pushedName(g)} }),
		usersField: valid(false, func(g *v1alpha1.Group) []string {
			users := make([]string, len(g.Spec.Users))
			for i, u := range g.Spec.Users {
				users[i] = string(u)
			}
			return users
		}),
	} {
		if err := x.cache.IndexField(ctx, &v1alpha1.Group{}, field, index); err != nil {
			return err
		}
	}
	x.groups.Store(&groups)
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

// Listed fails until the Persons and the Groups are listed, for the process's readiness.
func (x *Index) Listed(context.Context) error {
	informers := []*atomic.Pointer[ctrlcache.Informer]{&x.informer, &x.groups}
	for _, informer := range informers[:len(x.kinds())] {
		if i := informer.Load(); i == nil || !(*i).HasSynced() {
			return ErrNotListed
		}
	}
	return nil
}

// kinds are the kinds that x follows, Persons first.
func (x *Index) kinds() []string {
	if x.noGroups {
		return []string{"Person"}
	}
	return []string{"Person", "Group"}
}

// tooOld fails when nothing confirmed the copy for longer than maxAge.
func (x *Index) tooOld() error {
	if at := x.confirmed.Load(); at != nil && time.Since(*at) > x.maxAge {
		return fmt.Errorf("%w: it last matched the API server %s ago", ErrOld, time.Since(*at).Round(time.Second))
	}
	return nil
}

// Lookup answers for the person named user. It fails when the records aren't listed, and when
// the copy may be too old (TestASuspensionThatTheWatchMissesHoldsWithinTheLimit).
func (x *Index) Lookup(ctx context.Context, user string) (Answer, error) {
	records, err := x.records(ctx, ctrlclient.MatchingFields{userField: user})
	if err = cmp.Or(err, x.tooOld()); err != nil {
		return Answer{}, err
	}
	return byUser(user, records), nil
}

// Account answers for the person whose record lists account. It fails when Lookup does.
func (x *Index) Account(ctx context.Context, account v1alpha1.Account) (Answer, error) {
	records, err := x.records(ctx, ctrlclient.MatchingFields{accountField: accountKey(account)})
	if err = cmp.Or(err, x.tooOld()); err != nil {
		return Answer{}, err
	}
	return byAccount(account, records), nil
}

// Groups are the groups of p: its own, the name of each hand-made Group that lists p's user, and
// <source>:<displayName> of each pushed Group that lists p's UID and has p's scim source, sorted and with
// no name twice (TestGroupsComeSortedAndOnce, TestAHandMadeGroupGivesItsNameToAListedPerson). It fails when
// the copy may be too old, as Lookup does. refused says why p gets none, for the log. p is refused in more than
// MaxPushedGroups Groups (TestAPersonInTooManyGroupsIsRefused). A pushed name that two Groups have is left out
// (TestTwoGroupsWithOneNameStandForNobody).
func (x *Index) Groups(ctx context.Context, p *v1alpha1.Person) (groups []string, refused string, err error) {
	if err := cmp.Or(x.Listed(ctx), x.tooOld()); err != nil {
		return nil, "", err
	}
	if reason := Broken(p); reason != "" {
		return nil, reason, nil
	}
	for _, g := range p.Spec.Groups {
		groups = append(groups, string(g))
	}
	byHand, err := x.groupsBy(ctx, usersField, string(p.Spec.User))
	if err != nil {
		return nil, "", err
	}
	var member []v1alpha1.Group
	if p.Spec.SCIM != nil {
		if member, err = x.groupsBy(ctx, memberField, string(p.UID)); err != nil {
			return nil, "", err
		}
		member = slices.DeleteFunc(member, func(g v1alpha1.Group) bool { return g.Spec.SCIM.Source != p.Spec.SCIM.Source })
	}
	if len(member)+len(byHand) > MaxPushedGroups {
		return nil, fmt.Sprintf("the Person %s is in more than %d Groups", p.Name, MaxPushedGroups), nil
	}
	for i := range byHand {
		groups = append(groups, byHand[i].Name)
	}
	for i := range member {
		name := pushedName(&member[i])
		same, err := x.groupsBy(ctx, pushedNameField, name)
		if err != nil {
			return nil, "", err
		}
		if len(same) == 1 {
			groups = append(groups, name)
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(groups))), "", nil
}

// groupsBy lists the Groups of the cache whose index field has value.
func (x *Index) groupsBy(ctx context.Context, field, value string) ([]v1alpha1.Group, error) {
	var list v1alpha1.GroupList
	err := x.cache.List(ctx, &list, ctrlclient.MatchingFields{field: value}, ctrlclient.InNamespace(x.namespace), ctrlclient.UnsafeDisableDeepCopy)
	return list.Items, err
}

// Holds says whether a record lists an account in system of somebody who may act by it. The inbox
// acts for nobody whose account or user a second record has, or whose record lists two GitHub IDs,
// so such a record counts for nothing (TestOnlyAGitHubIDThatStandsForSomebodyCounts). It fails
// when the records aren't listed. It answers from a copy of any age, because it lets nobody act,
// and a wrong "no" would fail the runs that start meanwhile.
func (x *Index) Holds(ctx context.Context, system v1alpha1.AccountSystem) (bool, error) {
	records, err := x.records(ctx, ctrlclient.MatchingFields{systemField: string(system)})
	claimed := claims(records)
	for i := range records {
		accounts := slices.DeleteFunc(slices.Clone(records[i].Spec.Accounts), func(a v1alpha1.Account) bool { return a.System != system })
		if Broken(&records[i]) != "" || system == v1alpha1.AccountGitHub && len(accounts) > 1 {
			continue
		}
		user := string(records[i].Spec.User)
		named, err := x.records(ctx, ctrlclient.MatchingFields{userField: user})
		if err != nil {
			return false, err
		}
		if byUser(user, named).Person != nil && slices.ContainsFunc(accounts, func(a v1alpha1.Account) bool { return claimed[a] == 1 }) {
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

var confirmedAt, _ = metrics.Provider().Meter("kworkflow").Int64Gauge("kw_people_confirmed_timestamp_seconds",
	metric.WithDescription("When the server's copy of the Person records was last known to be complete."))

func (x *Index) confirm(at time.Time) {
	x.confirmed.Store(&at)
	confirmedAt.Record(context.Background(), at.Unix())
}

// Confirm compares the copy with the API server's records every confirmEvery, until ctx ends. The
// first list counts as a match. The watch itself can't tell how old the copy is, because it
// reports only failures, and not all of them. The copy may lack a change made during a comparison,
// so when it does, the list of the comparison before counts
// (TestRecordsThatKeepChangingDoNotStopTheAnswers).
func (x *Index) Confirm(ctx context.Context, live ctrlclient.Reader) {
	if !toolscache.WaitForCacheSync(ctx.Done(), func() bool { return x.Listed(ctx) == nil }) {
		return
	}
	x.confirm(time.Now())
	var before lists
	var beforeAt time.Time
	for {
		at := time.Now()
		now, copied, err := x.both(ctx, live)
		if err == nil {
			if err = missed(copied, now, now); err == nil {
				x.confirm(at)
			} else if before[0] != nil && missed(copied, before, now) == nil {
				x.confirm(beforeAt)
				err = nil
			}
			before, beforeAt = now, at
		}
		if err != nil && ctx.Err() == nil {
			x.logger.WarnContext(ctx, "the copy of the people isn't confirmed", "for", time.Since(*x.confirmed.Load()).Round(time.Second).String(), "refuses_after", x.maxAge.String(), "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(x.confirmEvery):
		}
	}
}

// lists are the metadata of the API server's Persons and then its Groups.
type lists [2]*metav1.PartialObjectMetadataList

// both reads the metadata of the API server's Persons and Groups, and then the versions of the copy.
func (x *Index) both(ctx context.Context, live ctrlclient.Reader) (lists, [2]map[types.UID]string, error) {
	inTime, cancel := context.WithTimeout(ctx, x.confirmEvery)
	defer cancel()
	var now lists
	var copied [2]map[types.UID]string
	kinds := x.kinds()
	for i, kind := range kinds {
		now[i] = &metav1.PartialObjectMetadataList{}
		now[i].SetGroupVersionKind(v1alpha1.GroupVersion.WithKind(kind + "List"))
		if err := live.List(inTime, now[i], ctrlclient.InNamespace(x.namespace)); err != nil {
			return lists{}, copied, err
		}
	}
	if err := x.Listed(ctx); err != nil {
		return lists{}, copied, err
	}
	var people v1alpha1.PersonList
	var groups v1alpha1.GroupList
	for i, list := range []ctrlclient.ObjectList{&people, &groups}[:len(kinds)] {
		if err := x.cache.List(ctx, list, ctrlclient.InNamespace(x.namespace), ctrlclient.UnsafeDisableDeepCopy); err != nil {
			return lists{}, copied, err
		}
		copied[i] = map[types.UID]string{}
	}
	for _, p := range people.Items {
		copied[0][p.UID] = p.ResourceVersion
	}
	for _, g := range groups.Items {
		copied[1][g.UID] = g.ResourceVersion
	}
	return now, copied, nil
}

// missed fails when a copy of the Persons or of the Groups lacks a change that the API server had made
// when it gave list. A record that now lacks too went later, so the copy may be right not to have it
// (TestAWatchThatIsStuckOnOneRecordStopsTheAnswers, TestAWatchThatIsStuckOnAGroupStopsTheAnswers).
func missed(copied [2]map[types.UID]string, list, now lists) error {
	for i := range copied {
		if list[i] == nil {
			continue
		}
		if err := missedOf(copied[i], list[i], now[i]); err != nil {
			return err
		}
	}
	return nil
}

func missedOf(copied map[types.UID]string, list, now *metav1.PartialObjectMetadataList) error {
	versions, there := maps.Clone(copied), map[types.UID]bool{}
	for i := range now.Items {
		there[now.Items[i].UID] = true
	}
	for i := range list.Items {
		p := &list.Items[i]
		version, ok := versions[p.UID]
		if (ok || there[p.UID]) && !atLeast(version, p.ResourceVersion) {
			return fmt.Errorf("it lacks the last change of %s", p.Name)
		}
		delete(versions, p.UID)
	}
	for _, version := range versions {
		if !atLeast(version, list.ResourceVersion) {
			return errors.New("it has a record that was deleted")
		}
	}
	return nil
}

// atLeast says whether the resource version a is b or newer.
func atLeast(a, b string) bool {
	order, err := resourceversion.CompareResourceVersion(a, b)
	return err == nil && order >= 0
}
