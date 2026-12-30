package inbox

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/metric"
	authorizationv1 "k8s.io/api/authorization/v1"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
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

// MayActForAccounts says whether bridge may act for the people whose records list an account in
// system, such as slack.
func (i *Impersonators) MayActForAccounts(ctx context.Context, bridge Identity, system string) (bool, error) {
	return i.allowed(ctx, bridge, authorizationv1.ResourceAttributes{Verb: "impersonate", Group: inboxGroup, Resource: "chataccounts", Name: system}, impersonationReviews)
}

// AccountHeader names the chat account that a bridge acts for, as <system>:<id>, such as
// slack:T0123/U0456.
const AccountHeader = "Kworkflow-Account"

// maxAccount bounds an AccountHeader. A chat account is far shorter. A sign-in can be longer, and it never
// comes in the header.
const maxAccount = 300

// Where an Identity's name and groups come from.
const (
	SourceRecord = "record"
	SourceBridge = "bridge"
	SourceSignIn = "sign-in"
)

// Account is the person whose record lists the account id in system, and whether a record
// lists it. name is what the bridge calls them, or "". It refuses a person whose record
// refuses them, an account that two records list, a name that two records have and a
// record with two GitHub IDs (TestABridgeActsForTheRecordOfAnAccount). It refuses a name
// that isn't the record's user, so that nobody acts under two names
// (TestAPersonActsUnderOneName). It answers 503 while the records aren't listed
// (TestAnAccountBeforeThePeopleAreListed).
func (b *Inbox) Account(ctx context.Context, system, id, name string) (Identity, bool, error) {
	if slices.Contains([]string{engine.SystemGitHub, engine.GitHubIDAccount, engine.SystemKubernetes, string(v1alpha1.AccountOIDC)}, system) {
		return Identity{}, false, httpx.Error(http.StatusBadRequest, AccountHeader+" must name an account in a chat")
	}
	return b.personOf(ctx, system, id, name)
}

// personOf is the person whose record lists the account id in system, as Account describes. The
// account is a chat account that the caller may act for, or the sign-in of a verified ID token.
func (b *Inbox) personOf(ctx context.Context, system, id, name string) (Identity, bool, error) {
	if b.People == nil {
		return Identity{}, false, nil
	}
	answer, err := b.People.Account(ctx, v1alpha1.Account{System: v1alpha1.AccountSystem(system), ID: id})
	if err != nil {
		b.strangers.Do("people", func() { b.Logger.ErrorContext(ctx, "look up person", "error", err) })
		return Identity{}, false, errUnavailable
	}
	if answer.Refused != "" {
		b.Logger.InfoContext(ctx, "person refused", "audit", true, "system", system, "account", id, "reason", answer.Refused)
		return Identity{}, false, errRefused
	}
	p := answer.Person
	if p == nil {
		return Identity{}, false, nil
	}
	person := Identity{User: string(p.Spec.User), Accounts: map[string]string{}, source: SourceRecord}
	// The name is checked as a sign-in's is, which also refuses a name that two records have.
	if err := b.Admit(ctx, person.User); err != nil {
		return Identity{}, false, err
	}
	for _, g := range p.Spec.Groups {
		person.Groups = append(person.Groups, string(g))
	}
	for _, a := range p.Spec.Accounts {
		switch a.System {
		// Each of these names one person, so a run that any of them started knows the person from every
		// other (TestAStarterIsKnownByEveryAccountOfTheirRecord, TestAStarterOnTheWebIsKnownUnderALaterRecord).
		case v1alpha1.AccountSlack, v1alpha1.AccountOIDC:
			person.chats = append(person.chats, string(a.System)+":"+a.ID)
		case v1alpha1.AccountGitHub:
			// An identity holds one GitHub ID. With two, the one left out could have started a run
			// that this person then approves.
			if person.Accounts[engine.GitHubIDAccount] != "" {
				b.Logger.InfoContext(ctx, "person refused", "audit", true, "system", system, "account", id, "person", person.User, "reason", "the Person lists more than one github account")
				return Identity{}, false, errRefused
			}
			// A record holds the numeric ID, and engine.SystemGitHub is the key of a login.
			person.Accounts[engine.GitHubIDAccount] = a.ID
		}
	}
	// The account that the caller acts for is the one that a run of this person remembers, whichever the
	// record lists last (TestABridgeActsForTheRecordOfAnAccount).
	person.Accounts[system] = id
	person.chats = append(person.chats, system+":"+id)
	if name != "" && name != person.User {
		b.Logger.InfoContext(ctx, "person refused", "audit", true, "system", system, "account", id, "person", person.User, "bridge_name", name,
			"reason", "the bridge's name for the account isn't the user of the Person that lists it")
		return Identity{}, false, errNamesDiffer
	}
	return person, true, nil
}

// byAccount is the person of the account that header names, when caller may act for the
// accounts of its system and a record lists it. name is what caller calls them.
func (b *Inbox) byAccount(ctx context.Context, caller Identity, header, name string) (Identity, bool, error) {
	system, id, ok := strings.Cut(header, ":")
	if !ok || system == "" || id == "" || len(header) > maxAccount {
		return Identity{}, false, httpx.Error(http.StatusBadRequest, AccountHeader+" must be <system>:<id>")
	}
	if b.Impersonation == nil {
		return Identity{}, false, httpx.Error(http.StatusForbidden, "impersonation is not allowed")
	}
	allowed, err := b.Impersonation.MayActForAccounts(ctx, caller, system)
	if err != nil {
		b.Logger.ErrorContext(ctx, "check impersonation", "user", caller.User, "system", system, "error", err)
		return Identity{}, false, errUnavailable
	}
	if !allowed {
		return Identity{}, false, httpx.Error(http.StatusForbidden, "not allowed to act for the accounts of this chat")
	}
	return b.Account(ctx, system, id, name)
}

// MayActFor says whether bridge may act for user.
func (i *Impersonators) MayActFor(ctx context.Context, bridge Identity, user string) (bool, error) {
	return i.mayImpersonate(ctx, bridge, user, nil)
}
