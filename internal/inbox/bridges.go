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

// maxAccount bounds an AccountHeader. A chat account is far shorter. A sign-in can be longer, and the header
// may not name one (TestARefusedSignInDoesNotFallBackToItsName).
const maxAccount = 300

// Where an Identity's name and groups come from.
const (
	SourceRecord = "record"
	SourceReader = "reader"
	SourceSignIn = "sign-in"
)

// Account is the person whose record lists the account id in system, and whether a record
// lists it. It refuses a person whose record refuses them, an account that two records list, a
// name that two records have and a record with two GitHub IDs
// (TestABridgeActsForTheRecordOfAnAccount). It answers 503 while the records aren't listed
// (TestAnAccountBeforeThePeopleAreListed).
func (b *Inbox) Account(ctx context.Context, system, id string) (Identity, bool, error) {
	if slices.Contains([]string{engine.SystemGitHub, engine.GitHubIDAccount, engine.SystemKubernetes, string(v1alpha1.AccountOIDC)}, system) {
		return Identity{}, false, httpx.Error(http.StatusBadRequest, AccountHeader+" must name an account in a chat")
	}
	return b.personOf(ctx, system, id)
}

// personOf is the person whose record lists the account id in system, as Account describes. The
// account is a chat account that the caller may act for, or the sign-in of a verified ID token.
func (b *Inbox) personOf(ctx context.Context, system, id string) (Identity, bool, error) {
	if b.People == nil {
		return Identity{}, false, nil
	}
	answer, err := b.People.Account(ctx, v1alpha1.Account{System: v1alpha1.AccountSystem(system), ID: id})
	p, err := b.answered(ctx, answer, err, "system", system, "account", id)
	if p == nil {
		return Identity{}, false, err
	}
	// The name is checked as a sign-in's is, which also refuses a name that two records have.
	if err := b.Admit(ctx, string(p.Spec.User)); err != nil {
		return Identity{}, false, err
	}
	person, err := b.identityOf(ctx, p)
	if err != nil {
		return Identity{}, false, err
	}
	// Of the record's chat accounts and sign-ins, Accounts names the one of this call
	// (TestABridgeActsForTheRecordOfAnAccount).
	person.Accounts[system] = id
	return person, true, nil
}

// identityOf is the person of the record p, with its groups and accounts.
func (b *Inbox) identityOf(ctx context.Context, p *v1alpha1.Person) (Identity, error) {
	person := Identity{User: string(p.Spec.User), Accounts: map[string]string{}, source: SourceRecord}
	groups, refused, err := b.People.Groups(ctx, p)
	if err != nil {
		b.strangers.Do("people", func() { b.Logger.ErrorContext(ctx, "look up the groups of a person", "error", err) })
		return Identity{}, errUnavailable
	}
	if refused != "" {
		b.Logger.InfoContext(ctx, "person refused", "audit", true, "person", person.User, "reason", refused)
		return Identity{}, errRefused
	}
	person.Groups = groups
	for _, a := range p.Spec.Accounts {
		if a.System != v1alpha1.AccountGitHub {
			// Each account names one person, so a run that any of them started knows the person from every other,
			// also in a system that is new here (TestAStarterIsKnownByEveryAccountOfTheirRecord,
			// TestAStarterOnTheWebIsKnownUnderALaterRecord).
			person.chats = append(person.chats, string(a.System)+":"+a.ID)
			continue
		}
		// An identity holds one GitHub ID. With two, the one left out could have started a run
		// that this person then approves.
		if person.Accounts[engine.GitHubIDAccount] != "" {
			b.Logger.InfoContext(ctx, "person refused", "audit", true, "person", person.User, "reason", "the Person lists more than one github account")
			return Identity{}, errRefused
		}
		// A record holds the numeric ID, and engine.SystemGitHub is the key of a login.
		person.Accounts[engine.GitHubIDAccount] = a.ID
	}
	return person, nil
}

// byAccount is the person of the account that header names, when caller may act for the
// accounts of its system and a record lists it.
func (b *Inbox) byAccount(ctx context.Context, caller Identity, header string) (Identity, error) {
	system, id, err := b.grantedAccount(ctx, caller, header)
	if err != nil {
		return Identity{}, err
	}
	person, found, err := b.Account(ctx, system, id)
	if err == nil && !found {
		err = errNoRecord
	}
	return person, err
}

// grantedAccount is the system and the ID of the account that header names, when caller may act for the accounts
// of its system. No record need list it.
func (b *Inbox) grantedAccount(ctx context.Context, caller Identity, header string) (system, id string, err error) {
	system, id, ok := strings.Cut(header, ":")
	if !ok || system == "" || id == "" || len(header) > maxAccount {
		return "", "", httpx.Error(http.StatusBadRequest, AccountHeader+" must be <system>:<id>")
	}
	if b.Impersonation == nil {
		return "", "", httpx.Error(http.StatusForbidden, "impersonation is not allowed")
	}
	allowed, err := b.Impersonation.MayActForAccounts(ctx, caller, system)
	if err != nil {
		b.Logger.ErrorContext(ctx, "check impersonation", "user", caller.User, "system", system, "error", err)
		return "", "", errUnavailable
	}
	if !allowed {
		return "", "", httpx.Error(http.StatusForbidden, "not allowed to act for the accounts of this chat")
	}
	return system, id, nil
}
