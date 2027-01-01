package inbox

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// Links lets a chat bridge give a person a link that adds their Slack account to the Person that their sign-in finds.
type Links struct {
	// URL is where people reach the inbox's page, such as https://inbox.example.com.
	URL string
	// Kube writes the Person, and Namespace is where the records are.
	Kube      ctrlclient.Client
	Namespace string
}

const (
	linkPrefix = "kw1."
	// A signature under another label, and a mac under another label, fail (TestAnOldOrChangedLinkIsRefused, TestAMacUnderAnotherLabelDoesNotMatch).
	linkLabel    = "kworkflow connect link v1\n"
	addressLabel = "kworkflow connect address v1\n"
	// linkLife is how long a link works, and a link dated over a minute ahead is refused too (TestAnOldOrChangedLinkIsRefused, TestALinkFromTheFutureIsRefused).
	linkLife = 30 * time.Minute
	// maxLinkText bounds the handle and the workspace that a bridge puts in a link, and maxLink the body of a request that brings one.
	maxLinkText = 128
	maxLink     = 4 << 10
)

// connectLink is what a signed link says: the Slack account, how the bridge named it, when, and a mac of the address
// that Slack confirmed for it. The mac keeps the address out of the link, and only a server with the signing key
// can make or check one.
type connectLink struct {
	Account   string `json:"account"`
	Handle    string `json:"handle"`
	Workspace string `json:"workspace,omitempty"`
	Issued    int64  `json:"issued"`
	Address   []byte `json:"address,omitempty"`
}

var (
	errLinkInvalid = &httpx.StatusError{Status: http.StatusBadRequest, Msg: "this link is not one that I made", Reason: linkInvalid}
	errLinkExpired = &httpx.StatusError{Status: http.StatusBadRequest, Msg: "this link is over 30 minutes old. Ask me again in Slack", Reason: linkExpired}
)

// The reasons that a 400 for a link gives in httpx.ReasonHeader. The page reads them.
const (
	linkInvalid = "link_invalid"
	linkExpired = "link_expired"
)

// addressMac is the mac of an address in lower case ASCII.
func (b *Inbox) addressMac(address string) []byte {
	mac := hmac.New(sha256.New, b.SigningKey.Seed())
	mac.Write([]byte(addressLabel + address))
	return mac.Sum(nil)
}

func (b *Inbox) signLink(l connectLink) string {
	body, _ := json.Marshal(l)
	signature := ed25519.Sign(b.SigningKey, append([]byte(linkLabel), body...))
	enc := base64.RawURLEncoding
	return linkPrefix + enc.EncodeToString(body) + "." + enc.EncodeToString(signature)
}

// openLink is the link that s holds, when this inbox's key signed it and it is under linkLife old.
func (b *Inbox) openLink(s string) (connectLink, error) {
	enc := base64.RawURLEncoding
	text, ok := strings.CutPrefix(s, linkPrefix)
	bodyText, signatureText, cut := strings.Cut(text, ".")
	body, err := enc.DecodeString(bodyText)
	signature, err2 := enc.DecodeString(signatureText)
	if !ok || !cut || err != nil || err2 != nil || !ed25519.Verify(b.SigningKey.Public().(ed25519.PublicKey), append([]byte(linkLabel), body...), signature) {
		return connectLink{}, errLinkInvalid
	}
	var l connectLink
	if err := json.Unmarshal(body, &l); err != nil {
		return connectLink{}, errLinkInvalid
	}
	age := b.now().Sub(time.Unix(l.Issued, 0))
	if age < -time.Minute {
		return connectLink{}, errLinkInvalid
	}
	if age > linkLife {
		return connectLink{}, errLinkExpired
	}
	return l, nil
}

// offerLink answers a bridge with a link for the account, when no record lists it.
func (b *Inbox) offerLink(w http.ResponseWriter, r *http.Request, account v1alpha1.Account, handle, workspace, address string) error {
	ctx := r.Context()
	if len(handle) > maxLinkText || len(workspace) > maxLinkText {
		return httpx.Error(http.StatusBadRequest, "the handle and the workspace are at most 128 bytes each")
	}
	if _, found, err := b.Account(ctx, string(account.System), account.ID); err != nil {
		return err
	} else if found {
		return httpx.Error(http.StatusConflict, "a record lists this account already")
	}
	l := connectLink{Account: account.ID, Handle: handle, Workspace: workspace, Issued: b.now().Unix()}
	if lower, ok := people.LowerASCII(address); ok {
		l.Address = b.addressMac(lower)
	}
	b.Logger.InfoContext(ctx, "slack account offered a link", "audit", true, "account", account.ID)
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"url": strings.TrimRight(b.Links.URL, "/") + "/?link=" + url.QueryEscape(b.signLink(l))})
	return nil
}

// linkAnswer is what POST /v1/connect/link tells the page. State is ready (connect: true would add the account),
// connected (it is added), no_match (the addresses differ or aren't verified), taken (another record lists the
// account), has_account (the record lists another Slack account), no_record (no record lists the sign-in),
// operator (the API server's policy keeps the server from writing this record) or refused (the record is
// suspended, inactive or broken, or several records fit). User is the reader's own name, and nothing in it is Slack's address.
// SignIn is the issuer, # and the subject of the ID token of this request, as a Person lists an oidc account. The page shows
// it as the line for an operator, so it comes from the request and not from an earlier one that another person in the same
// browser made (TestALinkAnswerNamesTheSignInOfItsOwnRequest).
type linkAnswer struct {
	State string `json:"state"`
	Match bool   `json:"match"`
	Slack struct {
		Handle    string `json:"handle"`
		Workspace string `json:"workspace,omitempty"`
	} `json:"slack"`
	User   string `json:"user"`
	SignIn string `json:"signIn"`
}

// linkRequest takes a link and the sign-in of the person who opened it, and with connect: true adds the Slack account
// to their record. Only an ID token signs in to it, and each call decides again from the live records.
func (b *Inbox) linkRequest(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	if b.Links == nil || b.OIDC == nil {
		return httpx.Error(http.StatusNotFound, "this server doesn't connect accounts with a link")
	}
	token, err := b.OIDC.identify(r)
	if err != nil {
		if errors.Is(err, errOIDCNotReady) || httpx.IssuerDown(err) {
			return errUnavailable
		}
		return errUnauthenticated
	}
	if _, err := b.signedIn(ctx, token); err != nil {
		return err
	}
	raw, err := httpx.ReadBody(w, r, maxLink, httpx.Error(http.StatusRequestEntityTooLarge, "the body is over 4 KiB"))
	if err != nil {
		return err
	}
	var in struct {
		Link    string
		Connect bool
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return httpx.Error(http.StatusBadRequest, `the body must be {"link": "<the link>", "connect": <true to connect>}`)
	}
	l, err := b.openLink(in.Link)
	if err != nil {
		return err
	}
	address, ok := people.LowerASCII(token.address)
	match := ok && address != "" && len(l.Address) > 0 && hmac.Equal(l.Address, b.addressMac(address))

	var opts []ctrlclient.PatchOption
	if !in.Connect || !match {
		opts = append(opts, ctrlclient.DryRunAll)
	}
	account := v1alpha1.Account{System: v1alpha1.AccountSlack, ID: l.Account}
	added, err := people.AddAccount(ctx, b.Links.Kube, b.Links.Namespace, account, linkPick(token.signIn, token.User, slices.Contains([]string{"sub", "email"}, b.OIDC.UserClaim)), opts...)
	outcome := added.Outcome
	switch {
	case apierrors.IsInvalid(err) || apierrors.IsForbidden(err):
		outcome = "operator"
		b.Logger.InfoContext(ctx, "the API server refused the write of a link", "audit", true, "account", l.Account, "error", err)
	case err != nil:
		b.Logger.ErrorContext(ctx, "connect an account with a link", "error", err)
		people.CountConnect(ctx, "link", "failed")
		return errUnavailable
	case outcome == "connected" && !match:
		outcome = "no_match"
	}
	if in.Connect {
		b.auditLink(ctx, outcome, added, account)
		people.CountConnect(ctx, "link", outcome)
	}
	out := linkAnswer{State: linkState(outcome, in.Connect), Match: match, User: token.User, SignIn: token.signIn}
	out.Slack.Handle, out.Slack.Workspace = l.Handle, l.Workspace
	httpx.WriteJSON(w, http.StatusOK, out)
	return nil
}

func linkState(outcome string, connect bool) string {
	switch outcome {
	case "connected":
		if connect {
			return "connected"
		}
		return "ready"
	case "again":
		return "connected"
	case "none":
		return "no_record"
	case "several":
		return "refused"
	}
	return outcome
}

func (b *Inbox) auditLink(ctx context.Context, outcome string, added people.Added, account v1alpha1.Account) {
	if outcome == "connected" {
		b.Logger.InfoContext(ctx, "slack account connected by link", "audit", true, "record", added.Record.Name, "account", account.ID)
		return
	}
	b.Logger.InfoContext(ctx, "slack account not connected by link", "audit", true, "account", account.ID, "reason", outcome, "detail", added.Reason, "other", added.Other)
}

// linkPick is the record that lists the sign-in, or else the record whose user is the token's name and that lists no
// sign-in. The second is only for usernameClaim sub or email. With email the address already decides which user
// kworkflow sees, so the link gives nothing new. Another claim, such as preferred_username, may pass to somebody else,
// so an operator writes that record (TestALinkAddsOneSlackAccount).
func linkPick(signIn, user string, byName bool) people.Pick {
	return func(all []v1alpha1.Person) (*v1alpha1.Person, string) {
		var own, named []*v1alpha1.Person
		for i := range all {
			p := &all[i]
			switch {
			case signIn != "" && slices.Contains(p.Spec.Accounts, v1alpha1.Account{System: v1alpha1.AccountOIDC, ID: signIn}):
				own = append(own, p)
			case byName && string(p.Spec.User) == user && !slices.ContainsFunc(p.Spec.Accounts, func(a v1alpha1.Account) bool { return a.System == v1alpha1.AccountOIDC }):
				named = append(named, p)
			}
		}
		found := own
		if len(found) == 0 {
			found = named
		}
		switch len(found) {
		case 0:
			return nil, "none"
		case 1:
			return found[0], ""
		}
		return nil, "several"
	}
}
