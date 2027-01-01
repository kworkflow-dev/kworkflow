package slackbridge

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/util/cache"

	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	// connectedNote is what a person reads when the bridge has connected their account. The message that led
	// to it does nothing else (TestAFirstMessageOnlyConnects).
	connectedNote = "I've connected your Slack account. In kworkflow you are *%s*. If that's you, ask me again. If not, tell an operator, and don't use me until then."
	// connectNote is what a person reads above the button that opens their link. The link works for 30 minutes
	// (linkLife in the server) and the note may show one that is 30 seconds old, so "30 minutes" is the most it says.
	connectNote   = "I can't act for you yet, because I don't know who you are in kworkflow. This button connects your Slack account to your sign-in. Only you can see it, and the link works for 30 minutes. When you're done, ask me again."
	connectButton = "Connect my account"
	// tryAgain is what a person reads when the try failed for a reason that isn't theirs. It asks for more than the 30 seconds
	// that triedFor rests an account.
	tryAgain = "I can't tell right now. Try again in a minute."
	// triedFor is how long the bridge leaves an account alone that it didn't connect, so that a person who
	// writes again and again costs one call to Slack and one to the server (TestAnAccountThatIsNotConnectedCostsOneCall),
	// and sees the same link (TestASecondNoteShowsTheSameLink).
	triedFor = 30 * time.Second
	// maxHandle is how many characters of a Slack name a link carries, so that the server's 128 bytes hold it.
	maxHandle = 32
	// maxTried is how many accounts tried keeps.
	maxTried = 10000
)

// slackWithin is the longest that the calls to Slack in one try may take together. serverWithin is the longest that the
// call to the server may take, which is more than the 20 seconds that the server takes at most, so that a server that is
// slow and right isn't read as a server that said no. They are variables for TestATryThatRanOutOfTimeIsAskedAgain.
var (
	slackWithin  = 30 * time.Second
	serverWithin = 25 * time.Second
)

var connects, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_connect_total",
	metric.WithDescription("Tries of the bridge to connect a Slack account that no Person lists, by outcome."))

// The outcomes of kw_slack_connect_total.
const (
	didConnect = "connected"
	// linked is an account that the server gave a link for.
	linked = "link"
	// skipped is an account that the bridge tried less than triedFor ago.
	skipped = "skipped"
	// notMember is an account of another workspace, a deleted one, a bot, a guest or a stranger.
	notMember    = "not_member"
	notConfirmed = "unconfirmed_address"
	noScope      = "no_scope"
	// notAsked is an account that the server didn't connect, because no pushed person has the address or the rule
	// refused.
	notAsked = "not_connected"
	trouble  = "error"
	// timedOut is a try whose call ran out of time. It says nothing of the account, so nobody remembers it.
	timedOut = "timeout"
)

// attempt is what one try ended in.
type attempt struct {
	name    string
	outcome string
	// link is the server's private link for the account. It goes only into the button of a note that one person
	// sees, and into no log line, span attribute, metric label or error (TestNoLinkGetsIntoALogOrATrace).
	link string
}

// told is what the person of a has to read, if the try connected them or got them a link.
func (a attempt) told() (text string, blocks []slack.Block, ok bool) {
	switch {
	case a.link != "":
		button := slack.NewButtonBlockElement(fmt.Sprint(linkKey, 0), "", plainText(connectButton)).WithURL(a.link).WithStyle(slack.StylePrimary)
		return connectNote, []slack.Block{slack.NewSectionBlock(mrkdwn(connectNote), nil, nil), slack.NewActionBlock("", button)}, true
	case a.outcome == didConnect:
		return fmt.Sprintf(connectedNote, escape(a.name)), nil, true
	case a.outcome == trouble || a.outcome == timedOut:
		return tryAgain, nil, true
	}
	return "", nil, false
}

// withBlocks are the options that post text with blocks, when there are some.
func withBlocks(text string, blocks []slack.Block) []slack.MsgOption {
	opts := []slack.MsgOption{slack.MsgOptionText(text, false)}
	if len(blocks) > 0 {
		opts = append(opts, slack.MsgOptionBlocks(blocks...))
	}
	return opts
}

// unknown is what the Slack user of team hears when no Person lists their account: today's note, or with Connect that
// the bridge connected them, or a button with their private link. A first message, a click, /kw and whoami say it. The
// message or click behind it does nothing else (TestAFirstMessageOnlyConnects, TestAStrangerGetsTheButtonWhereverTheyWrite).
func (b *apis) unknown(ctx context.Context, team, user, today string) (string, []slack.Block) {
	if text, blocks, ok := b.connect(ctx, team, user).told(); ok {
		return text, blocks
	}
	return today, nil
}

// connect connects the account of the Slack user of team to the person that Slack's confirmed address names, or gets the
// link that they connect it with. Concurrent calls for one account share one try (TestOneTryServesEveryWaitingCall),
// and each waits no longer than its own context lives.
func (b *apis) connect(ctx context.Context, team, user string) attempt {
	if !b.config.Connect {
		return attempt{}
	}
	p := account(team + "/" + user)
	if v, hit := b.tried.Get(p); hit {
		connects.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", skipped)))
		return v.(attempt)
	}
	flight := b.connecting.DoChan(string(p), func() (any, error) {
		// The try belongs to every waiting caller, so no caller's context ends it (TestACancelledFirstCallerCostsNobodyTheAnswer).
		ctx, span := start(context.WithoutCancel(ctx), "slack connect", attribute.String("slack.team", team), attribute.String("slack.user", user))
		defer span.End()
		defer b.crashed(ctx)
		c := b.connectOnce(ctx, p, team, user)
		span.SetAttributes(attribute.String("slack.outcome", c.outcome))
		connects.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", c.outcome)))
		switch c.outcome {
		case didConnect:
			b.known.Store(p, lookup{known: true, at: time.Now()})
			b.tried.Remove(p)
		case timedOut:
		default:
			b.tried.Add(p, c, triedFor)
		}
		return c, nil
	})
	select {
	case r := <-flight:
		return r.Val.(attempt)
	case <-ctx.Done():
		return attempt{}
	}
}

func (b *apis) connectOnce(ctx context.Context, p account, team, user string) attempt {
	slackCtx, stop := context.WithTimeout(ctx, slackWithin)
	defer stop()
	me, err := b.self(slackCtx)
	if err != nil {
		return b.couldNot(ctx, p, "ask Slack who the bridge is", err)
	}
	if team != me.TeamID {
		return attempt{outcome: notMember}
	}
	u, err := b.slack.GetUserInfoContext(slackCtx, user)
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok && e.Err == "missing_scope" {
		b.noScope.Do(func() {
			b.logger.ErrorContext(ctx, "slack refuses users.info, so nobody connects by address or with a link. Add the scopes users:read and users:read.email to the Slack app and reinstall it", "error", e.Err)
		})
		return attempt{outcome: noScope}
	}
	if err != nil {
		return b.couldNot(ctx, p, "ask Slack who a user is", err)
	}
	// Slack leaves is_stranger out for a member, so a missing flag is no stranger. TeamID has to be the workspace.
	if u.TeamID != me.TeamID || u.Deleted || u.IsBot || u.IsRestricted || u.IsUltraRestricted || u.IsStranger {
		return attempt{outcome: notMember}
	}
	if !u.IsEmailConfirmed || u.Profile.Email == "" {
		if u.Profile.Email == "" {
			b.noAddress.Do(func() {
				b.logger.WarnContext(ctx, "slack gave no address for a member, so the app may lack the scope users:read.email. Add it and reinstall the app")
			})
		}
		return attempt{outcome: notConfirmed}
	}
	var out struct{ Name, URL string }
	serverCtx, stopServer := context.WithTimeout(ctx, serverWithin)
	defer stopServer()
	body := map[string]string{"address": u.Profile.Email, "handle": truncate(cmp.Or(u.Profile.DisplayName, u.Name), maxHandle), "workspace": truncate(me.Team, maxHandle)}
	if err := b.inbox.call(serverCtx, http.MethodPost, "/v1/connect", p, body, &out); err != nil {
		if reasonOf(err) == inbox.NoRecord || statusOf(err) == http.StatusNotFound {
			return attempt{outcome: notAsked}
		}
		return b.couldNot(ctx, p, "connect a Slack account by address", err)
	}
	if out.URL != "" {
		return attempt{outcome: linked, link: out.URL}
	}
	b.logger.InfoContext(ctx, "connected a Slack account by address", "audit", true, "account", string(p))
	return attempt{name: out.Name, outcome: didConnect}
}

// couldNot logs a failure with the account it was for and never its address, and has the next try wait.
func (b *apis) couldNot(ctx context.Context, p account, what string, err error) attempt {
	fail(trace.SpanFromContext(ctx), causeOf(err))
	b.logger.WarnContext(ctx, "couldn't "+what, "account", string(p), "cause", causeOf(err)) //nolint:sloglint // each caller passes a literal
	if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
		return attempt{outcome: timedOut}
	}
	return attempt{outcome: trouble}
}

// addressTries holds the state that connect keeps.
type addressTries struct {
	// tried holds the attempt for each Slack account that the bridge didn't connect, for triedFor.
	tried      *cache.LRUExpireCache
	connecting singleflight.Group
	// noScope and noAddress keep a log line about a missing scope to one in a process.
	noScope, noAddress sync.Once
}
