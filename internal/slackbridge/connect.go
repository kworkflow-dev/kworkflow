package slackbridge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/singleflight"

	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	// connectedNote is what a person reads when the bridge has connected their account. The message that led
	// to it does nothing else (TestAFirstMessageOnlyConnects).
	connectedNote = "I've connected your Slack account. In kworkflow you are *%s*. If that's you, ask me again. If not, tell an operator, and don't use me until then."
	// triedFor is how long the bridge leaves an account alone that it didn't connect, so that a person who
	// writes again and again costs one call to Slack and one to the server (TestAnAccountThatIsNotConnectedCostsOneCall).
	triedFor = 30 * time.Second
)

var connects, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_connect_total",
	metric.WithDescription("Tries of the bridge to connect a Slack account that no Person lists, by outcome."))

// The outcomes of kw_slack_connect_total.
const (
	didConnect = "connected"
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
)

// attempt is what one try ended in.
type attempt struct {
	name    string
	outcome string
}

// unknown is what the Slack user of team hears when no Person lists their account: today, or with
// ConnectByEmail that the bridge connected them. Every "I don't know you" says it, and the message or click behind
// it does nothing else.
func (b *apis) unknown(ctx context.Context, team, user, today string) string {
	if name, ok := b.connect(ctx, team, user); ok {
		return fmt.Sprintf(connectedNote, escape(name))
	}
	return today
}

// connect connects the account of the Slack user of team to the person that Slack's confirmed address names, and says
// their name. Concurrent calls for one account share one try.
func (b *apis) connect(ctx context.Context, team, user string) (name string, ok bool) {
	if !b.config.ConnectByEmail {
		return "", false
	}
	p := account(team + "/" + user)
	if at, hit := b.tried.Load(p); hit && time.Since(at.(time.Time)) < triedFor {
		connects.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", skipped)))
		return "", false
	}
	got, _, _ := b.connecting.Do(string(p), func() (any, error) {
		ctx, span := start(ctx, "slack connect", attribute.String("slack.team", team), attribute.String("slack.user", user))
		defer span.End()
		c := b.connectOnce(ctx, p, team, user)
		span.SetAttributes(attribute.String("slack.outcome", c.outcome))
		connects.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", c.outcome)))
		if c.outcome == didConnect {
			b.known.Store(p, lookup{known: true, at: time.Now()})
			b.tried.Delete(p)
		} else {
			b.tried.Store(p, time.Now())
		}
		return c, nil
	})
	c := got.(attempt)
	return c.name, c.outcome == didConnect
}

func (b *apis) connectOnce(ctx context.Context, p account, team, user string) attempt {
	me, err := b.self(ctx)
	if err != nil {
		return b.couldNot(ctx, "ask Slack who the bridge is", err)
	}
	// A message event gives the team of the bridge when it has none of its own, so the user's own record decides.
	if team != me.TeamID {
		return attempt{outcome: notMember}
	}
	u, err := b.slack.GetUserInfoContext(ctx, user)
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok && e.Err == "missing_scope" {
		b.noScope.Do(func() {
			b.logger.ErrorContext(ctx, "Slack refuses users.info, so nobody connects by address. Add the scopes users:read and users:read.email to the Slack app and reinstall it", "error", e.Err)
		})
		return attempt{outcome: noScope}
	}
	if err != nil {
		return b.couldNot(ctx, "ask Slack who a user is", err)
	}
	// Slack leaves is_stranger out for a member, so a missing flag is no stranger. TeamID has to be the workspace.
	if u.TeamID != me.TeamID || u.Deleted || u.IsBot || u.IsRestricted || u.IsUltraRestricted || u.IsStranger {
		return attempt{outcome: notMember}
	}
	if !u.IsEmailConfirmed || u.Profile.Email == "" {
		if u.Profile.Email == "" {
			b.noAddress.Do(func() {
				b.logger.WarnContext(ctx, "Slack gave no address for a member, so the app may lack the scope users:read.email. Add it and reinstall the app")
			})
		}
		return attempt{outcome: notConfirmed}
	}
	var out struct{ Name string }
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/connect", p, map[string]string{"address": u.Profile.Email}, &out); err != nil {
		if reasonOf(err) == inbox.NoRecord {
			return attempt{outcome: notAsked}
		}
		return b.couldNot(ctx, "connect a Slack account by address", err)
	}
	b.logger.InfoContext(ctx, "connected a Slack account by address", "audit", true, "account", string(p))
	return attempt{name: out.Name, outcome: didConnect}
}

// couldNot logs a failure that says nothing of the person, and has the next try wait.
func (b *apis) couldNot(ctx context.Context, what string, err error) attempt {
	fail(trace.SpanFromContext(ctx), causeOf(err))
	b.logger.WarnContext(ctx, "couldn't "+what, "cause", causeOf(err))
	return attempt{outcome: trouble}
}

// addressTries holds the state that connect keeps.
type addressTries struct {
	// tried has the time of the last try for each Slack account that the bridge didn't connect.
	// shortcut: an entry stays for the life of the process, one for each account that wrote. Evict old ones if a
	// workspace ever has more members than fit in memory.
	tried      sync.Map
	connecting singleflight.Group
	// noScope and noAddress keep a log line about a missing scope to one in a process.
	noScope, noAddress sync.Once
}
