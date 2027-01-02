// Package inbox is the human side of human tasks: list what's waiting, and respond.
package inbox

import (
	"cmp"
	"context"
	"crypto/ed25519"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	authenticationv1 "k8s.io/api/authentication/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

var requests, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_inbox_requests_total", metric.WithDescription("Requests to the inbox, by route and outcome."))

var (
	openTasks = fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = 'Running'", engine.HumanTaskWorkflowName)
	openWaits = fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = 'Running' AND %s IS NOT NULL", engine.RunWorkflowName, engine.WaitKey.GetName())
)

//go:embed ui.html
var page []byte

// Identity is an authenticated person.
type Identity struct {
	User   string   `json:"user"`
	Groups []string `json:"groups"`
	// Accounts names the person in other systems, by system, such as
	// {"github": "octocat", "githubID": "583231"}.
	Accounts map[string]string `json:"accounts,omitempty"`
	// source is SourceRecord, SourceReader or SourceSignIn, once actAs has set it.
	source string
	// signIn is the issuer, # and the subject of the ID token that the person signed in with, as an
	// oidc account of a Person has it.
	signIn string
	// address is the ID token's email when it says email_verified is true. It is for a connect by link
	// only, and goes into no answer, log or span (TestNoAddressGetsIntoALogOrAnAnswer).
	address string
	// chats are the accounts that the inbox checked, each as system:id: the chat account that the
	// caller may act for, the sign-in, and the chat accounts and sign-ins of the person's record.
	chats []string
}

// ids are the accounts that a run remembers its starter by, their GitHub ID and chats, so that the
// person is the starter from each of them (TestAStarterIsKnownByEveryAccountOfTheirRecord).
func (i Identity) ids() []string { return engine.AccountIDs(i.Accounts, i.chats...) }

// Tokens maps static bearer tokens to people, for development and machines.
type Tokens map[string]Identity

// LoadTokens reads a JSON tokens file. It logs an account that it can't use and loads the
// rest, because a file that fails to load signs out everyone in it
// (TestABadAccountInATokensFileIsLoggedAndLeftOut).
func LoadTokens(ctx context.Context, path string, logger *slog.Logger) (Tokens, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var entries map[string]struct {
		Identity
		Accounts map[string]any `json:"accounts"`
	}
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	tokens := Tokens{}
	for token, entry := range entries {
		id := entry.Identity
		if slices.ContainsFunc(append([]string{id.User}, id.Groups...), people.Reserved) {
			return nil, fmt.Errorf("%s: the user %q or one of its groups starts with system:, kworkflow: or machine:, which are reserved", path, id.User)
		}
		id.Accounts = map[string]string{}
		for system, v := range entry.Accounts {
			account := accountFrom(system, v)
			if _, text := v.(string); account == "" && (!text || system == engine.GitHubIDAccount) {
				logger.ErrorContext(ctx, "inbox token's account left out", "user", id.User, "account", system)
				continue
			}
			id.Accounts[system] = account
		}
		tokens[token] = id
	}
	return tokens, nil
}

// tokenSource gives the static tokens the inbox accepts now.
type tokenSource interface{ current() Tokens }

func (t Tokens) current() Tokens { return t }

// TokensFile follows a tokens file. It reloads the file once its directory has been quiet
// for tokensSettle after a change, which catches the kubelet swapping a mounted Secret's
// ..data symlink after the swap has finished. The directory must stay in place, as a volume
// mount does: a directory that is removed and recreated is not watched again. While the
// file can't be read or parsed it holds no tokens, as
// TestTokensFileChangesTakeEffectWithoutARestart shows, and it retries the load every
// tokensRetry until it succeeds.
type TokensFile struct {
	path   string
	logger *slog.Logger
	retry  time.Duration
	tokens atomic.Pointer[Tokens]
}

// WatchTokens loads path and follows it until ctx ends. It fails if the first load fails.
func WatchTokens(ctx context.Context, path string, logger *slog.Logger) (*TokensFile, error) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("watch %s (inotify instances may be exhausted, see fs.inotify.max_user_instances): %w", path, err)
	}
	// Watch before loading, so a change between the two isn't missed.
	if err := watcher.Add(filepath.Dir(path)); err != nil {
		_ = watcher.Close()
		return nil, fmt.Errorf("watch %s: %w", path, err)
	}
	tokens, err := LoadTokens(ctx, path, logger)
	if err != nil {
		_ = watcher.Close()
		return nil, err
	}
	f := &TokensFile{path: path, logger: logger, retry: tokensRetry}
	f.tokens.Store(&tokens)
	go func() {
		defer func() { _ = watcher.Close() }()
		f.watch(ctx, watcher.Events, watcher.Errors)
	}()
	return f, nil
}

// tokensSettle is how long the directory must be quiet before a reload. A reload in the
// middle of a kubelet update can find the old directory already removed. tokensRetry is
// how often a failed load is retried, since a read error may clear with no file change.
const (
	tokensSettle = 100 * time.Millisecond
	tokensRetry  = 10 * time.Second
)

func (f *TokensFile) watch(ctx context.Context, events <-chan fsnotify.Event, errs <-chan error) {
	var settled <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-errs:
			// Events may have been dropped, so reload anyway.
			f.logger.ErrorContext(ctx, "watch inbox tokens", "error", err)
			settled = time.After(tokensSettle)
		case <-events:
			settled = time.After(tokensSettle)
		case <-settled:
			settled = nil
			tokens, err := LoadTokens(ctx, f.path, f.logger)
			if err != nil {
				f.logger.ErrorContext(ctx, "load inbox tokens", "error", err)
				settled = time.After(f.retry)
			}
			f.tokens.Store(&tokens)
		}
	}
}

func (f *TokensFile) current() Tokens { return *f.tokens.Load() }

func (t Tokens) identify(r *http.Request) (Identity, bool) {
	var secrets [][]byte
	var people []Identity
	for token, id := range t {
		secrets, people = append(secrets, []byte(token)), append(people, id)
	}
	i := httpx.Match([]byte(httpx.BearerToken(r.Header)), secrets)
	if i < 0 {
		return Identity{}, false
	}
	return people[i], true
}

// temporalAPI is the part of the Temporal client the inbox needs.
type temporalAPI interface {
	engine.LaneClient
	CountWorkflow(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error)
	UpdateWorkflow(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)
	CancelWorkflowWithOptions(ctx context.Context, options client.CancelWorkflowOptions) error
	ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	GetWorkflow(ctx context.Context, workflowID, runID string) client.WorkflowRun
}

// Inbox serves the task API and UI.
type Inbox struct {
	Temporal temporalAPI
	// Tokens, when set, are static bearer tokens: a Tokens map, or a *TokensFile.
	Tokens tokenSource
	// OIDC, when set, also accepts ID tokens from an OIDC issuer.
	OIDC *OIDC
	// TokenReview, when set, also accepts Kubernetes ServiceAccount tokens. A ServiceAccount
	// may only act for a person it may impersonate (TestServiceAccountTokensActOnlyForAPerson).
	TokenReview tokenReview
	// People, when set, refuses a person whose Person record is suspended or broken
	// (TestASuspendedPersonIsRefusedAtEveryEntrance). A ServiceAccount is no person.
	People personLookup
	// Connector, when set, lets a chat bridge connect an account that no record lists to a pushed person by
	// address (POST /v1/connect). Without it the route answers 404.
	Connector connector
	// Links, when set, lets a chat bridge give a person a link that connects their Slack account
	// (POST /v1/connect, POST /v1/connect/link). Without it the second route answers 404.
	Links *Links
	// Access, when set, limits the runs list to namespaces the caller may read. Tasks are
	// listed by assignment either way.
	Access namespaceAccess
	// Impersonation, when set, lets a caller act as someone else on the routes that use
	// actingFor. When it is nil, a request that names someone else is refused
	// (TestImpersonationIsRefusedWithoutAChecker).
	Impersonation impersonation
	// Conversations, when set, lets people talk to agents. When it is nil, the routes refuse
	// everyone (TestConversationsAreRefusedWithoutAChecker).
	Conversations *Conversations
	// Workflows reads the Workflows that POST /v1/runs/{namespace}/{workflow} starts.
	Workflows ctrlclient.Reader
	// SessionIdleBudget is the engine's limit on a human wait in an agent step, compiled into
	// each run the inbox starts.
	SessionIdleBudget time.Duration
	// DataConverter decodes task memos from the list. It should be the Temporal client's:
	// with any other, an encrypted memo fails to decode here and each such task costs a
	// DescribeWorkflow call instead. Nil means Temporal's default.
	DataConverter converter.DataConverter
	// SigningKey signs each response. A task refuses a response without the signature.
	SigningKey ed25519.PrivateKey
	Logger     *slog.Logger
	// Now is the clock for times that Temporal has too, or nil for time.Now (TestTheInboxGoesByItsClock).
	Now func() time.Time

	// strangers bounds the log lines about callers the inbox can't identify, once Routes sets it.
	strangers *httpx.Lines
}

func (b *Inbox) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

// tokenReview says who a Kubernetes token belongs to, or returns an *httpx.StatusError
// that refuses it.
type tokenReview interface {
	Review(ctx context.Context, token string) (authenticationv1.UserInfo, error)
}

// personLookup answers from the Person records. *people.Index does.
type personLookup interface {
	Lookup(ctx context.Context, user string) (people.Answer, error)
	Account(ctx context.Context, account v1alpha1.Account) (people.Answer, error)
	Holds(ctx context.Context, system v1alpha1.AccountSystem) (bool, error)
	Groups(ctx context.Context, p *v1alpha1.Person) (groups []string, refused string, err error)
}

// namespaceAccess says which namespaces a person may read.
type namespaceAccess interface {
	readable(ctx context.Context, id Identity) (map[string]bool, error)
}

// Routes registers the inbox handlers.
func (b *Inbox) Routes(mux *http.ServeMux) {
	b.strangers = &httpx.Lines{}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// In another site's frame, that site's clicks would count as the person's (TestNoOtherSiteFramesThePage).
		w.Header().Set("Content-Security-Policy", "frame-ancestors 'none'")
		_, _ = w.Write(page)
	})
	for pattern, handler := range b.routes() {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			// A cache between the inbox and the browser would hand one person's answer to another.
			w.Header().Set("Cache-Control", "no-store")
			handler(w, r)
		})
	}
}

func (b *Inbox) routes() map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{
		"GET /v1/tasks":          b.actingFor("tasks", b.listTasks),
		"GET /v1/tasks/{id...}":  b.actingFor("task", b.getTask),
		"POST /v1/tasks/respond": b.actingFor("respond", b.respond),
		"GET /v1/admitted": b.actingFor("admitted", func(w http.ResponseWriter, _ *http.Request, person Identity, _ string) error {
			httpx.WriteJSON(w, http.StatusOK, Admitted{Identity: person, Source: person.source, SignIn: person.signIn})
			return nil
		}),
		"POST /v1/connect":                                          b.connect(),
		"POST /v1/connect/link":                                     b.connectLink(),
		"GET /v1/runs":                                              b.actingFor("runs", b.listRuns),
		"GET /v1/runs/{namespace}/{id...}":                          b.actingFor("run", b.getRun),
		"GET /v1/requests/{namespace}":                              b.actingFor("requests", b.listRequests),
		"POST /v1/runs/{namespace}/{workflow}":                      b.actingFor("start", b.startRun),
		"POST /v1/runs/{namespace}/{id...}":                         b.actOnRun(),
		"POST /v1/conversations/{namespace}/{agent}/{key}/messages": b.actingFor("converse", b.converse),
		"GET /v1/conversations/{namespace}/{agent}":                 b.actingFor("conversations", b.listConversations),
		"GET /v1/conversations/{namespace}/{agent}/{key}":           b.actingFor("conversation", b.getConversation),
	}
}

// waiting is a gauge of what waits in Temporal.
type waiting struct {
	desc  *prometheus.Desc
	query func(now time.Time) string
}

func overdue(open string, now time.Time) string {
	return fmt.Sprintf("%s AND %s < '%s'", open, engine.DeadlineKey.GetName(), now.UTC().Format(time.RFC3339Nano))
}

var waitingGauges = []waiting{
	{prometheus.NewDesc("kw_human_tasks_open", "Human tasks waiting for a decision.", nil, nil), func(time.Time) string { return openTasks }},
	// A task's deadline timer closes it, so one that stays overdue means the worker is stuck or down.
	{prometheus.NewDesc("kw_human_tasks_overdue", "Open human tasks past their deadline.", nil, nil), func(now time.Time) string { return overdue(openTasks, now) }},
	{prometheus.NewDesc("kw_event_waits_open", "Runs waiting in a waitEvent step.", nil, nil), func(time.Time) string { return openWaits }},
	{prometheus.NewDesc("kw_event_waits_overdue", "Open waitEvent steps past their timeout.", nil, nil), func(now time.Time) string { return overdue(openWaits, now) }},
}

// countTimeout bounds the counts of one scrape. Prometheus gives up on a scrape after 10 seconds by
// default, and would then lose every other series of the server too.
const countTimeout = 3 * time.Second

// Waiting collects the tasks and waits open in Temporal, counted on each scrape. Without an answer
// from Temporal within countTimeout they are NaN (TestAScrapeOutlivesATemporalOutage).
func (b *Inbox) Waiting() prometheus.Collector { return waitingCollector{b} }

type waitingCollector struct{ *Inbox }

func (waitingCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, g := range waitingGauges {
		ch <- g.desc
	}
}

func (c waitingCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), countTimeout)
	defer cancel()
	var counts sync.WaitGroup
	for _, g := range waitingGauges {
		counts.Go(func() {
			count := math.NaN()
			resp, err := c.Temporal.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Query: g.query(c.now())})
			if err != nil {
				c.Logger.WarnContext(ctx, "count what waits in Temporal", "query", g.desc.String(), "error", err)
			} else {
				count = float64(resp.Count)
			}
			ch <- prometheus.MustNewConstMetric(g.desc, prometheus.GaugeValue, count)
		})
	}
	counts.Wait()
}

// outcomeOf names how a request ended for kw_inbox_requests_total.
func outcomeOf(err error) string {
	switch {
	case err == nil:
		return "ok"
	case httpx.Unavailable(err):
		return "unavailable"
	}
	se, _ := errors.AsType[*httpx.StatusError](err)
	switch se.Status {
	case http.StatusUnauthorized, http.StatusServiceUnavailable:
		return "unauthenticated"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict, http.StatusPreconditionFailed:
		return "conflict"
	case http.StatusTooManyRequests:
		return "limited"
	}
	return "invalid"
}

var (
	errUnavailable     = httpx.ErrUnavailable
	errUnauthenticated = httpx.Error(http.StatusUnauthorized, "unauthenticated")
	errServiceAccount  = httpx.Error(http.StatusForbidden, "a ServiceAccount may only act for a person, named by "+AccountHeader+" or Impersonate-User")
	errRefused         = &httpx.StatusError{Status: http.StatusForbidden, Msg: "this person may not use kworkflow. Ask an administrator", Reason: PersonRefused}
	errNoRecord        = &httpx.StatusError{Status: http.StatusForbidden, Msg: "no Person record has this account or name. Ask an administrator for one", Reason: NoRecord}
	errCrossSite       = &httpx.StatusError{Status: http.StatusForbidden, Reason: CrossSite,
		Msg: "the browser sent this request from another site or subdomain, or its Origin and the Host that reached the inbox differ"}
)

// The reasons that a 403 of the inbox gives in httpx.ReasonHeader.
const (
	// PersonRefused is for a person whose record refuses them.
	PersonRefused = "person_refused"
	// NoRecord is for an account that no Person record lists, and for a name that no record has.
	NoRecord = "no_record"
	// NoRun is for a Find of a run that doesn't exist, which answers 404.
	NoRun = "no_run"
	// CrossSite is for a request that changes something and comes from another site or subdomain.
	CrossSite = "cross_site"
)

// Admit refuses user when their Person record is suspended or broken, and answers 503 while
// the records aren't listed. The log has the reason, and the caller doesn't.
func (b *Inbox) Admit(ctx context.Context, user string) error {
	_, err := b.record(ctx, user)
	return err
}

func (b *Inbox) record(ctx context.Context, user string) (*v1alpha1.Person, error) {
	if b.People == nil {
		return nil, nil
	}
	answer, err := b.People.Lookup(ctx, user)
	return b.answered(ctx, answer, err, "person", user)
}

// answered is the record in answer, or nil when none matched. A refusal's log line names the person with who.
func (b *Inbox) answered(ctx context.Context, answer people.Answer, err error, who ...any) (*v1alpha1.Person, error) {
	if err != nil {
		b.strangers.Do("people", func() { b.Logger.ErrorContext(ctx, "look up person", "error", err) })
		return nil, errUnavailable
	}
	if answer.Refused != "" {
		b.Logger.InfoContext(ctx, "person refused", slices.Concat([]any{"audit", true}, who, []any{"reason", answer.Refused})...)
		return nil, errRefused
	}
	return answer.Person, nil
}

// signedIn is the person of a static token or of an ID token. A record that lists the ID token's
// issuer and subject is the person, under the record's name, with its groups and accounts beside
// the token's (TestASignInIsThePersonOfItsRecord). With no such record the token's name decides,
// and a record of that name that lists another sign-in refuses this one
// (TestASignInUnderTheNameOfAnotherSignInIsRefused).
func (b *Inbox) signedIn(ctx context.Context, id Identity) (Identity, error) {
	if id.signIn == "" {
		return id, b.Admit(ctx, id.User)
	}
	oidc := string(v1alpha1.AccountOIDC)
	person, found, err := b.personOf(ctx, oidc, id.signIn)
	if err != nil {
		return Identity{}, err
	}
	if found {
		person.signIn = id.signIn
		person.Groups = slices.Compact(slices.Sorted(slices.Values(append(person.Groups, id.Groups...))))
		theirs, tokens := person.Accounts[engine.GitHubIDAccount], id.Accounts[engine.GitHubIDAccount]
		another := theirs != "" && tokens != "" && tokens != theirs
		for system, account := range id.Accounts {
			if !another || system != engine.SystemGitHub && system != engine.GitHubIDAccount {
				person.Accounts[system] = cmp.Or(person.Accounts[system], account)
			}
		}
		if another {
			// The record says who the person acts as. A run that either ID started still knows them
			// (TestARecordAndATokenThatDisagreeOnGitHub).
			person.chats = append(person.chats, engine.GitHubIDAccount+":"+tokens)
			b.strangers.Do("github-id", func() {
				b.Logger.WarnContext(ctx, "the Person and the ID token name two GitHub IDs", "audit", true, "person", person.User)
			})
		}
		return person, nil
	}
	record, err := b.record(ctx, id.User)
	if err != nil {
		return Identity{}, err
	}
	if record != nil && slices.ContainsFunc(record.Spec.Accounts, func(a v1alpha1.Account) bool { return a.System == v1alpha1.AccountOIDC }) {
		b.Logger.InfoContext(ctx, "person refused", "audit", true, "person", id.User, "sign_in", id.signIn,
			"reason", "the Person of this name lists another sign-in")
		return Identity{}, errRefused
	}
	id.chats = []string{oidc + ":" + id.signIn}
	return id, nil
}

// Admitted is whom the inbox takes a caller of GET /v1/admitted for, and where the name and
// groups come from: SourceRecord, SourceReader or SourceSignIn.
type Admitted struct {
	Identity
	Source string `json:"source"`
	// SignIn is the issuer, # and the subject of the caller's ID token, as a Person lists an oidc account.
	SignIn string `json:"signIn,omitempty"`
}

// requestTimeout covers a whole request, its access reviews included. It is under the Slack bridge's
// 30-second limit on a call to the inbox. An update waits that long for a worker. A query fails after the
// Temporal SDK's own 10 seconds, so an update that follows a query waits only when the worker dies in between.
// TestARequestEndsBeforeTheBridgeGivesUp checks the 20 seconds and the 10.
const requestTimeout = 20 * time.Second

// A browser behind a login proxy sends the proxy's cookie with a request that another site makes.
var crossOrigin = http.NewCrossOriginProtection()

const maxLoggedHeader = 128

// actingFor passes next the person the caller acts for, and via, the caller when that is
// someone else. It counts each request, those it refuses included, under route.
func (b *Inbox) actingFor(route string, next func(http.ResponseWriter, *http.Request, Identity, string) error) http.HandlerFunc {
	count := func(ctx context.Context, n int64, outcome string) {
		requests.Add(ctx, n, metric.WithAttributes(attribute.String("route", route), attribute.String("outcome", outcome)))
	}
	count(context.Background(), 0, "unavailable") // so that increase() sees the first one
	return httpx.Handler(b.Logger, func(w http.ResponseWriter, r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		err := httpx.Recover(ctx, b.Logger, func() error {
			if crossOrigin.Check(r) != nil {
				b.strangers.Do(CrossSite, func() {
					short := func(v string) string { return v[:min(len(v), maxLoggedHeader)] }
					b.Logger.InfoContext(ctx, "request from another site refused", "route", route,
						"origin", short(r.Header.Get("Origin")), "host", short(r.Host), "sec_fetch_site", short(r.Header.Get("Sec-Fetch-Site")))
				})
				return errCrossSite
			}
			caller, err := b.identify(r)
			if err != nil {
				return err
			}
			person, via, err := b.actAs(r, caller)
			if err != nil {
				if asks := route == "admitted" && errors.Is(err, errNoRecord); !asks {
					as := r.Header.Get("Impersonate-User")
					b.refused(ctx, "caller may not act", Person(caller, ""), err, "as", as[:min(len(as), maxImpersonatedName)])
				}
				return err
			}
			trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.person_source", person.source))
			b.Logger.DebugContext(ctx, "caller acts", "person", person.User, "via", via, "source", person.source)
			return next(w, r, person, via)
		})
		outcome := outcomeOf(err)
		if outcome == "unavailable" && errors.Is(ctx.Err(), context.Canceled) {
			outcome = "canceled" // the caller hung up, which fails whatever waits on ctx
		}
		count(ctx, 1, outcome)
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.outcome", outcome))
		return err
	})
}

// refused logs what c asked for and didn't get, and why. about says what it was about.
func (b *Inbox) refused(ctx context.Context, msg string, c Caller, err error, about ...any) {
	b.Logger.InfoContext(ctx, msg, append(about, "audit", true, "person", c.name(), "via", c.via, "error", err)...) //nolint:sloglint // each caller passes a literal
}

// person is the caller, refused when it is a ServiceAccount.
func (b *Inbox) person(r *http.Request) (Identity, error) {
	id, err := b.identify(r)
	if err == nil && isServiceAccount(id.User) {
		return Identity{}, errServiceAccount
	}
	return id, err
}

func isServiceAccount(user string) bool { return strings.HasPrefix(user, "system:serviceaccount:") }

func (b *Inbox) identify(r *http.Request) (Identity, error) {
	id, signedIn := Identity{}, false
	if b.Tokens != nil {
		id, signedIn = b.Tokens.current().identify(r)
	}
	var oidcErr error
	if !signedIn && b.OIDC != nil {
		id, oidcErr = b.OIDC.identify(r)
		signedIn = oidcErr == nil
	}
	if signedIn {
		return b.signedIn(r.Context(), id)
	}
	id, err := b.serviceAccount(r)
	if err == nil {
		return id, nil
	}
	ctx := r.Context()
	// A ServiceAccount's token fails the issuer's check first, so an issuer that is down counts only
	// once the token isn't a ServiceAccount's either (TestAnIssuerOutageIsNotABadToken).
	reason, level := err.Error(), slog.LevelInfo
	switch {
	case r.Header.Get("Authorization") == "":
		reason = "no token"
	case err == errUnauthenticated && (httpx.IssuerDown(oidcErr) || errors.Is(oidcErr, errOIDCNotReady)) && !errors.Is(ctx.Err(), context.Canceled):
		reason, level, err = "issuer", slog.LevelError, oidcErr
	case httpx.Unavailable(err):
		reason, level = "review", slog.LevelError
	}
	b.strangers.Do(reason, func() {
		b.Logger.Log(ctx, level, "caller not identified", "route", r.Pattern, "error", err, "oidc", oidcErr)
	})
	if _, isStatus := errors.AsType[*httpx.StatusError](err); !isStatus {
		trace.SpanFromContext(ctx).RecordError(err)
		err = errUnavailable
	}
	return Identity{}, err
}

// serviceAccount is the ServiceAccount whose token r carries.
func (b *Inbox) serviceAccount(r *http.Request) (Identity, error) {
	token := httpx.BearerToken(r.Header)
	// A ServiceAccount token is a JWT, so a token of any other shape costs no review
	// (TestOnlyAJWTCostsATokenReview).
	if b.TokenReview == nil || strings.Count(token, ".") != 2 {
		return Identity{}, errUnauthenticated
	}
	user, err := b.TokenReview.Review(r.Context(), token)
	if se, ok := errors.AsType[*httpx.StatusError](err); ok && se.Status == http.StatusUnauthorized {
		return Identity{}, errUnauthenticated
	}
	if err != nil {
		return Identity{}, err
	}
	// A TokenReview can also pass a person's token from the API server's own OIDC issuer.
	if !isServiceAccount(user.Username) {
		return Identity{}, errUnauthenticated
	}
	return Identity{User: user.Username, Groups: user.Groups}, nil
}

// Maps says whether the inbox knows people's accounts in system: an OIDC claim holds them, a
// static token names one, or a Person record lists a GitHub ID. While the records aren't
// listed, they count for nothing (TestMapsCountsRecordsWithAGitHubID).
func (b *Inbox) Maps(system string) bool {
	return engine.Maps(system, func(key string) bool {
		if key == engine.GitHubIDAccount && b.People != nil {
			if holds, err := b.People.Holds(context.Background(), v1alpha1.AccountGitHub); err == nil && holds {
				return true
			}
		}
		if b.OIDC != nil && b.OIDC.AccountClaims[key] != "" {
			return true
		}
		if b.Tokens != nil {
			for _, id := range b.Tokens.current() {
				if id.Accounts[key] != "" {
					return true
				}
			}
		}
		return false
	})
}

// Authorize returns the user calling r when the inbox accepts them and allow names them or
// one of their groups. For anyone else it returns the error to send.
func (b *Inbox) Authorize(r *http.Request, allow ir.Policy) (string, error) {
	id, err := b.person(r)
	if err != nil {
		return "", err
	}
	if slices.Contains(allow.Users, id.User) || slices.ContainsFunc(id.Groups, func(g string) bool { return slices.Contains(allow.Groups, g) }) {
		return id.User, nil
	}
	return "", httpx.Error(http.StatusForbidden, "forbidden")
}

// TaskItem is one row in the inbox.
type TaskItem struct {
	ID string `json:"id"`
	engine.TaskSummary
}

// tasksQuery finds the open tasks assigned to id. Values are quoted as in the visibility
// store's SQL dialect, as TestListTasksQuotesNames shows.
func tasksQuery(id Identity) string {
	terms := engine.Assignees([]string{id.User}, id.Groups)
	for i, term := range terms {
		terms[i] = engine.Quote(term)
	}
	return fmt.Sprintf("%s AND %s IN (%s)", openTasks, engine.AssigneesKey.GetName(), strings.Join(terms, ", "))
}

// listTasks answers from one list call. It is a view: respond's validator decides who may
// answer, and a task decided a moment ago stays listed until its workflow closes.
func (b *Inbox) listTasks(w http.ResponseWriter, r *http.Request, id Identity, _ string) error {
	items, err := b.tasks(r.Context(), id, tasksQuery(id))
	if err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"user": Admitted{Identity: id, Source: id.source, SignIn: id.signIn}, "tasks": items})
	return nil
}

// getTask shows one task that listTasks would list, and 404 for any other.
func (b *Inbox) getTask(w http.ResponseWriter, r *http.Request, id Identity, _ string) error {
	items, err := b.tasks(r.Context(), id, tasksQuery(id)+" AND WorkflowId = "+engine.Quote(r.PathValue("id")))
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return httpx.Error(http.StatusNotFound, "no such open task assigned to you")
	}
	httpx.WriteJSON(w, http.StatusOK, items[0])
	return nil
}

// tasks lists the open tasks query matches, less any that excludes id as the initiator.
func (b *Inbox) tasks(ctx context.Context, id Identity, query string) ([]TaskItem, error) {
	running, err := engine.Executions(ctx, b.Temporal, query)
	if err != nil {
		b.Logger.ErrorContext(ctx, "list tasks", "error", err)
		return nil, errUnavailable
	}
	return b.items(ctx, id, running)
}

// items reads the tasks, less any that excludes id as the initiator, or as someone whom nothing
// compares with the initiator. A channel's reader can carry no accounts, so for one only
// the first holds. The reader lists such a task, the chat shows it, and the answer of
// whoever clicks is checked as theirs (TestWhoeverStartedARunOnGitHubMayNotApproveItInSlack in
// internal/slackbridge, TestAReaderListsATaskThatItCanNotCompare).
func (b *Inbox) items(ctx context.Context, id Identity, running []*workflowpb.WorkflowExecutionInfo) ([]TaskItem, error) {
	items := []TaskItem{}
	for _, exec := range running {
		var m engine.TaskMemo
		err := b.memo(ctx, exec, engine.TaskMemoField, &m)
		if ctx.Err() != nil {
			return nil, errUnavailable
		}
		if err != nil {
			b.Logger.WarnContext(ctx, "decode task", "task", exec.Execution.WorkflowId, "responder", id.User, "error", err)
			continue
		}
		starter := engine.Starter{Initiator: m.Initiator, InitiatorSystem: m.InitiatorSystem, InitiatorAccounts: m.InitiatorAccounts}
		if same, known := engine.StartedBy(starter, id.User, id.Accounts, id.chats...); m.ExcludeInitiator && (same || !known && id.source != SourceReader) {
			continue
		}
		items = append(items, TaskItem{ID: exec.Execution.WorkflowId, TaskSummary: m.TaskSummary})
	}
	return items, nil
}

// memo decodes one field of a workflow's memo into out. A memo over the external storage
// threshold is listed as a reference to the bucket, and only DescribeWorkflow resolves it.
func (b *Inbox) memo(ctx context.Context, exec *workflowpb.WorkflowExecutionInfo, field string, out any) error {
	dc := cmp.Or(b.DataConverter, converter.GetDefaultDataConverter())
	if dc.FromPayload(exec.GetMemo().GetFields()[field], out) == nil {
		return nil
	}
	d, err := b.Temporal.DescribeWorkflow(ctx, exec.Execution.WorkflowId, exec.Execution.RunId)
	if err != nil {
		return err
	}
	return d.GetMemoValue(field, out)
}

// maxTaskID is Temporal's default limit on a workflow ID.
const maxTaskID = 1000

type respondRequest struct {
	ID       string     `json:"id"`
	Approved bool       `json:"approved"`
	Answers  [][]string `json:"answers"`
	Reason   string     `json:"reason"`
}

func (b *Inbox) respond(w http.ResponseWriter, r *http.Request, id Identity, via string) (err error) {
	body, err := httpx.ReadBody(w, r, 1<<20, errResponseTooBig)
	if err != nil {
		return err
	}
	var req respondRequest
	if err := json.Unmarshal(body, &req); err != nil || req.ID == "" {
		return httpx.Error(http.StatusBadRequest, "id is required")
	}
	if len(req.ID) > maxTaskID {
		return errNoTask
	}
	trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("kworkflow.task", req.ID))
	defer func() {
		if err != nil {
			b.refused(r.Context(), "answer refused", Person(id, via), err, "task", req.ID)
		}
	}()
	response := engine.Response{
		Responder:       id.User,
		Via:             via,
		Groups:          id.Groups,
		Accounts:        id.Accounts,
		CheckedAccounts: id.chats,
		Approved:        req.Approved,
		Answers:         req.Answers,
		Reason:          req.Reason,
		At:              b.now(),
	}
	if response.Size() > engine.MaxResponseSize {
		return errResponseTooBig
	}
	// Identity comes from authentication, not the request body, as TestRespond shows. An
	// identical retry reuses the update ID and gets the same result. A different response
	// gets a new ID, so on a decided task it is refused rather than told the first decision
	// succeeded.
	content, _ := json.Marshal(req)
	key := id.User
	if via != "" {
		key = via + "\x00" + key
	}
	// The signature names the run, so a later task with the same ID refuses it, as
	// engine's TestASignatureForAnotherTaskIsRefused shows.
	task, err := b.Temporal.DescribeWorkflow(r.Context(), req.ID, "")
	if err == nil && task.WorkflowType.Name != engine.HumanTaskWorkflowName {
		// A run or a conversation gets the answer of an ID that names nothing
		// (TestRespondRevealsNoOtherWorkflow).
		return errNoTask
	}
	var handle client.WorkflowUpdateHandle
	if err == nil {
		handle, err = b.Temporal.UpdateWorkflow(r.Context(), client.UpdateWorkflowOptions{
			WorkflowID:   req.ID,
			RunID:        task.WorkflowExecution.RunID,
			UpdateID:     ids.Short(key + "\x00" + string(content)),
			UpdateName:   engine.RespondUpdate,
			WaitForStage: client.WorkflowUpdateStageCompleted,
			Args:         []any{engine.SignResponse(b.SigningKey, task.WorkflowExecution, response)},
		})
	}
	var decision engine.Decision
	if err == nil {
		err = handle.Get(r.Context(), &decision)
	}
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone && task != nil && b.endedOnMessage(r.Context(), id, task) {
		return httpx.Error(http.StatusConflict, engine.MessageFirst)
	}
	if err != nil {
		se := classify(err)
		if se.Status >= 500 {
			b.Logger.ErrorContext(r.Context(), "respond", "task", req.ID, "responder", id.User, "via", via, "error", err)
		}
		return se
	}
	httpx.WriteJSON(w, http.StatusOK, decision)
	return nil
}

// endedOnMessage says that the task the click was for closed because a message ended it, and that id is
// among the people assigned to it. Others learn no more than that it is over. A task that can't be read isn't one.
func (b *Inbox) endedOnMessage(ctx context.Context, id Identity, task *client.WorkflowExecutionDescription) bool {
	assignees, _ := task.TypedSearchAttributes.GetKeywordList(engine.AssigneesKey)
	terms := engine.Assignees([]string{id.User}, id.Groups)
	if !slices.ContainsFunc(assignees, func(a string) bool { return slices.Contains(terms, a) }) {
		return false
	}
	var d engine.Decision
	return b.Temporal.GetWorkflow(ctx, task.WorkflowExecution.ID, task.WorkflowExecution.RunID).Get(ctx, &d) == nil && d.Replied
}

var errResponseTooBig = httpx.Error(http.StatusRequestEntityTooLarge, fmt.Sprintf("the response is over %d KiB as JSON", engine.MaxResponseSize>>10))

var errNoTask = httpx.Error(http.StatusConflict, "this is already over, or it doesn't exist")

// classify maps a Temporal failure to what the responder is told.
func classify(err error) *httpx.StatusError {
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		switch app.Type() {
		case engine.ErrAlreadyDecided, engine.ErrNothingToInterrupt:
			return httpx.Error(http.StatusConflict, app.Message())
		case engine.ErrIneligible:
			return httpx.Error(http.StatusForbidden, app.Message())
		case engine.ErrInvalidResponse:
			return httpx.Error(http.StatusUnprocessableEntity, app.Message())
		case engine.ErrNoMoreMessages:
			return errNoMoreMessages
		case engine.ErrQueueFull:
			return httpx.Error(http.StatusTooManyRequests, app.Message())
		}
	}
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return errNoTask
	}
	return unconfirmed(err)
}

// errUnanswered is for an update that the inbox sent and gave up on. A worker that comes back can still apply it
// (TestAnAnswerWithoutAWorker), or it is lost (TestAnAnswerWhoseWorkerDies).
var errUnanswered = httpx.Error(http.StatusServiceUnavailable,
	"kworkflow didn't answer in time. What you sent may still go through. Exactly the same answer again, or a message with the same id, counts once")

// unconfirmed is what the sender of an update that failed with err is told.
func unconfirmed(err error) *httpx.StatusError {
	if _, gaveUp := errors.AsType[*client.WorkflowUpdateServiceTimeoutOrCanceledError](err); gaveUp {
		return errUnanswered
	}
	return errUnavailable
}

// RunItem is one row in the runs list.
type RunItem struct {
	ID     string                 `json:"id"`
	Status engine.ExecutionStatus `json:"status"`
	Start  string                 `json:"start"`
	Close  string                 `json:"close,omitempty"`
	// Parent is the ID of the run that called this one.
	Parent string `json:"parent,omitempty"`
	// Thread is where a bridge's person asked for the run, as the bridge named it.
	Thread string `json:"thread,omitempty"`
}

const maxPrefixes = 50

const listTime = "2006-01-02 15:04:05Z"

// ClosedRunsListed is how long GET /v1/runs lists a run after it closes, as
// TestListRunsReadsRunningAndRecentlyClosedRuns shows.
const ClosedRunsListed = 24 * time.Hour

// runsCursorQuery is where one query of the runs list goes on: at Token, or nowhere when Done
// (TestListRunsFollowsACursor).
type runsCursorQuery struct {
	Token []byte `json:"token,omitempty"`
	Done  bool   `json:"done,omitempty"`
}

// runsCursor is what the next page of the runs list needs, as base64 JSON in ?cursor=. ClosedBefore is the
// cutoff of the first page (TestListRunsKeepsTheFirstPagesCutoff). Queries has four entries for each group of
// up to maxPrefixes namespaces, about 1,000 characters in all for a group.
type runsCursor struct {
	V            int               `json:"v"`
	ClosedBefore string            `json:"closedBefore"`
	Queries      []runsCursorQuery `json:"queries"`
}

var errBadCursor = httpx.Error(http.StatusBadRequest, "cursor is invalid")

func encodeRunsCursor(c runsCursor) (string, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// maxCursorAge is how old a cursor's cutoff may be, so that a made-up one can't list runs that finished long ago
// (TestListRunsRefusesAnOldCursor). It leaves an hour to page through the list.
const maxCursorAge = ClosedRunsListed + time.Hour

// decodeRunsCursor reads a ?cursor= value for a list of want queries.
func decodeRunsCursor(value string, want int, now time.Time) (runsCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return runsCursor{}, errBadCursor
	}
	var c runsCursor
	if err := json.Unmarshal(raw, &c); err != nil || c.V != 1 {
		return runsCursor{}, errBadCursor
	}
	before, err := time.Parse(time.RFC3339Nano, c.ClosedBefore)
	if err != nil || now.Sub(before) > maxCursorAge {
		return runsCursor{}, errBadCursor
	}
	if len(c.Queries) != want {
		return runsCursor{}, errBadCursor
	}
	return c, nil
}

// listRuns reads one page of running runs and one page of runs closed in the last day for each
// group of up to maxPrefixes readable namespaces, however many runs Temporal retains, as
// TestListRunsReadsRunningAndRecentlyClosedRuns and TestListRunsPastPrefixLimit show. Runs that
// another run called have pages of their own, so a wave of them can't push out the rest
// (TestAWaveLeavesRoomForOtherRuns). With ?cursor= it reads the next page of each query
// that is not done, and answers with a next cursor while any query is not done
// (TestListRunsFollowsACursor).
func (b *Inbox) listRuns(w http.ResponseWriter, r *http.Request, id Identity, _ string) error {
	filters := []string{""}
	var readable map[string]bool
	if b.Access != nil {
		var err error
		if readable, err = b.Access.readable(r.Context(), id); err != nil {
			b.Logger.ErrorContext(r.Context(), "check namespace access", "user", id.User, "error", err)
			return errUnavailable
		}
		var prefixes []string
		for _, ns := range slices.Sorted(maps.Keys(readable)) {
			if readable[ns] {
				prefixes = append(prefixes, fmt.Sprintf("WorkflowId STARTS_WITH 'run/%s/'", ns))
			}
		}
		filters = nil
		for group := range slices.Chunk(prefixes, maxPrefixes) {
			filters = append(filters, " AND ("+strings.Join(group, " OR ")+")")
		}
	}
	now := b.now()
	closed := now.Add(-ClosedRunsListed).UTC().Format(time.RFC3339Nano)
	states := make([]runsCursorQuery, 4*len(filters))
	if values, ok := r.URL.Query()["cursor"]; ok {
		cursor, err := decodeRunsCursor(values[0], len(states), now)
		if err != nil {
			return err
		}
		closed = cursor.ClosedBefore
		states = cursor.Queries
	}
	all := fmt.Sprintf("WorkflowType = '%s'", engine.RunWorkflowName)
	var queries []string
	for _, filter := range filters {
		queries = append(queries,
			all+" AND ExecutionStatus = 'Running' AND ParentWorkflowId IS NULL"+filter,
			all+" AND ExecutionStatus = 'Running' AND ParentWorkflowId IS NOT NULL"+filter,
			all+" AND CloseTime > '"+closed+"' AND ParentWorkflowId IS NULL"+filter,
			all+" AND CloseTime > '"+closed+"' AND ParentWorkflowId IS NOT NULL"+filter,
		)
	}
	// A run that closes between the two calls is in both pages, so key them by run ID.
	byRun := map[string]*workflowpb.WorkflowExecutionInfo{}
	for i, query := range queries {
		if states[i].Done {
			continue
		}
		resp, err := b.Temporal.ListWorkflow(r.Context(), &workflowservice.ListWorkflowExecutionsRequest{PageSize: 50, Query: query, NextPageToken: states[i].Token})
		if err != nil {
			if len(states[i].Token) > 0 {
				if _, bad := errors.AsType[*serviceerror.InvalidArgument](err); bad {
					return errBadCursor
				}
			}
			b.Logger.ErrorContext(r.Context(), "list runs", "error", err)
			return errUnavailable
		}
		if len(resp.NextPageToken) == 0 {
			states[i] = runsCursorQuery{Done: true}
		} else {
			states[i].Token = resp.NextPageToken
		}
		for _, e := range resp.Executions {
			// A run's workflow ID is run/<namespace>/<trigger>/<event>.
			ns, _, _ := strings.Cut(strings.TrimPrefix(e.Execution.WorkflowId, "run/"), "/")
			if readable == nil || readable[ns] {
				byRun[e.Execution.RunId] = e
			}
		}
	}
	next := ""
	for _, state := range states {
		if !state.Done {
			encoded, err := encodeRunsCursor(runsCursor{V: 1, ClosedBefore: closed, Queries: states})
			if err != nil {
				b.Logger.ErrorContext(r.Context(), "encode runs cursor", "error", err)
				return errUnavailable
			}
			next = encoded
			break
		}
	}
	// Sort here because standard SQL visibility rejects ORDER BY.
	execs := slices.SortedFunc(maps.Values(byRun), func(a, b *workflowpb.WorkflowExecutionInfo) int {
		return cmp.Or(b.StartTime.AsTime().Compare(a.StartTime.AsTime()), strings.Compare(a.Execution.RunId, b.Execution.RunId))
	})
	runs := []RunItem{}
	for _, e := range execs {
		var by engine.RunMemo
		if _, has := e.GetMemo().GetFields()[engine.RunMemoField]; has {
			if err := b.memo(r.Context(), e, engine.RunMemoField, &by); err != nil {
				b.Logger.WarnContext(r.Context(), "decode run", "run", e.Execution.WorkflowId, "error", err)
			}
		}
		item := RunItem{
			ID:     e.Execution.WorkflowId,
			Status: engine.StatusOf(e.Status),
			Start:  e.StartTime.AsTime().Format(listTime),
			Parent: e.GetParentExecution().GetWorkflowId(),
			Thread: by.Thread,
		}
		if e.CloseTime != nil {
			item.Close = e.CloseTime.AsTime().Format(listTime)
		}
		runs = append(runs, item)
	}
	answer := map[string]any{"runs": runs, "truncated": next != ""}
	if next != "" {
		answer["next"] = next
	}
	httpx.WriteJSON(w, http.StatusOK, answer)
	return nil
}

var errNoRun = httpx.Error(http.StatusNotFound, "no such run")

// maxRunTasks is how many of a run's open tasks getRun lists.
const maxRunTasks = 20

// RunDetail is one run as GET /v1/runs/{namespace}/{id} shows it. An open run lists the
// tasks GET /v1/tasks would list the caller, and Truncated says more matched than it lists.
// The current step's Agents leaves out an agent that waits for a person's answer, whoever the
// task is assigned to.
type RunDetail struct {
	engine.RunView
	Tasks     []TaskItem `json:"tasks,omitempty"`
	Truncated bool       `json:"truncated,omitempty"`
	// Thread is as in RunItem.
	Thread string `json:"thread,omitempty"`
	// Elsewhere says that the current step waits for a person on a task the caller may not answer.
	Elsewhere bool `json:"elsewhere,omitempty"`
	// Closing are the approval tasks that the run still waited for and that no list of open tasks has, whoever
	// asks. Such a task just ended, and Decisions may lack it, or it just opened.
	Closing []string `json:"closing,omitempty"`
}

// getRun shows one run in a namespace the caller may read. A run that doesn't exist and one
// the caller may not read are both 404, as TestGetRun shows.
func (b *Inbox) getRun(w http.ResponseWriter, r *http.Request, id Identity, via string) error {
	ns := r.PathValue("namespace")
	if run, ok := strings.CutSuffix(r.PathValue("id"), "/messages"); ok {
		return b.runAnswers(w, r, "run/"+ns+"/"+run, Person(id, via))
	}
	if err := b.checkNamespace(r.Context(), id, ns, errNoRun); err != nil {
		return err
	}
	if run, ok := strings.CutSuffix(r.PathValue("id"), "/documents"); ok {
		return b.runDocuments(w, r, "run/"+ns+"/"+run)
	}
	runID := "run/" + ns + "/" + r.PathValue("id")
	ctx, cancel := context.WithTimeout(r.Context(), engine.ReadTimeout)
	defer cancel()
	v, err := engine.ReadRun(ctx, b.Temporal, runID, time.Time{})
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return errNoRun
	}
	if err != nil {
		b.Logger.ErrorContext(r.Context(), "read run", "namespace", ns, "run", r.PathValue("id"), "error", err)
		return errUnavailable
	}
	// Failure messages can quote step data, which only server.codecAccess may read decrypted.
	v.Failure = ""
	run := RunDetail{RunView: v, Thread: v.AskedIn}
	if v.Close == nil {
		if err := b.readTasks(ctx, id, &run); err != nil {
			return err
		}
		if err := engine.ReadToolCalls(ctx, b.Temporal, &run.RunView); err != nil {
			b.Logger.WarnContext(ctx, "read the tool calls of a run's agents", "run", run.ID, "error", err)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, run)
	return nil
}

// runDocuments shows the documents of run runID with the texts it keeps. The caller may read the run's namespace,
// which getRun checked (TestRunDocumentsAreForWhoeverMayReadTheRun).
func (b *Inbox) runDocuments(w http.ResponseWriter, r *http.Request, runID string) error {
	ctx, cancel := context.WithTimeout(r.Context(), engine.ReadTimeout)
	defer cancel()
	docs, err := engine.ReadDocuments(ctx, b.Temporal, runID)
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return errNoRun
	}
	if err != nil {
		b.Logger.ErrorContext(ctx, "read the documents of a run", "run", runID, "error", err)
		return errUnavailable
	}
	docs = append([]engine.RunDocument{}, docs...)
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("kworkflow.documents", len(docs)))
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"documents": docs})
	return nil
}

// readTasks sets run's first maxRunTasks tasks that GET /v1/tasks would list id, whether there are
// more, which of its agents wait for a person, and which approvals the run waits for that aren't open.
// One query answers all of it, because each poll of a Slack thread reads its run (TestGetRun).
func (b *Inbox) readTasks(ctx context.Context, id Identity, run *RunDetail) error {
	open, current, err := engine.ReadAsked(ctx, b.Temporal, &run.RunView)
	if err != nil {
		b.Logger.ErrorContext(ctx, "list the tasks of a run", "run", run.ID, "error", err)
		return errUnavailable
	}
	run.Closing = run.Unlisted(open)
	terms := engine.Assignees([]string{id.User}, id.Groups)
	assigned := slices.DeleteFunc(open, func(e *workflowpb.WorkflowExecutionInfo) bool {
		var assignees []string
		_ = converter.GetDefaultDataConverter().FromPayload(e.GetSearchAttributes().GetIndexedFields()[engine.AssigneesKey.GetName()], &assignees)
		return !slices.ContainsFunc(assignees, func(a string) bool { return slices.Contains(terms, a) })
	})
	tasks, err := b.items(ctx, id, assigned)
	if err != nil {
		return err
	}
	run.Elsewhere = slices.ContainsFunc(current, func(id string) bool {
		return !slices.ContainsFunc(tasks, func(t TaskItem) bool { return t.ID == id })
	})
	run.Tasks, run.Truncated = firstTasks(tasks)
	return nil
}

func firstTasks(tasks []TaskItem) (first []TaskItem, more bool) {
	slices.SortFunc(tasks, func(a, b TaskItem) int { return strings.Compare(a.ID, b.ID) })
	return tasks[:min(len(tasks), maxRunTasks)], len(tasks) > maxRunTasks
}

// tasksUnder lists the first maxRunTasks tasks GET /v1/tasks would list id under a
// conversation, and says whether there are more.
func (b *Inbox) tasksUnder(ctx context.Context, id Identity, workflowID string) (tasks []TaskItem, more bool, err error) {
	tasks, err = b.tasks(ctx, id, tasksQuery(id)+" AND WorkflowId STARTS_WITH "+engine.Quote(workflowID+"/"))
	if err != nil {
		return nil, false, err
	}
	tasks, more = firstTasks(tasks)
	return tasks, more, nil
}
