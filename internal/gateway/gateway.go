// Package gateway accepts events and turns each one into a single durable dispatch.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/singleflight"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	defaultMaxBody = 1 << 20
	// maxBodyLimit is the CRD's maximum of maxBodyBytes. A source stored before the CRD had
	// one can ask for more, and any sender can make the server read a body before it is
	// authenticated (TestMaxBodyBytesHasACeiling).
	maxBodyLimit  = 25 << 20
	acceptTimeout = 8 * time.Second
	// evalTimeout is the time one event's expressions share: every trigger's filter and
	// inputs, then the correlation keys. API reads and the durable start don't count
	// against it, as TestSlowWorkflowReadsAreNotChargedToExpressions shows.
	evalTimeout = acceptTimeout / 2
)

var (
	meter            = metrics.Provider().Meter("kworkflow")
	events, _        = meter.Int64Counter("kw_events_total", metric.WithDescription("Events by outcome."))
	acceptSeconds, _ = meter.Float64Histogram("kw_event_accept_seconds", metric.WithUnit("s"), metric.WithDescription("Time to the durable start of an accepted or duplicate event."))
	skips, _         = meter.Int64Counter("kw_trigger_skips_total", metric.WithDescription("Triggers an event started no run for, other than by their filter, by reason."))
)

// Starter is the part of the Temporal client the gateway needs.
type Starter interface {
	ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
}

// Gateway serves event ingress.
type Gateway struct {
	Kube ctrlclient.Reader
	// Cache, when set, is an informer cache that EventSources, WorkflowTriggers and
	// Workflows are read from, with the exceptions in triggers and definition.
	Cache    ctrlclient.Reader
	Temporal Starter
	// Callers, when set, lets Kubernetes identities send to direct sources.
	Callers callerCheck
	// Maps says whether the inbox knows people's accounts in a system. Nil knows none.
	Maps              func(system string) bool
	Logger            *slog.Logger
	SessionIdleBudget time.Duration

	// refusals bounds the log lines about refused events, because anyone can send one.
	refusals httpx.Lines

	once sync.Once
	// keys holds each source's Secret data, or the error that says the Secret is missing or
	// not shared, for keyTTL, and any other error for errTTL (TestKeptSecretKeysExpire,
	// TestAnUnreadableSecretIsKept).
	keys *cache.LRUExpireCache
	// reads merges concurrent reads of one source's Secret into one
	// (TestConcurrentRequestsReadTheSecretOnce).
	reads singleflight.Group
}

const (
	keyTTL  = 10 * time.Second
	errTTL  = time.Second
	maxKeys = 1024
)

// Routes registers the gateway's handlers.
func (g *Gateway) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /hooks/{namespace}/{source}", g.handle(webhookSource))
	mux.HandleFunc("POST /v1/events/{namespace}/{source}", g.handle(directSource))
}

// Event is the normalized CloudEvents form that filters and inputs see.
type Event struct {
	ID        string
	Source    string
	Type      string
	Subject   string
	Initiator string
	// InitiatorAccounts is the initiator's GitHub user ID as engine.AccountIDs gives it, or nil.
	InitiatorAccounts []string
	// InitiatorSystem is the system the gateway verified Initiator in, or empty when the
	// sender chose it.
	InitiatorSystem string
	Data            any
}

// data is the event as filters and inputs see it, under the name event.
func (e Event) data() map[string]any {
	return map[string]any{
		"id":      e.ID,
		"source":  e.Source,
		"type":    e.Type,
		"subject": e.Subject,
		"data":    e.Data,
	}
}

func (g *Gateway) handle(kind sourceKind) http.HandlerFunc {
	return httpx.Handler(g.Logger, func(w http.ResponseWriter, r *http.Request) error {
		start := time.Now()
		ctx, cancel := context.WithTimeout(r.Context(), acceptTimeout)
		defer cancel()
		var src v1alpha1.EventSource
		sources := g.Kube
		if g.Cache != nil {
			sources = g.Cache
		}
		if err := sources.Get(ctx, ctrlclient.ObjectKey{Namespace: r.PathValue("namespace"), Name: r.PathValue("source")}, &src); err != nil {
			if apierrors.IsNotFound(err) {
				err = httpx.Error(http.StatusNotFound, "unknown event source")
			}
			err = unlessHungUp(r.Context(), err)
			// Anyone can post to any path, so a path names a series only once its source is found.
			record(r.Context(), "", "", outcomeLabel(nil, err), err, start)
			return g.refused(r, "", "", err)
		}
		var result *Result
		err := httpx.Recover(r.Context(), g.Logger, func() (err error) {
			result, err = g.accept(w, r, &src, kind)
			return unlessHungUp(r.Context(), err)
		})
		record(r.Context(), src.Namespace, src.Name, outcomeLabel(result, err), err, start)
		if err != nil {
			return g.refused(r, src.Namespace, src.Name, err)
		}
		httpx.WriteJSON(w, result.Outcome.status(), result)
		return nil
	})
}

var errHungUp = httpx.TryLater("the sender hung up")

// unlessHungUp returns err, or errHungUp for a failure after the sender hung up. Anyone can hang up,
// and an unavailable event fires an alert (TestAnEventThatIsNotAcceptedSaysWhy).
func unlessHungUp(ctx context.Context, err error) error {
	if httpx.Unavailable(err) && errors.Is(ctx.Err(), context.Canceled) {
		return errHungUp
	}
	return err
}

// refused logs why an event wasn't accepted and returns the answer for its sender. httpx.Recover
// logged a panic.
func (g *Gateway) refused(r *http.Request, ns, source string, err error) error {
	if errors.Is(err, httpx.ErrPanic) {
		return err
	}
	_, isStatus := errors.AsType[*httpx.StatusError](err)
	level := slog.LevelInfo
	switch {
	case !isStatus:
		level = slog.LevelError
	case httpx.Unavailable(err):
		level = slog.LevelWarn
	}
	path, reason := r.URL.Path, reasonOf(err)
	g.refusals.Do(reason, func() {
		g.Logger.Log(r.Context(), level, "event refused", "namespace", ns, "source", source, "path", path[:min(len(path), 200)], "reason", reason, "error", err)
	})
	if !isStatus {
		trace.SpanFromContext(r.Context()).RecordError(err)
		return httpx.ErrUnavailable
	}
	return err
}

// reasonOf is why an event wasn't accepted, for kw_events_total and the event's span.
func reasonOf(err error) string {
	switch {
	case err == nil:
		return ""
	case err == errUnknownKey:
		return "unknown_key"
	case err == errHungUp:
		return "canceled"
	case outage(err):
		return "outage"
	case httpx.Unavailable(err):
		return "error"
	}
	se, _ := errors.AsType[*httpx.StatusError](err)
	switch se.Status {
	case http.StatusUnauthorized:
		return "unauthenticated"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "unknown_source"
	case http.StatusRequestTimeout:
		return "timeout"
	case http.StatusRequestEntityTooLarge:
		return "too_large"
	case http.StatusServiceUnavailable:
		return "limited"
	}
	return "invalid"
}

// record counts an event by outcome and by the reason err gives, times it if it reached a durable
// start, and names the source, outcome and reason on the event's span. An unavailable outcome also
// sets the span's status to error.
func record(ctx context.Context, ns, source string, outcome Outcome, err error, start time.Time) {
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("kworkflow.namespace", ns), attribute.String("kworkflow.event_source", source),
		attribute.String("kworkflow.event.outcome", string(outcome)), attribute.String("kworkflow.event.reason", reasonOf(err)))
	if outcome == OutcomeUnavailable {
		span.SetStatus(codes.Error, "the event was not accepted, and the sender retries it")
	}
	where := metric.WithAttributes(attribute.String("namespace", ns), attribute.String("source", source))
	count(ctx, 1, ns, source, outcome, reasonOf(err))
	if outcome == OutcomeAccepted || outcome == OutcomeDuplicate {
		acceptSeconds.Record(ctx, time.Since(start).Seconds(), where)
	}
}

func count(ctx context.Context, n int64, ns, source string, outcome Outcome, reason string) {
	events.Add(ctx, n, metric.WithAttributes(attribute.String("namespace", ns), attribute.String("source", source),
		attribute.String("outcome", string(outcome)), attribute.String("reason", reason)))
}

// outcomeLabel is what kw_events_total records for an event: its Outcome, or rejected
// and unavailable by the status the sender gets. A 503 that callers alone can cause is rejected,
// because unavailable fires an alert (TestAnUnknownKeyIDGetsA503WithoutAnAlert).
func outcomeLabel(result *Result, err error) Outcome {
	switch {
	case err == nil:
		return result.Outcome
	case httpx.Unavailable(err):
		return OutcomeUnavailable
	}
	return OutcomeRejected
}

// Result tells the sender what happened to an event. Targets are the runs it starts, and
// Mailboxes the correlation keys it reaches.
type Result struct {
	Outcome   Outcome  `json:"outcome"`
	EventID   string   `json:"eventId"`
	Targets   []string `json:"targets,omitempty"`
	Mailboxes []string `json:"mailboxes,omitempty"`
}

// Outcome is what happened to an event.
type Outcome string

const (
	OutcomeAccepted  Outcome = "accepted"
	OutcomeDuplicate Outcome = "duplicate"
	// OutcomeNoMatch means no trigger matched and no correlation key had a value. It is
	// reported, not silent, so a misconfigured trigger can't look like success.
	OutcomeNoMatch Outcome = "noMatch"
	// OutcomeRejected and OutcomeUnavailable are only counted: the sender gets an error.
	OutcomeRejected    Outcome = "rejected"
	OutcomeUnavailable Outcome = "unavailable"
	// OutcomeDeadLettered and OutcomeDropped are a broker's message that starts nothing and isn't
	// delivered again. A dropped one had no dead-letter subject or topic to go to.
	OutcomeDeadLettered Outcome = "dead_lettered"
	OutcomeDropped      Outcome = "dropped"
)

func (o Outcome) status() int {
	if o == OutcomeAccepted {
		return http.StatusAccepted
	}
	return http.StatusOK
}

func (g *Gateway) accept(w http.ResponseWriter, r *http.Request, src *v1alpha1.EventSource, kind sourceKind) (*Result, error) {
	in, err := kind(src)
	if err != nil {
		return nil, err
	}
	maxBody := int64(defaultMaxBody)
	if src.Spec.Webhook != nil && src.Spec.Webhook.MaxBodyBytes > 0 {
		maxBody = min(src.Spec.Webhook.MaxBodyBytes, maxBodyLimit)
	}
	body, err := httpx.ReadBody(w, r, maxBody, httpx.Error(http.StatusRequestEntityTooLarge, "body too large"))
	if err != nil {
		return nil, err
	}
	// Answer within typical sender timeouts, so an outage gets a 503 and not a hang. A slow
	// body doesn't count against it, because a sender must not cause an outage's 503
	// (TestASlowBodyIsNotAnOutage).
	ctx, cancel := context.WithTimeout(r.Context(), acceptTimeout)
	defer cancel()
	var keys [][]byte
	if in.secret != nil {
		if keys, err = g.secrets(ctx, src, *in.secret, in.key); err != nil {
			return nil, err
		}
	}
	// The body is read and size-checked, then authenticated, then parsed, so a refused
	// sender learns nothing about how its body would parse.
	var caller string
	err = in.auth(r.Header, keys, body)
	if err == errBadToken && g.Callers != nil {
		caller, err = g.Callers.authorize(ctx, httpx.BearerToken(r.Header), src)
	}
	if err != nil {
		return nil, err
	}
	ev, err := in.parse(r.Header, body, caller)
	if err != nil {
		return nil, err
	}
	return g.dispatch(ctx, src, ev)
}

// consume parses and dispatches one message from a broker. A panic is an error of that message, so
// it doesn't stop the server (TestAPanicOnAMessageRedeliversIt).
func (g *Gateway) consume(ctx context.Context, logger *slog.Logger, src *v1alpha1.EventSource, parse func() (Event, error)) (result *Result, err error) {
	ctx, cancel := context.WithTimeout(ctx, acceptTimeout)
	defer cancel()
	err = httpx.Recover(ctx, logger, func() error {
		ev, err := parse()
		if err != nil {
			return err
		}
		result, err = g.dispatch(ctx, src, ev)
		return err
	})
	if err != nil {
		trace.SpanFromContext(ctx).RecordError(err)
	}
	return result, err
}

// dispatch matches an event to the source's triggers and correlation keys and makes the
// one durable start.
func (g *Gateway) dispatch(ctx context.Context, src *v1alpha1.EventSource, ev Event) (*Result, error) {
	ns, name := src.Namespace, src.Name
	shares := &shares{remaining: evalTimeout}
	if src.Spec.Correlation != nil {
		shares.left = 1
	}
	in := engine.DispatchInput{
		EventID:           ev.ID,
		Event:             ev.data(),
		Initiator:         ev.Initiator,
		InitiatorAccounts: ev.InitiatorAccounts,
		InitiatorSystem:   ev.InitiatorSystem,
		InitiatorUnmapped: ev.InitiatorSystem == "" || g.Maps == nil || !g.Maps(ev.InitiatorSystem),
	}
	misses, err := g.match(ctx, shares, ns, name, ev, &in)
	if err != nil {
		return nil, err
	}
	in.Mailboxes, in.Retention = g.mailboxes(ctx, shares, src, ev)
	if err := g.pastDeadline(ctx, shares, ns, name, ev.ID); err != nil {
		return nil, err
	}
	if len(in.Targets) == 0 && len(in.Mailboxes) == 0 {
		g.Logger.InfoContext(ctx, "event matched no trigger", "namespace", ns, "source", name, "event", ev.ID, "type", ev.Type,
			"filtered", first(misses.filtered), "failed", first(misses.failed), "suspended", first(misses.suspended), "correlation_keys", correlationKeys(src))
		return &Result{Outcome: OutcomeNoMatch, EventID: ev.ID}, nil
	}
	if err := g.checkLanes(ctx, ns, name, ev.ID, &in); err != nil {
		return nil, err
	}

	// One durable start per event. Accepting it means every target and mailbox will be
	// attempted, so a partial fan-out can't happen here, and the ack doesn't slow as they grow.
	res := &Result{Outcome: OutcomeAccepted, EventID: ev.ID}
	for _, t := range in.Targets {
		res.Targets = append(res.Targets, t.WorkflowID)
	}
	for _, k := range in.Mailboxes {
		res.Mailboxes = append(res.Mailboxes, k.ID())
	}
	_, err = g.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       fmt.Sprintf("evt/%s/%s/%s", ns, name, ids.Short(ev.ID)),
		TaskQueue:                                engine.TaskQueue,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, engine.DispatchWorkflowName, in)
	if _, ok := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); ok {
		res.Outcome = OutcomeDuplicate
		return res, nil
	}
	if err != nil {
		return nil, err
	}
	return res, nil
}

// pastDeadline returns ctx's error, or a 503 when the accept deadline ran out after the
// event's expressions used up their share of evalTimeout. match calls it when ctx ends,
// and dispatch calls it after the correlation keys. The 503 isn't an outage, because the
// event fails the same way on every delivery, so a consumer dead-letters it on delivery
// maxDeliver. A shutdown stays an outage (TestTheAcceptDeadlineIsNotAnOutage). So does a
// Kubernetes read that hangs or answers at the deadline, because the expressions still
// had time left (TestASlowKubernetesReadIsAnOutage).
func (g *Gateway) pastDeadline(ctx context.Context, shares *shares, ns, source, event string) error {
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) || shares.remaining > 0 {
		return ctx.Err()
	}
	g.Logger.ErrorContext(ctx, "event refused: it ran past the accept deadline before the start", "namespace", ns, "source", source, "event", event)
	return httpx.Error(http.StatusServiceUnavailable, "the event ran past the accept deadline")
}

// checkLanes refuses an event that would send a lane more than engine.LaneBurstBytes,
// since its signals could push the lane's history past Temporal's limit.
func (g *Gateway) checkLanes(ctx context.Context, ns, source, event string, in *engine.DispatchInput) error {
	var err error
	for k, n := range in.LaneBytes() {
		if n > engine.LaneBurstBytes {
			g.Logger.ErrorContext(ctx, "event refused: its runs would overfill a concurrency lane",
				"namespace", ns, "source", source, "event", event, "group", k.Group, "key", k.Key, "bytes", n, "limit", engine.LaneBurstBytes)
			err = httpx.Error(http.StatusServiceUnavailable, "the event's runs would overfill a concurrency lane")
		}
	}
	return err
}

// shares divides one event's evalTimeout among the evaluations left to run, and time a
// cheap one leaves goes to the rest. A deadline stops a slow filter at its share, and the
// triggers after it keep theirs (TestSlowTriggersDoNotStarveTheHealthyOne).
// A call the deadline can't stop, such as matches on a long string, overruns its share,
// and the overrun comes out of the shares after it (TestAnOverrunShrinksTheSharesAfterIt).
type shares struct {
	remaining time.Duration
	left      int
}

// next is the budget of the next evaluation: an equal share of the time left. done ends
// it and charges the time it ran.
func (s *shares) next(ctx context.Context) (b *expr.Budget, done func()) {
	share := s.remaining / time.Duration(max(s.left, 1))
	s.left--
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, share)
	return expr.NewBudget(ctx), func() {
		cancel()
		s.remaining -= time.Since(start)
	}
}

// mailboxes evaluates the source's correlation keys against the event, under one budget,
// and returns the mailbox of each key value and the source's retention.
func (g *Gateway) mailboxes(ctx context.Context, shares *shares, src *v1alpha1.EventSource, ev Event) ([]engine.MailboxKey, time.Duration) {
	if src.Spec.Correlation == nil {
		return nil, 0
	}
	logger := g.Logger.With("namespace", src.Namespace, "source", src.Name, "event", ev.ID)
	corr, bad := compiler.CompileCorrelation(src.Spec.Correlation)
	for key, err := range bad {
		logger.ErrorContext(ctx, "correlation key skipped", "key", key, "error", err)
	}
	vars := map[string]any{"event": ev.data()}
	b, done := shares.next(ctx)
	defer done()
	var out []engine.MailboxKey
	for _, key := range slices.Sorted(maps.Keys(corr.Keys)) {
		v, err := b.Value(corr.Keys[key], vars)
		if errors.Is(err, context.DeadlineExceeded) {
			logger.ErrorContext(ctx, "correlation key skipped: its expression ran past the deadline", "key", key, "error", err)
			continue
		}
		if err != nil {
			logger.DebugContext(ctx, "event has no correlation key", "key", key, "error", err)
			continue
		}
		values, more := keyValues(v)
		if more {
			logger.WarnContext(ctx, "correlation key has too many values, the rest are dropped", "key", key, "max", maxKeyValues)
		}
		for _, value := range values {
			out = append(out, engine.MailboxKey{Namespace: src.Namespace, Source: src.Name, Key: key, Value: value})
		}
	}
	return out, corr.Retention
}

// maxKeyValues caps the values one key takes from one event, so a long list in a signed
// payload can't fan one event out to thousands of mailboxes.
const maxKeyValues = 10

// keyValues is one value for a scalar and one per element for a list, without empty or
// repeated values, and at most maxKeyValues of them. more reports that values were left out.
func keyValues(v any) (out []string, more bool) {
	list, ok := v.([]any)
	if !ok {
		list = []any{v}
	}
	for _, x := range list {
		s := expr.Format(x)
		if s == "" || slices.Contains(out, s) {
			continue
		}
		if len(out) == maxKeyValues {
			return out, true
		}
		out = append(out, s)
	}
	return out, false
}

// misses names the source's triggers that started no run for an event: those whose filter said no,
// those that failed, each with a line of its own, and those that are suspended.
type misses struct{ filtered, failed, suspended []string }

// first keeps a log line about a source with many triggers short.
func first(names []string) []string { return names[:min(len(names), 20)] }

func correlationKeys(src *v1alpha1.EventSource) []string {
	if src.Spec.Correlation == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(src.Spec.Correlation.Keys))
}

// match adds to in the runs the event starts, and names the triggers that start none.
func (g *Gateway) match(ctx context.Context, shares *shares, ns, source string, ev Event, in *engine.DispatchInput) (misses misses, err error) {
	triggers, err := g.triggers(ctx, ns, source)
	if err != nil {
		return misses, err
	}
	var listening []listener
	for i := range triggers {
		switch t := &triggers[i]; {
		case !listens(t, source):
		case t.Spec.Suspend:
			misses.suspended = append(misses.suspended, t.Name)
		default:
			l := g.listener(ctx, t)
			if ctx.Err() != nil {
				return misses, g.pastDeadline(ctx, shares, ns, source, ev.ID)
			}
			if l.err == nil {
				shares.left++
			}
			listening = append(listening, l)
		}
	}
	for _, l := range listening {
		t := l.trigger
		logger := g.Logger.With("namespace", ns, "trigger", t.Name, "source", source, "event", ev.ID)
		target, def, err := g.target(ctx, shares, ns, source, l, ev)
		switch {
		case ctx.Err() != nil:
			return misses, g.pastDeadline(ctx, shares, ns, source, ev.ID)
		case errors.Is(err, context.DeadlineExceeded):
			// Not a 503: the event makes one durable start, so a retry would hold
			// every trigger back, and a redelivery after the start is a duplicate.
			logger.ErrorContext(ctx, "trigger skipped: its expressions ran past the deadline", "error", err)
			countSkip(ctx, ns, source, "deadline")
			misses.failed = append(misses.failed, t.Name)
		case errors.Is(err, errFilterFailed):
			// A filter that fails on an event is a non-match, as the event may have
			// another type's shape, and one trigger's non-match must not fail the
			// event for the others.
			logger.WarnContext(ctx, "trigger filter failed", "error", err)
			misses.failed = append(misses.failed, t.Name)
		case err != nil:
			logger.ErrorContext(ctx, "trigger skipped", "error", err)
			countSkip(ctx, ns, source, "error")
			misses.failed = append(misses.failed, t.Name)
		case target == nil:
			misses.filtered = append(misses.filtered, t.Name)
		default:
			in.Add(*target, *def)
		}
	}
	return misses, nil
}

func countSkip(ctx context.Context, ns, source, reason string) {
	skips.Add(ctx, 1, metric.WithAttributes(attribute.String("namespace", ns), attribute.String("source", source), attribute.String("reason", reason)))
}

// errFilterFailed is a filter that failed on the event.
var errFilterFailed = errors.New("filter failed on the event")

// listener is a compiled trigger on the event's source, or the err that keeps it from starting
// a run. One with an err takes no share (TestBrokenTriggersTakeNoShare).
type listener struct {
	trigger *v1alpha1.WorkflowTrigger
	trig    *ir.Trigger
	// def is set when trig has no filter. The Workflow of one with a filter is read only for an
	// event the filter keeps, so a broken one is reported only for the events it misses.
	def *ir.Definition
	err error
}

func (g *Gateway) listener(ctx context.Context, t *v1alpha1.WorkflowTrigger) listener {
	l := listener{trigger: t}
	if l.trig, l.err = compiler.CompileTrigger(t); l.err == nil && l.trig.Filter == "" {
		l.def, l.err = g.definition(ctx, t)
	}
	return l
}

// target is the run l starts for the event and the Definition it runs, or nil when its
// filter says no. A filter takes one share, and when it keeps the event, the inputs and
// concurrency key take a second one after the Workflow read. Without a filter they take the
// first.
func (g *Gateway) target(ctx context.Context, shares *shares, ns, source string, l listener, ev Event) (*engine.Target, *ir.Definition, error) {
	if l.err != nil {
		return nil, nil, l.err
	}
	t, trig, def := l.trigger, l.trig, l.def
	if trig.Filter != "" {
		keep, err := keeps(ctx, shares, trig.Filter, ev)
		if err != nil || !keep {
			return nil, nil, err
		}
		if def, err = g.definition(ctx, t); err != nil {
			return nil, nil, err
		}
		shares.left++
	}
	b, done := shares.next(ctx)
	defer done()
	run, err := engine.NewRun(b, trig, def, ev.data())
	if err != nil {
		return nil, nil, err
	}
	target := &engine.Target{Trigger: t.Name, WorkflowID: engine.EventRunID(ns, t.Name, source, ev.ID), Input: run.Input}
	if c := trig.Concurrency; c != nil {
		key, err := engine.LaneKeyOf(b, c.Key, map[string]any{"event": ev.data()})
		if err != nil {
			return nil, nil, fmt.Errorf("concurrency.key: %w", err)
		}
		target.Lane = &engine.Lane{Namespace: ns, Group: c.Group, Key: key, Policy: c.Policy}
	}
	return target, def, nil
}

// keeps reports whether filter keeps the event, under the trigger's first share.
func keeps(ctx context.Context, shares *shares, filter string, ev Event) (bool, error) {
	b, done := shares.next(ctx)
	defer done()
	keep, err := b.Bool(filter, map[string]any{"event": ev.data()})
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("%w: %w", errFilterFailed, err)
	}
	return keep, err
}

func listens(t *v1alpha1.WorkflowTrigger, source string) bool {
	for _, s := range t.Spec.Sources {
		if s.EventSourceRef != nil && s.EventSourceRef.Name == source {
			return true
		}
	}
	return false
}

func (g *Gateway) secrets(ctx context.Context, src *v1alpha1.EventSource, ref v1alpha1.SecretRef, decode func([]byte) ([]byte, error)) ([][]byte, error) {
	g.once.Do(func() {
		if g.keys == nil {
			g.keys = cache.NewLRUExpireCache(maxKeys)
		}
	})
	key := src.Namespace + "/" + src.Name + "/" + ref.Name
	cached, ok := g.keys.Get(key)
	if !ok {
		cached, _, _ = g.reads.Do(key, func() (any, error) {
			if v, ok := g.keys.Get(key); ok {
				return v, nil
			}
			// The read outlives a caller that hangs up, because other callers wait on it.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), acceptTimeout)
			defer cancel()
			data, err := g.credentials(ctx, src, ref.Name)
			if err == nil {
				g.keys.Add(key, data, keyTTL)
				return data, nil
			}
			ttl := errTTL
			if apierrors.IsNotFound(err) || errors.Is(err, errNotShared) {
				ttl = keyTTL
			}
			g.keys.Add(key, err, ttl)
			return err, nil
		})
	}
	if err, ok := cached.(error); ok {
		return nil, err
	}
	data := cached.(map[string][]byte)
	var keys [][]byte
	for _, k := range ref.Keys {
		v, ok := data[k]
		if !ok || len(v) == 0 {
			continue
		}
		if decode != nil {
			var err error
			if v, err = decode(v); err != nil {
				return nil, fmt.Errorf("secret %s key %s: %w", ref.Name, k, err)
			}
		}
		keys = append(keys, v)
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("secret %s has none of the configured keys", ref.Name)
	}
	return keys, nil
}

func startMessage(ctx context.Context, system string) (context.Context, trace.Span) {
	return otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/gateway").Start(ctx, system+" message", trace.WithSpanKind(trace.SpanKindConsumer))
}
