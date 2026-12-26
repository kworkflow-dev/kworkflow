// Package intake takes what chat bridges tell the server, and gives it to the workflows of the threads. A
// bridge has no access to Temporal, so this decides which bridge may say what, and what starts a workflow.
package intake

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"golang.org/x/time/rate"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/thread"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	// EventsPath takes a chat.Event, and RunsPath an Opening.
	EventsPath = "/v1/chat/events"
	RunsPath   = "/v1/chat/runs"

	// maxEvent is the most that a thread's workflow takes.
	maxEvent = 128 << 10
	// maxID is Temporal's limit on a workflow's ID.
	maxID = 1000
	// maxUser is the longest name that the inbox lets a bridge act for.
	maxUser = 1024
	// storeFor is how long Temporal has to take an event. A bridge gives up sooner.
	storeFor = 10 * time.Second

	// callsPerSec and callBurst bound one bridge's calls.
	callsPerSec = 50
	callBurst   = 100
	// strangerEvery and strangerBurst bound the threads that people whom a bridge acts for nobody as can
	// start through it.
	strangerEvery = 6 * time.Second
	strangerBurst = 20
)

var events, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_chat_events_total",
	metric.WithDescription("What chat bridges told the server, by kind, outcome and reason."))

// Opening asks for the thread of a run in the channel at Place, or in the thread there where somebody asked
// for the run.
type Opening struct {
	Run   string     `json:"run"`
	Place chat.Place `json:"place"`
}

// Outcome is what became of an event that the server took. Stored false means that the event is for
// nobody, for Reason, and that the bridge needn't send it again.
type Outcome struct {
	Stored bool   `json:"stored"`
	Reason string `json:"reason,omitempty"`
}

// Handler takes events and openings.
type Handler struct {
	Callers callers
	Grants  grants
	Threads thread.Threads
	Logger  *slog.Logger

	mu     sync.Mutex
	limits map[string]*limits
}

// callers says which ServiceAccount calls. *inbox.Inbox does.
type callers interface {
	ServiceAccount(r *http.Request) (inbox.Identity, error)
}

// grants says what a bridge may do. *inbox.Impersonators does.
type grants interface {
	MayReport(ctx context.Context, bridge inbox.Identity, channel string) (bool, error)
	MayActFor(ctx context.Context, bridge inbox.Identity, user string) (bool, error)
}

type limits struct{ calls, strangers *rate.Limiter }

var (
	errInvalid  = httpx.Error(http.StatusBadRequest, "the body must be an event of a person in a chat thread, or a run and its place")
	errTooLarge = httpx.Error(http.StatusRequestEntityTooLarge, "the event is over 128 KiB")
	errChannel  = httpx.Error(http.StatusForbidden, "not allowed to speak for this channel")
	errPerson   = httpx.Error(http.StatusForbidden, "not allowed to act for this person")
	errNoRun    = httpx.Error(http.StatusNotFound, "no such run")
	errTooMany  = httpx.Error(http.StatusTooManyRequests, "too many calls")
)

// Routes registers the handlers.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+EventsPath, httpx.Handler(h.Logger, h.takeEvent))
	mux.HandleFunc("POST "+RunsPath, httpx.Handler(h.Logger, h.openRun))
}

// read decodes r's body into v, which a ServiceAccount sent.
func (h *Handler) read(w http.ResponseWriter, r *http.Request, v any) (inbox.Identity, error) {
	bridge, err := h.Callers.ServiceAccount(r)
	if err != nil {
		return bridge, err
	}
	body, err := httpx.ReadBody(w, r, maxEvent, errTooLarge)
	if err == nil && json.Unmarshal(body, v) != nil {
		err = errInvalid
	}
	return bridge, err
}

// admit refuses a bridge that calls too often, and one that doesn't serve the channel of p.
func (h *Handler) admit(ctx context.Context, bridge inbox.Identity, p chat.Place, direct bool) error {
	if p.Service == "" || p.Workspace == "" || p.Channel == "" || len(thread.ID(p)) > maxID {
		return errInvalid
	}
	if !h.limitsOf(bridge).calls.Allow() {
		return errTooMany
	}
	ok, err := h.Grants.MayReport(ctx, bridge, p.Service+"/"+p.Channel)
	if err == nil && !ok && direct {
		// Nobody can list the channels of direct messages before they begin.
		ok, err = h.Grants.MayReport(ctx, bridge, p.Service+"/direct")
	}
	if err == nil && !ok {
		err = errChannel
	}
	return err
}

func (h *Handler) limitsOf(bridge inbox.Identity) *limits {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.limits == nil {
		h.limits = map[string]*limits{}
	}
	l := h.limits[bridge.User]
	if l == nil {
		l = &limits{rate.NewLimiter(callsPerSec, callBurst), rate.NewLimiter(rate.Every(strangerEvery), strangerBurst)}
		h.limits[bridge.User] = l
	}
	return l
}

func (h *Handler) takeEvent(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), storeFor)
	defer cancel()
	ctx, span := otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/chat/intake").Start(ctx, "chat event")
	defer span.End()
	var e chat.Event
	bridge, err := h.read(w, r, &e)
	reason := ""
	if err == nil {
		reason, err = h.deliver(ctx, bridge, e)
	}
	kind, outcome := string(e.Kind), "stored"
	if !slices.Contains(kinds, e.Kind) {
		kind = "unknown"
	}
	if errors.Is(err, errInvalid) {
		// Anyone's ServiceAccount can send this much to the log.
		e.Place, e.Message.ID = chat.Place{}, ""
	}
	refused, isRefused := errors.AsType[*httpx.StatusError](err)
	switch {
	case isRefused && refused.Status < http.StatusInternalServerError:
		outcome, reason = "refused", reasons[refused.Status]
	case err != nil:
		outcome, reason = "failed", "unavailable"
		span.SetStatus(codes.Error, reason)
	case reason != "":
		outcome = "ignored"
	}
	events.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind), attribute.String("outcome", outcome), attribute.String("reason", reason)))
	span.SetAttributes(attribute.String("chat.kind", kind), attribute.String("chat.outcome", outcome), attribute.String("chat.reason", reason),
		attribute.String("chat.service", e.Place.Service), attribute.String("chat.channel", e.Place.Channel), attribute.String("chat.thread", e.Place.Thread), attribute.String("chat.message", e.Message.ID))
	level := slog.LevelInfo
	if err != nil {
		level = slog.LevelWarn
	}
	h.Logger.Log(ctx, level, "chat event", "bridge", bridge.User, "kind", kind, "outcome", outcome, "reason", reason, "service", e.Place.Service, "channel", e.Place.Channel, "thread", e.Place.Thread, "message", e.Message.ID)
	if err != nil {
		return err
	}
	httpx.WriteJSON(w, http.StatusOK, Outcome{Stored: reason == "", Reason: reason})
	return nil
}

var (
	kinds = []chat.Kind{chat.Written, chat.Edited, chat.Deleted, chat.Clicked}
	// reasons are why the server refuses an event, by status.
	reasons = map[int]string{
		http.StatusBadRequest: "invalid", http.StatusRequestTimeout: "invalid", http.StatusRequestEntityTooLarge: "too_large",
		http.StatusUnauthorized: "caller", http.StatusForbidden: "forbidden", http.StatusTooManyRequests: "too_many",
	}
)

// deliver returns once Temporal has e, or with the reason why no thread needs it.
func (h *Handler) deliver(ctx context.Context, bridge inbox.Identity, e chat.Event) (reason string, err error) {
	who := e.Message.Person
	if e.Click != nil {
		who = &e.Click.Person
	}
	switch {
	case !slices.Contains(kinds, e.Kind), (e.Kind == chat.Clicked) != (e.Click != nil), e.Place.Thread == "", e.Message.ID == "", len(e.Message.ID) > maxID,
		e.Kind != chat.Deleted && (who == nil || who.ID == ""), who != nil && len(who.User) > maxUser, e.Message.Person != nil && len(e.Message.Person.User) > maxUser:
		return "", errInvalid
	}
	if err := h.admit(ctx, bridge, e.Place, e.Direct); err != nil {
		return "", err
	}
	stranger := who == nil || who.User == ""
	for _, person := range []*chat.Person{who, e.Message.Person} {
		if person == nil || person.User == "" {
			continue
		}
		if ok, err := h.Grants.MayActFor(ctx, bridge, person.User); err != nil {
			return "", err
		} else if !ok {
			return "", errPerson
		}
	}
	calls := callsTheBot(e)
	if !calls && e.Kind == chat.Written && e.Message.ID == e.Place.Thread {
		return "not_for_the_bot", nil
	}
	if !calls || stranger {
		d, err := h.Threads.Client.DescribeWorkflow(ctx, thread.ID(e.Place), "")
		_, none := errors.AsType[*serviceerror.NotFound](err)
		switch {
		case err != nil && !none:
			return "", h.failed(ctx, "look for a chat thread", err)
		case none && !calls:
			return "not_our_thread", nil
		case stranger && (none || d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING) && !h.limitsOf(bridge).strangers.Allow():
			return "too_many_strangers", nil
		}
	}
	switch err := h.Threads.Deliver(ctx, e); {
	case errors.Is(err, thread.ErrTooLarge):
		return "", errTooLarge
	case err != nil:
		return "", h.failed(ctx, "store a chat event", err)
	}
	return "", nil
}

// callsTheBot says whether e asks something of the bot in any thread. An answer to a task and a stop are for
// the inbox, which has them already.
func callsTheBot(e chat.Event) bool {
	switch e.Kind {
	case chat.Written, chat.Edited:
		return e.Direct || e.Message.Mention
	case chat.Clicked:
		return e.Click.Action != chat.Answer && e.Click.Action != chat.Stop
	}
	return false
}

// failed logs err and has the bridge send again.
func (h *Handler) failed(ctx context.Context, what string, err error) error {
	h.Logger.ErrorContext(ctx, "temporal failed", "doing", what, "error", err)
	return httpx.Error(http.StatusServiceUnavailable, "temporarily unavailable")
}

// openRun begins the thread of a run, once.
func (h *Handler) openRun(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), storeFor)
	defer cancel()
	var in Opening
	bridge, err := h.read(w, r, &in)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(in.Run, "run/") || len(thread.OpenerID(in.Run)) > maxID {
		return errInvalid
	}
	if err := h.admit(ctx, bridge, in.Place, false); err != nil {
		return err
	}
	// An opener for a run that doesn't exist yet would give up, and the run would never get another.
	d, err := h.Threads.Client.DescribeWorkflow(ctx, in.Run, "")
	if _, none := errors.AsType[*serviceerror.NotFound](err); none || err == nil && d.WorkflowType.Name != engine.RunWorkflowName {
		return errNoRun
	}
	if err != nil {
		return h.failed(ctx, "look for a run", err)
	}
	if err := h.Threads.Open(ctx, in.Run, in.Place); err != nil {
		return h.failed(ctx, "open a run's thread", err)
	}
	h.Logger.InfoContext(ctx, "opened a run's thread", "bridge", bridge.User, "run", in.Run, "service", in.Place.Service, "channel", in.Place.Channel, "thread", in.Place.Thread)
	w.WriteHeader(http.StatusNoContent)
	return nil
}
