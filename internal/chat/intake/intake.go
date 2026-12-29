// Package intake takes what chat bridges tell the server, and gives it to the workflows of the threads. A
// bridge has no access to Temporal, so this decides which bridge may say what, and what starts a workflow.
package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	// EventsPath takes a chat.Event.
	EventsPath = "/v1/chat/events"
	// ThreadPath answers with the chat.Place of the thread of the query's run, which is empty when the run has
	// none in a channel of the bridge's (TestWhereARunShows).
	ThreadPath = "/v1/chat/thread"
	// MissedPath takes a Missed, and has the bridge's threads look for what nobody delivered.
	MissedPath = "/v1/chat/missed"

	// Direct stands for the channels of direct messages, which nobody can list before they begin.
	Direct = "direct"

	// maxID is Temporal's limit on a workflow's ID.
	maxID = 1000
	// maxUser is the longest name that the inbox lets a bridge act for.
	maxUser = 1024
	// maxBody lets an event be read that is too large for its thread, so that the server can say whether anyone has
	// to hear of it (TestOnlyWhoWritesToTheBotHearsThatItIsTooMuch).
	maxBody = 4 * thread.MaxEvent
	// storeFor is how long Temporal has to take an event. A bridge gives up sooner.
	storeFor = 10 * time.Second
	// missedFor is how long the threads of a workspace have to hear that they missed something.
	missedFor = 25 * time.Second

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

// Outcome is what became of an event that the server took. Stored false means that the event is for
// nobody, for Reason, and that the bridge needn't send it again.
type Outcome struct {
	Stored bool   `json:"stored"`
	Reason string `json:"reason,omitempty"`
}

// Suspended is the Reason of an event for the bot from a person whose record refuses them.
const Suspended = "suspended"

// NamesDiffer is the Reason of an event for the bot from a person whom the bridge names otherwise
// than the record that lists their account does.
const NamesDiffer = inbox.NamesDiffer

// Missed names the workspace whose bridge had no connection for a while, and the channels that the bridge serves, of
// which Direct is all direct messages. Threads are those that the answer to an earlier call left, or none for all.
type Missed struct {
	Service   string   `json:"service"`
	Workspace string   `json:"workspace"`
	Channels  []string `json:"channels"`
	Threads   []string `json:"threads,omitempty"`
}

// Left are the threads to name in another call, because this one didn't reach them.
type Left struct {
	Threads []string `json:"threads,omitempty"`
}

// Handler takes events.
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
	// Admit refuses a person whose record is suspended or broken.
	Admit(ctx context.Context, user string) error
	// Account is the person whose record lists the account id in system, and whether one does. It
	// refuses as Admit does, and a name that isn't the record's.
	Account(ctx context.Context, system, id, name string) (inbox.Identity, bool, error)
}

// grants says what a bridge may do. *inbox.Impersonators does.
type grants interface {
	MayReport(ctx context.Context, bridge inbox.Identity, channel string) (bool, error)
	MayActFor(ctx context.Context, bridge inbox.Identity, user string) (bool, error)
	MayActForAccounts(ctx context.Context, bridge inbox.Identity, system string) (bool, error)
}

// limits are those of one bridge, so that nothing another ServiceAccount sends hides what this one did.
type limits struct {
	calls, strangers *rate.Limiter
	lines            httpx.Lines
}

var (
	errInvalid  = httpx.Error(http.StatusBadRequest, "the body must be an event of a person in a chat thread")
	errRun      = httpx.Error(http.StatusBadRequest, "run must be the ID of a run")
	errMissed   = httpx.Error(http.StatusBadRequest, "the body must name a service, a workspace and channels")
	errTooLarge = httpx.Error(http.StatusRequestEntityTooLarge, "the event is over 256 KiB")
	errChannel  = httpx.Error(http.StatusForbidden, "not allowed to speak for this channel")
	errPerson   = httpx.Error(http.StatusForbidden, "not allowed to act for this person")
	errTooMany  = httpx.Error(http.StatusTooManyRequests, "too many calls")
	errFull     = httpx.Error(http.StatusTooManyRequests, "too many events wait for this thread")
)

// Routes registers the handlers.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+EventsPath, httpx.Handler(h.Logger, h.takeEvent))
	mux.HandleFunc("GET "+ThreadPath, httpx.Handler(h.Logger, h.findThread))
	mux.HandleFunc("POST "+MissedPath, httpx.Handler(h.Logger, h.takeMissed))
}

// read decodes r's body into v, which a ServiceAccount sent.
func (h *Handler) read(w http.ResponseWriter, r *http.Request, v any) (inbox.Identity, error) {
	bridge, err := h.Callers.ServiceAccount(r)
	if err != nil {
		return bridge, err
	}
	body, err := httpx.ReadBody(w, r, maxBody, errTooLarge)
	if err == nil && json.Unmarshal(body, v) != nil {
		err = errInvalid
	}
	return bridge, err
}

// admit refuses a bridge that calls too often, and one that doesn't serve the channel of p.
func (h *Handler) admit(ctx context.Context, bridge inbox.Identity, p chat.Place, direct bool) error {
	if p.Service == "" || p.Workspace == "" || p.Channel == "" || len(p.ThreadID()) > maxID {
		return errInvalid
	}
	if !h.limitsOf(bridge).calls.Allow() {
		return errTooMany
	}
	ok, err := h.serves(ctx, bridge, p, direct)
	if err == nil && !ok {
		err = errChannel
	}
	return err
}

func (h *Handler) serves(ctx context.Context, bridge inbox.Identity, p chat.Place, direct bool) (bool, error) {
	ok, err := h.Grants.MayReport(ctx, bridge, p.Service+"/"+p.Channel)
	if err == nil && !ok && direct {
		ok, err = h.Grants.MayReport(ctx, bridge, p.Service+"/"+Direct)
	}
	return ok, err
}

func (h *Handler) findThread(w http.ResponseWriter, r *http.Request) error {
	bridge, err := h.Callers.ServiceAccount(r)
	if err != nil {
		return err
	}
	if !h.limitsOf(bridge).calls.Allow() {
		return errTooMany
	}
	run := r.URL.Query().Get("run")
	if !strings.HasPrefix(run, "run/") || len(run) > maxID {
		return errRun
	}
	at, err := h.Threads.ThreadOf(r.Context(), run)
	if err != nil {
		return err
	}
	if at.Thread != "" {
		direct, err := h.Threads.Direct(r.Context(), at)
		if err != nil {
			return err
		}
		ok, err := h.serves(r.Context(), bridge, at, direct)
		if err != nil {
			return err
		}
		if !ok {
			at = chat.Place{}
		}
	}
	httpx.WriteJSON(w, http.StatusOK, at)
	return nil
}

func (h *Handler) takeMissed(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), missedFor)
	defer cancel()
	var m Missed
	bridge, err := h.read(w, r, &m)
	if err != nil {
		return err
	}
	if m.Service == "" || m.Workspace == "" || len(m.Channels) == 0 {
		return errMissed
	}
	if !h.limitsOf(bridge).calls.Allow() {
		return errTooMany
	}
	served := map[string]bool{}
	for _, channel := range m.Channels {
		ok, err := h.serves(ctx, bridge, chat.Place{Service: m.Service, Channel: channel}, false)
		if err != nil {
			return err
		}
		if ok {
			served[channel] = true
		}
	}
	if len(served) == 0 {
		return errChannel
	}
	look, err := h.Threads.Missed(ctx, m.Service, m.Workspace, m.Threads, func(p chat.Place, direct bool) bool { return served[p.Channel] || direct && served[Direct] })
	if err != nil {
		return fmt.Errorf("have the chat threads look for missed messages: %w", err)
	}
	if len(look.Left) > 0 {
		h.Logger.WarnContext(ctx, "chat threads that nobody could ask for missed messages", "bridge", bridge.User, "service", short(m.Service), "threads", len(look.Left), "error", look.Why)
	}
	h.Logger.InfoContext(ctx, "chat threads look for missed messages", "bridge", bridge.User, "service", short(m.Service), "threads", look.Asked)
	httpx.WriteJSON(w, http.StatusOK, Left{Threads: look.Left})
	return nil
}

func (h *Handler) limitsOf(bridge inbox.Identity) *limits {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.limits == nil {
		h.limits = map[string]*limits{}
	}
	l := h.limits[bridge.User]
	if l == nil {
		l = &limits{calls: rate.NewLimiter(callsPerSec, callBurst), strangers: rate.NewLimiter(rate.Every(strangerEvery), strangerBurst)}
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
	reason, source := "", ""
	if err == nil {
		reason, source, err = h.deliver(ctx, bridge, e)
	}
	kind, outcome := string(e.Kind), "stored"
	if !slices.Contains(kinds, e.Kind) {
		kind = "unknown"
	}
	if errors.Is(err, errInvalid) {
		// Anyone's ServiceAccount can send this much to the trace.
		e.Place, e.Message.ID = chat.Place{}, ""
	}
	level := slog.LevelInfo
	refused, isRefused := errors.AsType[*httpx.StatusError](err)
	switch {
	case errors.Is(err, errFull):
		outcome, reason, level = "failed", "full", slog.LevelWarn
	case isRefused && refused.Status < http.StatusInternalServerError:
		outcome, reason = "refused", reasons[refused.Status]
	case err != nil && errors.Is(r.Context().Err(), context.Canceled):
		// The bridge hung up, which fails whatever waits on ctx.
		outcome = "canceled"
	case err != nil:
		outcome, reason, level = "failed", "unavailable", slog.LevelError
	case reason != "":
		outcome = "ignored"
	}
	if outcome == "failed" {
		span.SetStatus(codes.Error, reason)
	}
	events.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind), attribute.String("outcome", outcome), attribute.String("reason", reason)))
	span.SetAttributes(attribute.String("chat.kind", kind), attribute.String("chat.outcome", outcome), attribute.String("chat.reason", reason), attribute.String("chat.person_source", source),
		attribute.String("chat.service", e.Place.Service), attribute.String("chat.channel", e.Place.Channel), attribute.String("chat.thread", e.Place.Thread), attribute.String("chat.message", e.Message.ID))
	line := []any{"bridge", bridge.User, "kind", kind, "outcome", outcome, "reason", reason, "source", source, "service", short(e.Place.Service),
		"channel", short(e.Place.Channel), "thread", short(e.Place.Thread), "message", short(e.Message.ID)}
	if err != nil {
		h.limitsOf(bridge).lines.Do(outcome+"/"+reason, func() {
			h.Logger.Log(ctx, level, "chat event", append(line, "error", err)...)
		})
		if !isRefused {
			return httpx.ErrUnavailable
		}
		return err
	}
	h.Logger.InfoContext(ctx, "chat event", line...)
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

// fromRecord gives p the name of the record that lists their account, when the bridge gave none,
// and says whether a record lists it. A bridge that may not act for the accounts of its chat keeps
// its names, as does an account that no record lists. refused is the Reason when the record
// refuses the person or has another name than the bridge gave.
func (h *Handler) fromRecord(ctx context.Context, bridge inbox.Identity, place chat.Place, p *chat.Person) (found bool, refused string, err error) {
	if ok, err := h.Grants.MayActForAccounts(ctx, bridge, place.Service); err != nil || !ok {
		return false, "", err
	}
	person, found, err := h.Callers.Account(ctx, place.Service, p.Account(place), p.User)
	if status, ok := errors.AsType[*httpx.StatusError](err); ok && status.Status == http.StatusForbidden {
		if status.Reason == inbox.NamesDiffer {
			return false, NamesDiffer, nil
		}
		return false, Suspended, nil
	}
	if found {
		p.User = person.User
	}
	return found, "", err
}

// deliver returns once Temporal has e, or with the reason why no thread needs it. source is where
// the name of the person who did it comes from, or "" for a stranger. The lookup of a record
// comes after the answers for an event that isn't for the bot, which need none
// (TestAnEventThatIsNotForTheBotLooksNobodyUp).
func (h *Handler) deliver(ctx context.Context, bridge inbox.Identity, e chat.Event) (reason, source string, err error) {
	who := e.Message.Person
	if e.Click != nil {
		who = &e.Click.Person
	}
	switch {
	case !slices.Contains(kinds, e.Kind), (e.Kind == chat.Clicked) != (e.Click != nil), e.Place.Thread == "", e.Message.ID == "", len(e.Message.ID) > maxID,
		e.Kind != chat.Deleted && (who == nil || who.ID == ""), who != nil && len(who.User) > maxUser, e.Message.Person != nil && len(e.Message.Person.User) > maxUser:
		return "", "", errInvalid
	}
	if err := h.admit(ctx, bridge, e.Place, e.Direct); err != nil {
		return "", "", err
	}
	for _, person := range []*chat.Person{who, e.Message.Person} {
		if person == nil || person.User == "" {
			continue
		}
		if ok, err := h.Grants.MayActFor(ctx, bridge, person.User); err != nil {
			return "", "", err
		} else if !ok {
			return "", "", errPerson
		}
	}
	calls := callsTheBot(e)
	if !calls && e.Kind == chat.Written && e.Message.ID == e.Place.Thread {
		return "not_for_the_bot", "", nil
	}
	described, open := false, false
	describe := func() (exists bool, err error) {
		d, err := h.Threads.Client.DescribeWorkflow(ctx, e.Place.ThreadID(), "")
		if _, none := errors.AsType[*serviceerror.NotFound](err); none {
			described = true
			return false, nil
		} else if err != nil {
			return false, fmt.Errorf("look for a chat thread: %w", err)
		}
		described, open = true, d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
		return true, nil
	}
	if !calls {
		if exists, err := describe(); err != nil {
			return "", "", err
		} else if !exists {
			return "not_our_thread", "", nil
		}
	}
	refused := ""
	if who != nil && who.ID != "" {
		found, no, err := h.fromRecord(ctx, bridge, e.Place, who)
		if err != nil {
			return "", "", err
		}
		switch refused = no; {
		case found:
			source = inbox.SourceRecord
		case who.User != "":
			source = inbox.SourceBridge
		}
	}
	if author := e.Message.Person; author != nil && author != who && author.ID != "" {
		if _, no, err := h.fromRecord(ctx, bridge, e.Place, author); err != nil {
			return "", "", err
		} else if no != "" {
			author.User = ""
		}
	}
	if stranger := refused == "" && (who == nil || who.User == ""); stranger {
		if !described {
			if _, err := describe(); err != nil {
				return "", "", err
			}
		}
		if !open && !h.limitsOf(bridge).strangers.Allow() {
			return "too_many_strangers", "", nil
		}
	} else {
		var err error
		if refused == "" {
			err = h.Callers.Admit(ctx, who.User)
			if status, ok := errors.AsType[*httpx.StatusError](err); ok && status.Status == http.StatusForbidden {
				refused = Suspended
			}
		}
		if refused != "" {
			// A later read of the chat finds a message, so its thread has to know that it isn't one to take
			// (TestARefusedMessageNeverReachesTheAgent).
			if e.Kind == chat.Written || e.Kind == chat.Edited {
				if err := h.Threads.Refuse(ctx, e); errors.Is(err, thread.ErrFull) {
					return "", source, errFull
				} else if err != nil {
					return "", source, fmt.Errorf("tell a chat thread of a refused message: %w", err)
				}
			}
			return refused, source, nil
		} else if err != nil {
			return "", source, err
		}
	}
	switch err := h.Threads.Deliver(ctx, e); {
	case errors.Is(err, thread.ErrTooLarge) && !calls:
		return "too_large", source, nil
	case errors.Is(err, thread.ErrTooLarge):
		return "", source, errTooLarge
	case errors.Is(err, thread.ErrFull):
		return "", source, errFull
	case err != nil:
		return "", source, fmt.Errorf("store a chat event: %w", err)
	}
	return "", source, nil
}

// short cuts a name that a caller chose, for the log.
func short(name string) string { return name[:min(len(name), 100)] }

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
