package chat

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	authenticationv1 "k8s.io/api/authentication/v1"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// Handler serves a Bridge to the worker, and keeps the rules that every bridge shares:
//
//   - A Post whose Attempt has no Unsure goes out without a look at the thread.
//   - A Post with Unsure is Unsettled until Bridge.Settle after that. The workflow waits, and no call
//     does. Then the handler reads the thread, and posts only what no message shows yet
//     (TestALostAnswerPostsOnce). Messages with its Key and its Run show a post. Those of two runs
//     share their Keys, and can share a channel (TestTwoRunsInOneChannel).
//   - A Change with Unsure is Unsettled for as long, or an older text could replace a newer one
//     (TestAnOlderChangeDoesNotWin).
//   - A thread that can't be read gets no such post (TestAnUnreadableThreadWaits).
//   - Two bridges that get one post at once stay apart by the Attempts' times alone, so each try has to
//     name the one before (TestTwoBridgesGetOneKey). Two tries that don't know of each other both post,
//     so one workflow owns a post and makes one try at a time.
//   - Of a post in several messages, those before the last one that shows went out, so the ones that are
//     missing stay deleted (TestADeletedPartStaysDeleted). A post that shows none goes out again.
//   - A message that the bot posted since the try before began, and that has no marks, can be the post. It
//     holds up the next try (TestAMessageWithoutMarks).
type Handler struct {
	Bridge Bridge
	// Tokens checks a token for the audience that only this bridge takes. *gateway.Callers does.
	Tokens tokenReview
	// Worker is the username of the ServiceAccount that may call, such as
	// system:serviceaccount:kworkflow:kworkflow-worker. Whoever has its token can post as the bot, read
	// the channels the bot reads, and act for each person the bridge knows. Without it, nobody may call
	// (TestABridgeWithoutAWorker).
	Worker string
	Logger *slog.Logger
	// Now is the clock for Attempt, or nil for time.Now.
	Now func() time.Time
}

// tokenReview says who a Kubernetes token belongs to, or returns an *httpx.StatusError that refuses it.
type tokenReview interface {
	Review(ctx context.Context, token string) (authenticationv1.UserInfo, error)
}

// Routes returns the handler of all calls. It takes up the caller's trace.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	route(h, mux, "post", h.post)
	route(h, mux, "change", h.change)
	route(h, mux, "tell", h.Bridge.Tell)
	route(h, mux, "read_thread", h.Bridge.ReadThread)
	route(h, mux, "read_run", h.Bridge.ReadRun)
	route(h, mux, "requests", h.Bridge.Requests)
	route(h, mux, "start_run", h.Bridge.StartRun)
	route(h, mux, "message_run", h.Bridge.MessageRun)
	route(h, mux, "interrupt_run", h.Bridge.InterruptRun)
	route(h, mux, "message_agent", h.Bridge.MessageAgent)
	route(h, mux, "read_turns", h.Bridge.ReadTurns)
	return otelhttp.NewHandler(mux, "chat bridge")
}

func route[In traced, Out any, P interface {
	*Out
	answer
}](h *Handler, mux *http.ServeMux, name string, do func(context.Context, In) Out) {
	mux.HandleFunc("POST "+pathPrefix+name, func(w http.ResponseWriter, r *http.Request) {
		ctx, span := otel.Tracer(scope).Start(r.Context(), "chat serve "+name)
		defer span.End()
		var out Out
		status, refused := h.admit(ctx, r)
		if status == http.StatusOK {
			var in In
			body, err := httpx.ReadBody(w, r, maxBody, httpx.Error(http.StatusRequestEntityTooLarge, "too large"))
			if err == nil {
				err = json.Unmarshal(body, &in)
			}
			if err != nil {
				status, refused = http.StatusBadRequest, Result{Outcome: Refused, Reason: Invalid}
			} else {
				span.SetAttributes(in.attributes()...)
				out = do(ctx, in)
			}
		}
		result := P(&out).result()
		if status != http.StatusOK {
			*result = refused
		}
		conclude(ctx, served, name, result)
		httpx.WriteJSON(w, status, out)
	})
}

// admit says whether r comes from the worker, and refuses it with a Result otherwise.
func (h *Handler) admit(ctx context.Context, r *http.Request) (status int, refused Result) {
	user, err := h.Tokens.Review(ctx, httpx.BearerToken(r.Header))
	if e, ok := errors.AsType[*httpx.StatusError](err); ok && e.Status < http.StatusInternalServerError {
		return e.Status, Result{Outcome: Refused, Reason: Caller}
	}
	if err != nil {
		h.Logger.ErrorContext(ctx, "review a chat caller's token", "error", err)
		return http.StatusServiceUnavailable, Result{Outcome: Later, Reason: Unavailable}
	}
	if h.Worker == "" || user.Username != h.Worker {
		h.Logger.WarnContext(ctx, "refused a caller that isn't the worker", "caller", user.Username)
		return http.StatusForbidden, Result{Outcome: Refused, Reason: Caller}
	}
	return http.StatusOK, Result{}
}

func (h *Handler) until(t time.Time) time.Duration {
	if h.Now != nil {
		return t.Sub(h.Now())
	}
	return time.Until(t)
}

// begin says whether a may go out now, and ends the context it returns at a.SendBy.
func (h *Handler) begin(ctx context.Context, a Attempt) (context.Context, context.CancelFunc, Result) {
	left, unsettled := h.until(a.SendBy), h.until(a.Unsure.Add(h.Bridge.Settle()))
	ctx, cancel := context.WithTimeout(ctx, left)
	switch {
	case left <= 0:
		return ctx, cancel, Result{Outcome: Later, Reason: Expired}
	case !a.Unsure.IsZero() && unsettled > 0:
		return ctx, cancel, Result{Outcome: Later, Reason: Unsettled, Wait: unsettled}
	}
	return ctx, cancel, Result{Outcome: Done}
}

func (h *Handler) post(ctx context.Context, call PostCall) Posted {
	if call.Post.Key == "" {
		return Posted{Outcome: Refused, Reason: Invalid}
	}
	ctx, cancel, may := h.begin(ctx, call.Attempt)
	defer cancel()
	if may.Outcome != Done {
		return Posted{Result: may}
	}
	var have, found []string
	if !call.Unsure.IsZero() {
		var read Result
		if have, found, read = h.find(ctx, call); read.Outcome != Done {
			return Posted{Result: read}
		}
	}
	out := h.Bridge.Post(ctx, call, have)
	posted := len(out.Messages) > 0
	out.Messages = slices.Concat(found, out.Messages)
	switch {
	case out.Outcome != Done && posted:
		// The next try has to look (TestALongPostGoesOn). After a try that posted nothing, it looks for what
		// the ones before posted anyway (TestALongPostThatIsRefused).
		out.Outcome = Uncertain
	case out.Outcome == Done && len(out.Messages) == 0:
		out.Result = Result{Outcome: Uncertain, Reason: NoAnswer}
	}
	h.end(call.Attempt, &out.Result)
	return out
}

// end tells an uncertain a how long the next try has to wait.
func (h *Handler) end(a Attempt, r *Result) {
	if r.bound(); r.Outcome == Uncertain {
		r.Wait = max(r.Wait, h.until(a.SendBy.Add(h.Bridge.Settle())))
	}
}

// lookBack is how far before Unsure a channel's messages count when the handler looks for a post that
// begins a thread.
const lookBack = time.Hour

const (
	// longestTry is more than a workflow gives a try until its SendBy.
	longestTry = time.Minute
	// marksWait is how long a post waits when a message without marks can be it.
	marksWait = 5 * time.Minute
)

// find looks for the messages at call.Place that show its post. have is what Bridge.Post gets, and found
// has all of them, oldest first.
func (h *Handler) find(ctx context.Context, call PostCall) (have, found []string, r Result) {
	read := ReadCall{Place: call.Place}
	if call.Place.Thread == "" {
		read.Since = call.Unsure.Add(-lookBack)
	}
	var shown []Message
	for {
		page := h.Bridge.ReadThread(ctx, read)
		page.bound()
		switch page.Outcome {
		case Done:
		case Refused:
			return nil, nil, page.Result
		default:
			return nil, nil, Result{Outcome: Later, Reason: Unreadable, Wait: page.Wait}
		}
		for _, m := range page.Messages {
			if m.Unmarked && !m.At.Before(call.Unsure.Add(-longestTry-h.Bridge.Settle())) {
				h.Logger.WarnContext(ctx, "a message of the bot without marks holds up a post", "channel", call.Place.Channel, "thread", call.Place.Thread, "message", m.ID, "post", call.Post.Key)
				return nil, nil, Result{Outcome: Later, Reason: Unreadable, Wait: marksWait}
			}
			if m.Person == nil && m.Key == call.Post.Key && m.Run == call.Post.Run {
				shown = append(shown, m)
			}
		}
		if page.Next == "" {
			break
		}
		read.Cursor = page.Next
	}
	slices.SortStableFunc(shown, func(a, b Message) int { return cmp.Or(a.At.Compare(b.At), cmp.Compare(a.ID, b.ID)) })
	for _, m := range shown {
		found = append(found, m.ID)
		for len(have) <= m.Part {
			have = append(have, "")
		}
		have[m.Part] = m.ID
	}
	return have, found, Result{Outcome: Done}
}

func (h *Handler) change(ctx context.Context, call ChangeCall) Result {
	ctx, cancel, may := h.begin(ctx, call.Attempt)
	defer cancel()
	if may.Outcome != Done {
		return may
	}
	out := h.Bridge.Change(ctx, call)
	h.end(call.Attempt, &out)
	return out
}
