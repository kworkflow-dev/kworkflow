// Package tools calls MCP tools for the worker, which holds no MCP server's credential.
package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

const (
	// Path takes a Request by POST and answers it with an Answer.
	Path = "/v1/call"
	// Header is on every answer that a Handler writes. An answer without it comes from something in
	// between, and says nothing about the call.
	Header = "Kworkflow-Tools"
	// Audience is the audience of the token that the worker calls with.
	Audience = "kworkflow-tools"

	maxArguments = 256 << 10
	maxAnswer    = 1 << 20
	// maxCalls is for one server (TestASlowServerTakesItsOwnShareAlone).
	maxCalls    = 16
	maxName     = 512
	longestCall = 10 * time.Minute
	// goodbye is how long a server has to end the session of a call that it answered.
	goodbye = time.Second
	// listenWait is how long a server has to open the stream for its own messages, and maxListens how
	// often a call opens it. The MCP client gives up after 6 streams that brought nothing.
	listenWait = time.Second
	maxListens = 5
)

// Request is one call of a tool.
type Request struct {
	// Namespace and Server name the RemoteMCPServer.
	Namespace string `json:"namespace"`
	Server    string `json:"server"`
	Tool      string `json:"tool"`
	// Arguments is a JSON object, or null for none.
	Arguments json.RawMessage `json:"arguments"`
	// Deadline is when the caller stops waiting. The call isn't sent after it
	// (TestACallAfterItsDeadlineIsNotSent).
	Deadline time.Time `json:"deadline"`
	// ID, Run and Step say in the log and the span which call this is.
	ID   string `json:"id"`
	Run  string `json:"run"`
	Step string `json:"step"`
}

// Outcome says what is known about a call.
type Outcome string

const (
	// Answered means that the server answered, also when the tool said no.
	Answered Outcome = "answered"
	// NotSent means that no request for the call was written, or that the server itself refused it.
	NotSent Outcome = "notSent"
	// Unsure means that the tool may have run.
	Unsure Outcome = "unsure"
)

// The types of an Answer that isn't Answered.
const (
	// Unreachable means that the same call can work later.
	Unreachable = "ToolUnreachable"
	// NotOpen means that the operator's list, the process's Role or the RemoteMCPServer has to change.
	NotOpen = "ToolNotOpen"
	// Refused means that the request or the credential has to change.
	Refused = "ToolRefused"
	// CallUnsure goes with Unsure.
	CallUnsure = "ToolCallUnsure"
)

// Answer is what became of a Request.
type Answer struct {
	Outcome Outcome `json:"outcome"`
	// Type and Reason say why there is no answer of the server. Reason has nothing of the arguments,
	// the headers or what the server wrote (TestNoArgumentIsLogged).
	Type   string `json:"type,omitempty"`
	Reason string `json:"reason,omitempty"`
	// IsError, Result and Text are the tool's isError, structuredContent and text content.
	IsError bool   `json:"isError"`
	Result  any    `json:"result,omitempty"`
	Text    string `json:"text,omitempty"`
}

// ending is an Answer with what the log says about it.
type ending struct {
	Answer
	// phase is how far the call came: open, connect or call.
	phase string
	// status is the server's last HTTP status, or 0.
	status int
	// cause is never an error of the MCP client, which can quote the server
	// (TestNoArgumentIsLogged).
	cause error
}

func notSent(phase, kind, reason string, cause error) ending {
	return ending{Outcome: NotSent, Type: kind, Reason: reason, phase: phase, cause: cause}
}

// Handler makes calls for one ServiceAccount.
type Handler struct {
	// Kube reads RemoteMCPServers and the Secrets that their headers come from.
	Kube client.Reader
	// Tokens checks a token for Audience. *gateway.Callers does.
	Tokens httpx.TokenReview
	// Worker is the username of the ServiceAccount that may call. Without it, nobody may
	// (TestOnlyTheWorkerMayCall).
	Worker string
	// Openings is the file that Load reads. Each call reads it again, so an edit needs no restart
	// (TestAnEditedListHoldsForTheNextCall).
	Openings string
	Logger   *slog.Logger

	transport *http.Transport
	mu        sync.Mutex
	// out counts the calls that are out, by server.
	out map[string]int
}

// Routes returns the handler of calls. It takes up the caller's trace.
func (h *Handler) Routes() http.Handler {
	h.transport, h.out = newTransport(), map[string]int{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+Path, h.serve)
	return otelhttp.NewHandler(mux, "tools")
}

var (
	meter    = metrics.Provider().Meter("kworkflow")
	calls, _ = meter.Int64Counter("kw_tool_calls_total",
		metric.WithDescription("Calls of MCP tools for a step, by namespace, server, tool, outcome and type."))
	callSeconds, _ = meter.Float64Histogram("kw_tool_call_seconds", metric.WithUnit("s"),
		metric.WithDescription("Time to the end of a call of an MCP tool for a step."))
)

func (h *Handler) serve(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx, span := otel.Tracer("github.com/kworkflow-dev/kworkflow/internal/tools").Start(r.Context(), "tool call")
	defer span.End()
	w.Header().Set(Header, "1")

	var req Request
	var opening *Opening
	end := notSent("open", Refused, "the caller's token isn't the worker's", nil)
	status := httpx.Admit(ctx, h.Logger, h.Tokens, h.Worker, r.Header)
	admitted := status == http.StatusOK
	if status == http.StatusServiceUnavailable {
		end = notSent("open", Unreachable, "the caller's token couldn't be checked", nil)
	}
	if admitted {
		if end = parse(w, r, &req); end.Outcome == "" {
			opening, end = h.open(req)
		}
		if end.Outcome == "" {
			end = h.call(ctx, req, *opening)
		}
	}
	h.record(ctx, start, req, opening, end)
	if admitted {
		h.Logger.InfoContext(ctx, "tool call", "audit", true, "run", req.Run, "step", req.Step, "call", req.ID,
			"namespace", req.Namespace, "server", req.Server, "tool", req.Tool, "outcome", end.Outcome, "is_error", end.IsError,
			"phase", end.phase, "status", end.status, "type", end.Type, "reason", end.Reason, "error", end.cause)
	}
	httpx.WriteJSON(w, status, end.Answer)
}

func parse(w http.ResponseWriter, r *http.Request, req *Request) ending {
	body, err := httpx.ReadBody(w, r, maxArguments+16<<10, httpx.Error(http.StatusRequestEntityTooLarge, "too large"))
	if err != nil || json.Unmarshal(body, req) != nil {
		return notSent("open", Refused, "the request is too large or isn't one that this process knows", nil)
	}
	if req.Arguments = bytes.TrimSpace(req.Arguments); len(req.Arguments) == 0 || string(req.Arguments) == "null" {
		req.Arguments = json.RawMessage("{}")
	}
	long := false
	for _, name := range []*string{&req.Namespace, &req.Server, &req.Tool, &req.ID, &req.Run, &req.Step} {
		if len(*name) > maxName {
			// The log and the span get what is left.
			*name, long = strings.ToValidUTF8((*name)[:maxName], ""), true
		}
	}
	switch {
	case long:
		return notSent("open", Refused, fmt.Sprintf("a name is over %d bytes", maxName), nil)
	case !req.Deadline.After(time.Now()):
		return notSent("open", Refused, "the call has no deadline, or a deadline that has passed", nil)
	case len(req.Arguments) > maxArguments:
		return notSent("open", Refused, "the arguments are over 256 KiB", nil)
	case req.Arguments[0] != '{':
		return notSent("open", Refused, "the arguments aren't an object", nil)
	}
	return ending{}
}

// open finds what the operator says about req's server, and whether req's tool is open there.
func (h *Handler) open(req Request) (*Opening, ending) {
	list, err := Load(h.Openings)
	if err != nil {
		return nil, notSent("open", NotOpen, "the operator's list isn't a JSON list that can be read", err)
	}
	i := slices.IndexFunc(list, func(o Opening) bool { return o.Namespace == req.Namespace && o.Server == req.Server })
	switch {
	case i < 0:
		return nil, notSent("open", NotOpen, "the operator's list doesn't have this server", nil)
	case list[i].Broken != nil:
		return &list[i], notSent("open", NotOpen, "the operator's list has a mistake in this server's entry: "+list[i].Broken.Error(), nil)
	case !slices.Contains(list[i].Tools, req.Tool):
		return &list[i], notSent("open", NotOpen, "the operator's list doesn't have this tool of this server", nil)
	}
	return &list[i], ending{}
}

// record traces and counts a call. The metrics leave out a name that the operator's list doesn't have,
// because the caller made it up (TestNamesThatAreNotListedAreNoLabels).
func (h *Handler) record(ctx context.Context, start time.Time, req Request, opening *Opening, end ending) {
	outcome := map[Outcome]string{Answered: "ok", NotSent: "not_sent", Unsure: "unsure"}[end.Outcome]
	if end.IsError {
		outcome = "error"
	}
	var labels []attribute.KeyValue
	if opening != nil {
		labels = []attribute.KeyValue{attribute.String("namespace", opening.Namespace), attribute.String("server", opening.Server)}
		if slices.Contains(opening.Tools, req.Tool) {
			labels = append(labels, attribute.String("tool", req.Tool))
		}
	}
	set := metric.WithAttributes(append(labels, attribute.String("outcome", outcome), attribute.String("type", end.Type))...)
	calls.Add(ctx, 1, set)
	callSeconds.Record(ctx, time.Since(start).Seconds(), set)

	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("kworkflow.run", req.Run), attribute.String("kworkflow.step", req.Step), attribute.String("kworkflow.tool.call", req.ID),
		attribute.String("kworkflow.namespace", req.Namespace), attribute.String("kworkflow.tool.server", req.Server), attribute.String("kworkflow.tool.name", req.Tool),
		attribute.String("kworkflow.tool.outcome", outcome), attribute.String("kworkflow.tool.phase", end.phase), attribute.Int("kworkflow.tool.status", end.status))
	if end.Outcome != Answered {
		span.SetAttributes(attribute.String("error.type", end.Type))
		span.SetStatus(codes.Error, end.Reason)
	}
}
