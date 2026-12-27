package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// call makes one call of a tool that is open.
func (h *Handler) call(ctx context.Context, req Request, opening Opening) ending {
	deadline := req.Deadline
	if latest := time.Now().Add(longestCall); deadline.After(latest) {
		deadline = latest
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	name := opening.Namespace + "/" + opening.Server
	if !h.take(name) {
		return notSent("open", Unreachable, fmt.Sprintf("%d calls of this server are out already", maxCalls), nil)
	}
	defer h.give(name)

	spec, end := h.server(ctx, opening)
	if spec == nil {
		return end
	}
	headers, end := h.headers(ctx, *spec, opening)
	if headers == nil {
		return end
	}
	out := &wire{ctx: ctx, base: h.transport, headers: headers}
	hc := &http.Client{Transport: out, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var transport mcp.Transport = &mcp.StreamableClientTransport{Endpoint: opening.URL, HTTPClient: hc, MaxEventSize: maxAnswer}
	if spec.Protocol == "SSE" {
		out.old = true
		transport = &mcp.SSEClientTransport{Endpoint: opening.URL, HTTPClient: hc, MaxEventSize: maxAnswer}
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "kworkflow", Version: "1"}, &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{},
		// The client would call the tool again after it answered a server that asks for more input.
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	}).Connect(ctx, transport, nil)
	if err != nil {
		_, status, cause := out.seen()
		end := notSent("connect", Unreachable, "no MCP session opened", cause)
		if kind := refusal(status); kind != "" {
			end.Type, end.Reason = kind, fmt.Sprintf("the server refused a session with HTTP %d", status)
		}
		end.status = status
		return end
	}
	defer leave(ctx, session)

	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: req.Tool, Arguments: req.Arguments})
	sent, status, cause := out.seen()
	end = result(res, err, sent, status, cause)
	end.phase, end.status = "call", status
	return end
}

// take gives a call one of the maxCalls places of the server name, and give takes it back.
func (h *Handler) take(name string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.out[name] == maxCalls {
		return false
	}
	h.out[name]++
	return true
}

func (h *Handler) give(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.out[name]--
}

// leave ends the session at the server, if the server is quick about it and ctx lasts.
func leave(ctx context.Context, session *mcp.ClientSession) {
	ctx, cancel := context.WithTimeout(ctx, goodbye)
	defer cancel()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = session.Close()
	}()
	select {
	case <-closed:
	case <-ctx.Done():
	}
}

// result says what became of a call. The client's error can quote the server, so only its JSON-RPC code
// counts (TestNoArgumentIsLogged).
func result(res *mcp.CallToolResult, err error, sent bool, status int, cause error) ending {
	if !sent {
		return notSent("", Unreachable, "the call couldn't be sent", cause)
	}
	if err == nil && !res.NeedsInput() {
		var text []string
		for _, c := range res.Content {
			if t, ok := c.(*mcp.TextContent); ok {
				text = append(text, t.Text)
			}
		}
		return ending{Outcome: Answered, IsError: res.IsError, Result: res.StructuredContent, Text: strings.Join(text, "\n")}
	}
	if kind := refusal(status); kind != "" {
		return notSent("", kind, fmt.Sprintf("the server refused the call with HTTP %d", status), nil)
	}
	if e, ok := errors.AsType[*jsonrpc.Error](err); ok && (status == http.StatusOK || status == http.StatusAccepted) &&
		(e.Code == jsonrpc.CodeInvalidParams || e.Code == jsonrpc.CodeMethodNotFound) {
		return notSent("", Refused, "the server doesn't know the tool, or not with these arguments", nil)
	}
	return ending{Outcome: Unsure, Type: CallUnsure, Reason: "the call was sent, and no answer of at most 1 MiB says what became of it"}
}

// refusal is the type of a status that is the server's own no to a call, or empty.
func refusal(status int) string {
	switch status {
	case http.StatusNotFound, http.StatusTooManyRequests:
		return Unreachable
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusMethodNotAllowed:
		return Refused
	}
	return ""
}

// server reads the RemoteMCPServer of opening, or says why it may not be called.
func (h *Handler) server(ctx context.Context, opening Opening) (*kagent.ServerSpec, ending) {
	closed := func(reason string) (*kagent.ServerSpec, ending) {
		return nil, notSent("open", NotOpen, reason, nil)
	}
	spec, err := kagent.ReadServer(ctx, h.Kube, client.ObjectKey{Namespace: opening.Namespace, Name: opening.Server})
	if _, ok := errors.AsType[*kagent.ServerFieldError](err); ok {
		return nil, notSent("open", NotOpen, "the RemoteMCPServer has a field that this version doesn't know", err)
	}
	switch {
	case apierrors.IsForbidden(err):
		return nil, notSent("open", NotOpen, "the process's Role doesn't let it read the RemoteMCPServer", err)
	case err != nil:
		return nil, notSent("open", Unreachable, "the RemoteMCPServer can't be read", err)
	case spec == nil:
		return closed("the RemoteMCPServer doesn't exist")
	case spec.URL != opening.URL:
		return closed("the RemoteMCPServer's URL isn't the one in the operator's list")
	case spec.TokenPassthrough || spec.ActorJWT != nil:
		return closed("the RemoteMCPServer wants a caller's token, and a step has none")
	case spec.TLS.DisableVerify:
		return closed("the RemoteMCPServer turns off the check of the server's certificate")
	}
	return spec, ending{}
}

// headers reads the headers of spec, or says why they may not be sent.
func (h *Handler) headers(ctx context.Context, spec kagent.ServerSpec, opening Opening) (http.Header, ending) {
	out := http.Header{}
	for _, from := range spec.HeadersFrom {
		if routes(from.Name) {
			return nil, notSent("open", NotOpen, "the RemoteMCPServer sets a header that can route the call elsewhere", fmt.Errorf("header %q", from.Name))
		}
		value := from.Value
		if ref := from.ValueFrom; ref != nil {
			where := fmt.Errorf("header %q reads the %s %q", from.Name, ref.Type, ref.Name)
			if ref.Type != "Secret" || !slices.Contains(opening.Secrets, ref.Name) {
				return nil, notSent("open", NotOpen, "a header comes from a ConfigMap, or from a Secret that the operator's list doesn't name for this server", where)
			}
			var secret corev1.Secret
			err := h.Kube.Get(ctx, client.ObjectKey{Namespace: opening.Namespace, Name: ref.Name}, &secret)
			if apierrors.IsForbidden(err) {
				return nil, notSent("open", NotOpen, "the process's Role doesn't let it read a Secret of the server's headers", err)
			}
			if err != nil {
				return nil, notSent("open", Unreachable, "a Secret of the server's headers can't be read", err)
			}
			data, ok := secret.Data[ref.Key]
			if !ok {
				return nil, notSent("open", Unreachable, "a Secret of the server's headers doesn't have the key", where)
			}
			value = string(data)
		}
		out.Set(from.Name, value)
	}
	return out, ending{}
}

// routes says whether a server or a proxy can take a request elsewhere because of the header name.
func routes(name string) bool {
	name = strings.ToLower(name)
	for _, prefix := range []string{"proxy-", "x-forwarded-", "x-envoy-", "x-original-", "x-rewrite-"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return slices.Contains([]string{"host", "forwarded", "x-host", "connection", "content-length", "transfer-encoding", "te", "trailer", "upgrade", "keep-alive"}, name)
}

// newTransport opens a connection for every request. On one that was open before, a refusal reads as a
// cut after the request was written (TestOutcomeByPhase). It uses no proxy, which would see the credential, and no HTTP/2,
// which can send a request again.
func newTransport() *http.Transport {
	var http1 http.Protocols
	http1.SetHTTP1(true)
	return &http.Transport{DisableKeepAlives: true, Protocols: &http1, TLSHandshakeTimeout: 10 * time.Second}
}

// wire is the http.RoundTripper of one call. The MCP client's errors don't say whether the tools/call
// request was written, so wire does. It writes one tools/call (TestWireSendsOneToolsCall).
type wire struct {
	// ctx is the call's. The MCP client sends some requests, such as the answer to a ping, with a context that
	// outlives the call, so every request gets this one instead (TestNothingOfACallStaysBehind).
	ctx     context.Context
	base    http.RoundTripper
	headers http.Header
	// old says that the transport is the one whose GET carries the answers.
	old     bool
	listens atomic.Int32

	mu sync.Mutex
	// sent says that the tools/call may have been written.
	sent   bool
	status int
	cause  error
}

var errAgain = errors.New("the call was sent already")

// seen says what became of the call. The status is that of the tools/call, or of the last request when
// none was sent. The cause is an error from before a connection was open, so it holds nothing of a
// request or an answer.
func (w *wire) seen() (sent bool, status int, cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sent, w.status, w.cause
}

func (w *wire) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodGet && !w.old && r.Header.Get("Last-Event-ID") == "" {
		return w.listen(r), nil
	}
	call := isCall(r)
	if err := w.begin(call); err != nil {
		return nil, err
	}
	var connected atomic.Bool
	r = r.Clone(httptrace.WithClientTrace(w.ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}))
	maps.Copy(r.Header, w.headers)
	resp, err := w.base.RoundTrip(r)
	w.end(call, connected.Load(), resp, err)
	if err != nil {
		return nil, err
	}
	// On a stream, MaxEventSize is the limit, because progress and pings come before the answer.
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		resp.Body = http.MaxBytesReader(nil, resp.Body, maxAnswer)
	}
	return resp, nil
}

// listen opens the stream for the server's own messages. The MCP client gives up the session when that
// fails too often, so listen then returns a stream that stays silent
// (TestTroubleOnTheServersStreamLeavesTheCallAlone).
func (w *wire) listen(r *http.Request) *http.Response {
	ctx, cancel := context.WithCancel(w.ctx)
	late := time.AfterFunc(listenWait, cancel)
	if w.listens.Add(1) <= maxListens {
		r = r.Clone(ctx)
		maps.Copy(r.Header, w.headers)
		resp, err := w.base.RoundTrip(r)
		if late.Stop() && err == nil && resp.StatusCode == http.StatusOK {
			return resp
		}
		if err == nil {
			_ = resp.Body.Close()
		}
	}
	cancel()
	silent, end := io.Pipe()
	context.AfterFunc(w.ctx, func() { _ = end.Close() })
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: silent, Request: r}
}

func (w *wire) begin(call bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !call {
		return nil
	}
	if w.sent {
		return errAgain
	}
	w.sent, w.status, w.cause = true, 0, nil
	return nil
}

func (w *wire) end(call, connected bool, resp *http.Response, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sent && !call {
		return
	}
	switch {
	case err == nil:
		w.status = resp.StatusCode
	case !connected:
		w.status, w.cause = 0, err
		if call {
			w.sent = false
		}
	}
}

// isCall says whether r can be a tools/call. A POST that can't be read counts as one.
func isCall(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	if r.GetBody == nil {
		return true
	}
	body, err := r.GetBody()
	if err != nil {
		return true
	}
	defer func() { _ = body.Close() }()
	var msg struct {
		Method *string `json:"method"`
	}
	if err := json.NewDecoder(body).Decode(&msg); err != nil {
		return true
	}
	return msg.Method != nil && *msg.Method == "tools/call"
}
