package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	corev1 "k8s.io/api/core/v1"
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
	if ctx.Err() != nil {
		return notSent("open", Unreachable, "the call's deadline has passed", nil)
	}
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		return notSent("open", Unreachable, fmt.Sprintf("%d calls are out already", maxCalls), nil)
	}

	spec, end := h.server(ctx, opening)
	if spec == nil {
		return end
	}
	headers, end := h.headers(ctx, *spec, opening)
	if headers == nil {
		return end
	}
	target, _ := url.Parse(opening.URL) // Load refuses a list with a bad URL
	out := &wire{base: h.transport, target: target, headers: headers, deadline: deadline}
	hc := &http.Client{Transport: out, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var transport mcp.Transport = &mcp.StreamableClientTransport{Endpoint: opening.URL, HTTPClient: hc, DisableStandaloneSSE: true}
	if spec.Protocol == "SSE" {
		transport = &mcp.SSEClientTransport{Endpoint: opening.URL, HTTPClient: hc}
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "kworkflow", Version: "1"}, &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{},
		// The client would call the tool again after it answered a server that asks for more input.
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	}).Connect(ctx, transport, nil)
	if err != nil {
		_, status, cause := out.settle()
		end := notSent("connect", Unreachable, "no MCP session opened", cause)
		if kind := refusal(status); kind != "" {
			end.Type, end.Reason = kind, fmt.Sprintf("the server refused a session with HTTP %d", status)
		}
		end.status = status
		return end
	}
	// It ends the session at the server, which can take longer than the call may.
	defer func() { go func() { _ = session.Close() }() }()

	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: req.Tool, Arguments: req.Arguments})
	sent, status, cause := out.settle()
	end = result(res, err, sent, status, cause)
	end.phase, end.status = "call", status
	return end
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
			return nil, notSent("open", NotOpen, "the RemoteMCPServer sets a header that can route the call elsewhere", nil)
		}
		value := from.Value
		if ref := from.ValueFrom; ref != nil {
			if ref.Type != "Secret" || !slices.Contains(opening.Secrets, ref.Name) {
				return nil, notSent("open", NotOpen, "a header comes from a ConfigMap, or from a Secret that the operator's list doesn't name for this server", nil)
			}
			var secret corev1.Secret
			if err := h.Kube.Get(ctx, client.ObjectKey{Namespace: opening.Namespace, Name: ref.Name}, &secret); err != nil {
				return nil, notSent("open", Unreachable, "a Secret of the server's headers can't be read", err)
			}
			data, ok := secret.Data[ref.Key]
			if !ok {
				return nil, notSent("open", Unreachable, "a Secret of the server's headers doesn't have the key", nil)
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
	return &http.Transport{DisableKeepAlives: true, Protocols: &http1, TLSHandshakeTimeout: 10 * time.Second, MaxResponseHeaderBytes: 64 << 10}
}

// wire is the http.RoundTripper of one call. The MCP client's errors don't say whether the tools/call
// request was written, so wire does. It sends the credential to target's host alone
// (TestAServerThatNamesAnotherHost), and lets one tools/call through (TestWhatElseAServerAnswers).
type wire struct {
	base     http.RoundTripper
	target   *url.URL
	headers  http.Header
	deadline time.Time

	mu sync.Mutex
	// tried says that a tools/call came by, and sent that it may have been written.
	tried, sent bool
	status      int
	cause       error
}

var (
	errElsewhere = errors.New("the server named another host for its messages")
	errLate      = errors.New("the call's deadline has passed")
	errAgain     = errors.New("the call was over already")
)

// settle ends the call, so that wire refuses a tools/call that comes later. The status is that of the tools/call, or of
// the last request when none was sent. The cause is an error from before a connection was open, so it
// holds nothing of a request or an answer.
func (w *wire) settle() (sent bool, status int, cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tried = true
	return w.sent, w.status, w.cause
}

func (w *wire) RoundTrip(r *http.Request) (*http.Response, error) {
	call := isCall(r)
	if err := w.begin(r, call); err != nil {
		return nil, err
	}
	var connected atomic.Bool
	r = r.Clone(httptrace.WithClientTrace(r.Context(), &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}))
	maps.Copy(r.Header, w.headers)
	resp, err := w.base.RoundTrip(r)
	w.end(call, connected.Load(), resp, err)
	if err != nil {
		return nil, err
	}
	resp.Body = http.MaxBytesReader(nil, resp.Body, maxAnswer)
	return resp, nil
}

func (w *wire) begin(r *http.Request, call bool) (err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case r.URL.Scheme != w.target.Scheme || r.URL.Host != w.target.Host:
		err = errElsewhere
	case !time.Now().Before(w.deadline):
		err = errLate
	case call && w.tried:
		return errAgain
	}
	if err != nil {
		if !w.sent {
			w.cause = err
		}
		return err
	}
	if call {
		w.tried, w.sent, w.status, w.cause = true, true, 0, nil
	}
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
