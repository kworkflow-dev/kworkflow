package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	pathPrefix = "/v1/chat/"
	// maxBody bounds a call and its answer. An agent's reply is at most 256 KiB.
	maxBody = 2 << 20
)

// Client is the worker's side of a bridge. A call returns no error, because its Result says what went
// wrong.
type Client struct {
	url, tokenFile string
	http           *http.Client
	logger         *slog.Logger
}

// NewClient returns a client of the bridge at url, such as http://kworkflow-bridge:8080. tokenFile holds
// the worker's ServiceAccount token for the bridge's audience. The client reads it on every call,
// because the kubelet replaces it. logger gets why no answer came, which a Result leaves out.
func NewClient(url, tokenFile string, timeout time.Duration, logger *slog.Logger) *Client {
	return &Client{url: strings.TrimSuffix(url, "/"), tokenFile: tokenFile, logger: logger, http: &http.Client{
		Timeout: timeout, Transport: otelhttp.NewTransport(http.DefaultTransport),
		// A redirect would take the call elsewhere.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *Client) Post(ctx context.Context, call PostCall) (out Posted) {
	c.act(ctx, "post", call, &out)
	return out
}

func (c *Client) Change(ctx context.Context, call ChangeCall) (out Result) {
	c.act(ctx, "change", call, &out)
	return out
}

func (c *Client) Tell(ctx context.Context, call TellCall) (out Result) {
	c.act(ctx, "tell", call, &out)
	return out
}

func (c *Client) Status(ctx context.Context, call StatusCall) (out Result) {
	c.act(ctx, "status", call, &out)
	return out
}

func (c *Client) Mark(ctx context.Context, call MarkCall) (out Result) {
	c.act(ctx, "mark", call, &out)
	return out
}

func (c *Client) StartRun(ctx context.Context, call StartCall) (out Started) {
	c.act(ctx, "start_run", call, &out)
	return out
}

func (c *Client) MessageRun(ctx context.Context, call RunMessageCall) (out RunMessaged) {
	c.act(ctx, "message_run", call, &out)
	return out
}

func (c *Client) InterruptRun(ctx context.Context, call InterruptCall) (out Result) {
	c.act(ctx, "interrupt_run", call, &out)
	return out
}

func (c *Client) MessageAgent(ctx context.Context, call AgentMessageCall) (out AgentMessaged) {
	c.act(ctx, "message_agent", call, &out)
	return out
}

func (c *Client) OpenChannel(ctx context.Context, call OpenCall) (out Opened) {
	c.call(ctx, "open_channel", call, &out, Result{Outcome: Later, Reason: NoAnswer})
	return out
}

func (c *Client) ShowTab(ctx context.Context, call TabCall) (out Result) {
	c.call(ctx, "show_tab", call, &out, Result{Outcome: Later, Reason: NoAnswer})
	return out
}

func (c *Client) SetBar(ctx context.Context, call BarCall) (out Result) {
	c.call(ctx, "set_bar", call, &out, Result{Outcome: Later, Reason: NoAnswer})
	return out
}

func (c *Client) ReadThread(ctx context.Context, call ReadCall) (out Thread) {
	c.read(ctx, "read_thread", call, &out)
	return out
}

func (c *Client) ReadRun(ctx context.Context, call RunCall) (out RunRead) {
	c.read(ctx, "read_run", call, &out)
	return out
}

func (c *Client) Requests(ctx context.Context, call RequestsCall) (out Requests) {
	c.read(ctx, "requests", call, &out)
	return out
}

func (c *Client) ReadTurns(ctx context.Context, call TurnsCall) (out Turns) {
	c.read(ctx, "read_turns", call, &out)
	return out
}

type traced interface{ attributes() []attribute.KeyValue }

func (c *Client) act(ctx context.Context, name string, in traced, out answer) {
	c.call(ctx, name, in, out, Result{Outcome: Uncertain, Reason: NoAnswer})
}

// read is a call that changes nothing, so one without an answer can go out again.
func (c *Client) read(ctx context.Context, name string, in traced, out answer) {
	c.call(ctx, name, in, out, Result{Outcome: Later, Reason: NoAnswer})
}

// call leaves lost in out when no answer of the bridge comes.
func (c *Client) call(ctx context.Context, name string, in traced, out answer, lost Result) {
	ctx, span := otel.Tracer(scope).Start(ctx, "chat "+name, trace.WithAttributes(in.attributes()...))
	defer span.End()
	r := out.result()
	defer func() { conclude(ctx, calls, name, r) }()
	*r = lost
	fail := func(err error, instead Result) {
		*r = instead
		span.RecordError(err)
		c.logger.WarnContext(ctx, "call a chat bridge", "call", name, "outcome", r.Outcome, "reason", r.Reason, "error", err)
	}
	body, err := json.Marshal(in)
	if err == nil && len(body) > maxBody {
		err = fmt.Errorf("the call is over %d bytes", maxBody)
	}
	if err != nil {
		fail(err, Result{Outcome: Refused, Reason: Invalid})
		return
	}
	token, err := os.ReadFile(c.tokenFile)
	if err != nil {
		fail(err, Result{Outcome: Later, Reason: Unavailable})
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+pathPrefix+name, bytes.NewReader(body))
	if err != nil {
		fail(err, Result{Outcome: Refused, Reason: Invalid})
		return
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		if e, ok := errors.AsType[*url.Error](err); ok {
			err = e.Err
		}
		if e, ok := errors.AsType[*net.OpError](err); ok && e.Op == "dial" {
			lost = Result{Outcome: Later, Reason: Unavailable}
		}
		fail(err, lost)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	// Something between the two can answer in the bridge's place, and it knows no Outcome.
	var said Result
	if err == nil && (json.Unmarshal(data, &said) != nil || said.Outcome == "" || json.Unmarshal(data, out) != nil) {
		err = fmt.Errorf("status %d without an answer of a bridge", resp.StatusCode)
	}
	if err != nil {
		fail(err, lost)
	}
}
