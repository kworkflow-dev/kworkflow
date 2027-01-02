package kagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// taskAtPause is the status kagent v1.0.0-rc3 returned at a pause.
const taskAtPause = `{"jsonrpc":"2.0","id":"get","result":{
  "id":"t1","contextId":"c1",
  "status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{
    "messageId":"m","role":"ROLE_AGENT","taskId":"t1",
    "extensions":["https://kagent.dev/extensions/hitl/v1"],
    "metadata":{"https://kagent.dev/extensions/hitl/v1":{
      "id":"adk-1","type":"ask_user_request",
      "questions":[{"question":"Which database?","choices":["PostgreSQL","MySQL"],"multiple":false}]}},
    "parts":[{"text":"Which database?"}]}},
  "history":[{"messageId":"open-1","role":"ROLE_USER","parts":[{"text":"hi"}]}],
  "artifacts":[{"artifactId":"a","parts":[{"text":"first"},{"data":{"name":"ask_user"}}]},{"parts":[{"text":"CHOSEN: PostgreSQL"}]}]
}}`

func serve(t *testing.T, body string, check func(*http.Request, map[string]any)) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if check != nil {
			check(r, req)
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return &Client{BaseURL: srv.URL}
}

func TestGetTaskDecodesARealPause(t *testing.T) {
	c := serve(t, taskAtPause, nil)
	task, err := c.GetTask(context.Background(), "ns", "agent", "t1")
	if err != nil {
		t.Fatal(err)
	}
	req, err := task.PendingRequest()
	if err != nil || req == nil {
		t.Fatalf("PendingRequest = %v, %v", req, err)
	}
	if req.Key() != "m" || req.ID != "adk-1" || req.Type != TypeAskUserRequest || req.Questions[0].Choices[1] != "MySQL" {
		t.Errorf("request = %+v", req)
	}
	if !task.HasMessage("open-1") || task.HasMessage("other") {
		t.Error("HasMessage is wrong")
	}
	if got := task.FinalText(); got != "CHOSEN: PostgreSQL" {
		t.Errorf("FinalText = %q", got)
	}
}

// A messageId in the payload never wins: PendingRequest takes it from the status message,
// so a payload that names another one can't steer the key.
func TestPendingRequestIgnoresAMessageIDInThePayload(t *testing.T) {
	c := serve(t, `{"jsonrpc":"2.0","id":"get","result":{"id":"t1","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{
		"messageId":"real","role":"ROLE_AGENT",
		"metadata":{"`+HITLExtension+`":{"messageId":"forged","id":"r1","type":"ask_user_request",
		"questions":[{"question":"Q?","choices":["A"],"multiple":false}]}}}}}}`, nil)
	task, err := c.GetTask(context.Background(), "ns", "agent", "t1")
	if err != nil {
		t.Fatal(err)
	}
	req, err := task.PendingRequest()
	if err != nil || req == nil {
		t.Fatalf("PendingRequest = %v, %v", req, err)
	}
	if req.MessageID != "real" || req.Key() != "real" {
		t.Errorf("MessageID = %q, Key = %q, want both %q", req.MessageID, req.Key(), "real")
	}
}

// A tool call's arguments pass through Temporal twice, into the task and into its memo, before
// a person sees them.
func TestAToolCallShowsEveryDigit(t *testing.T) {
	const args = `{"amount":78,"orders":[1234567890123456789,18446744073709551615]}`
	c := serve(t, `{"jsonrpc":"2.0","id":"get","result":{"id":"t1","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"m1","parts":[],
		"metadata":{"`+HITLExtension+`":{"type":"tool_approval_request","tools":[{"id":"call-1","name":"refund","args":`+args+`}]}}}}}}`, nil)
	task, err := c.GetTask(context.Background(), "ns", "agent", "t1")
	if err != nil {
		t.Fatal(err)
	}
	req, err := task.PendingRequest()
	if err != nil || req == nil {
		t.Fatalf("PendingRequest = %v, %v", req, err)
	}
	for range 2 {
		b, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		req = &Request{}
		if err := json.Unmarshal(b, req); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := json.Marshal(req.Tools[0].Args); err != nil || string(got) != args {
		t.Errorf("args = %s, %v, want %s", got, err, args)
	}
}

// claudeHarnessReply is the end of a task Claude Code ran on kagent v1.0.1's claude
// harness: a tool call, then the reply streamed as one artifact of many text parts.
const claudeHarnessReply = `{"id":"t1","contextId":"c1","status":{"state":"TASK_STATE_COMPLETED"},
  "artifacts":[
    {"artifactId":"a1","parts":[{"data":{"args":{"skill":"kagent-skills:review-rules"},"id":"toolu_1","name":"Skill"},
      "metadata":{"kagent.dev/a2a/part-type":"function_call"}}]},
    {"artifactId":"a2","parts":[{"text":"Risk: low |"},{"text":" Confidence: 0."},{"text":"93"},{"text":"\n\nNo findings."},
      {"text":" The diff only"},{"text":" rewords prose in"},{"text":" ` + "`" + `"},{"text":"docs/operations.md` + "`" + `"},
      {"text":" and ` + "`" + `docs/agent-"},{"text":"authored-workflows.md"},{"text":"` + "`" + `. It"},{"text":" chang"},
      {"text":"es no facts, commands,"},{"text":" links or code"},{"text":". The PR body's"},{"text":" checklist is"},
      {"text":" present,"},{"text":" and its description"},{"text":" of the changes matches the di"},
      {"text":"ff. I read no"},{"text":" other files."}]}]}`

// structuredOutputReply is a task from an agent with an output schema on kagent v1.1.0,
// marshalled with the a2a-go version kagent pins. The Go ADK executor's
// transformStructuredOutput replaces the final artifact's parts with the one part that
// NewStructuredOutputPart builds.
const structuredOutputReply = `{"id":"t1","artifacts":[{"artifactId":"a1","parts":[{"text":"Let me read the issue first."}]},
  {"artifactId":"a2","parts":[{"data":{"files":["internal/x.go"],"plan":"Add a retry."},"mediaType":"application/json",
    "metadata":{"kagent.dev/a2a/output-schema-sha256":"9f2c"}}]}],"contextId":"c1","status":{"state":"TASK_STATE_COMPLETED"}}`

func TestFinalTextIsTheWholeLastReply(t *testing.T) {
	for _, tc := range []struct {
		name, task, want string
	}{{
		name: "a reply streamed in chunks",
		task: claudeHarnessReply,
		want: "Risk: low | Confidence: 0.93\n\nNo findings. The diff only rewords prose in `docs/operations.md` and " +
			"`docs/agent-authored-workflows.md`. It changes no facts, commands, links or code. The PR body's checklist " +
			"is present, and its description of the changes matches the diff. I read no other files.",
	}, {
		name: "a reply in one part",
		task: `{"artifacts":[{"parts":[{"text":"{\"risk\":\"low\"}"}]}]}`,
		want: `{"risk":"low"}`,
	}, {
		name: "text around a tool call in one artifact",
		task: `{"artifacts":[{"parts":[{"text":"Checking "},{"data":{"name":"get_pods"}},{"text":"done."}]}]}`,
		want: "Checking done.",
	}, {
		name: "only the last artifact with text",
		task: `{"artifacts":[{"parts":[{"text":"Let me look."}]},{"parts":[{"data":{"name":"get_pods"}}]},
			{"parts":[{"text":"All "},{"text":"healthy."}]},{"parts":[{"data":{"name":"done"}}]}]}`,
		want: "All healthy.",
	}, {
		name: "reasoning left out",
		task: `{"artifacts":[{"parts":[{"text":"The user wants JSON.","metadata":{"kagent.dev/a2a/thought":true}},
			{"text":"{\"risk\":\"low\"}"}]},{"parts":[{"text":"Done thinking.","metadata":{"kagent.dev/a2a/thought":true}}]}]}`,
		want: `{"risk":"low"}`,
	}, {
		name: "a whitespace-only artifact after the reply",
		task: `{"artifacts":[{"parts":[{"text":"All "},{"text":"healthy."}]},{"parts":[{"data":{"name":"get_pods"}}]},
			{"parts":[{"text":"\n"},{"text":" "}]}]}`,
		want: "All healthy.",
	}, {
		name: "a structured-output reply",
		task: structuredOutputReply,
		want: `{"files":["internal/x.go"],"plan":"Add a retry."}`,
	}, {
		name: "a structured-output reply that isn't an object",
		task: `{"artifacts":[{"parts":[{"text":"Listing."}]},{"parts":[{"data":["a","b"],"mediaType":"application/json",
			"metadata":{"kagent.dev/a2a/output-schema-sha256":"9f2c"}}]}]}`,
		want: `["a","b"]`,
	}, {
		name: "JSON data without a schema digest left out",
		task: `{"artifacts":[{"parts":[{"text":"All healthy."}]},{"parts":[{"data":{"name":"get_pods"},"mediaType":"application/json"}]}]}`,
		want: "All healthy.",
	}, {
		name: "no text",
		task: `{"artifacts":[{"parts":[{"data":{"name":"get_pods"}}]}]}`,
		want: "",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var task Task
			if err := json.Unmarshal([]byte(tc.task), &task); err != nil {
				t.Fatal(err)
			}
			if got := task.FinalText(); got != tc.want {
				t.Errorf("FinalText = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAFailuresReasonIsCutTo4KiB(t *testing.T) {
	var task Task
	reason := strings.Repeat("x", 4095) + "é and more"
	if err := json.Unmarshal([]byte(`{"status":{"state":"TASK_STATE_FAILED","message":{"parts":[{"text":"`+reason+`"}]}}}`), &task); err != nil {
		t.Fatal(err)
	}
	if got := task.StatusText(); got != reason[:4095] {
		t.Errorf("kept %d bytes, want 4095, which leave out the half of a character", len(got))
	}
}

func TestFinalTextOfAChunkedJSONReplyParses(t *testing.T) {
	var task Task
	err := json.Unmarshal([]byte(`{"artifacts":[{"parts":[{"text":"{\"ri"},{"text":"sk\": \"hi"},{"text":"gh\", \"summ"},
		{"text":"ary\": \"Dele"},{"text":"tes the bucket.\"}"}]}]}`), &task)
	if err != nil {
		t.Fatal(err)
	}
	var data map[string]string
	if err := json.Unmarshal([]byte(task.FinalText()), &data); err != nil {
		t.Fatalf("FinalText %q is not JSON: %v", task.FinalText(), err)
	}
	if data["risk"] != "high" || data["summary"] != "Deletes the bucket." {
		t.Errorf("data = %v", data)
	}
}

func TestSendAnswerWireShape(t *testing.T) {
	var got map[string]any
	var ext, path string
	c := serve(t, `{"result":{"task":{"id":"t1","status":{"state":"TASK_STATE_WORKING"}}}}`, func(r *http.Request, req map[string]any) {
		got, ext, path = req, r.Header.Get("A2A-Extensions"), r.URL.Path
	})
	err := c.SendAnswer(context.Background(), "ns", "agent", "t1", "c1", "m2", Answer{Type: TypeAskUserResponse, RequestID: "adk-1", Answers: [][]string{{"PostgreSQL"}}})
	if err != nil {
		t.Fatal(err)
	}
	if ext != HITLExtension {
		t.Errorf("missing extension header, got %q", ext)
	}
	if path != "/agents/ns/agent" {
		t.Errorf("path = %q", path)
	}
	msg := got["params"].(map[string]any)["message"].(map[string]any)
	if msg["taskId"] != "t1" || msg["contextId"] != "c1" || msg["messageId"] != "m2" || msg["role"] != "ROLE_USER" {
		t.Errorf("message = %v", msg)
	}
	if exts := msg["extensions"].([]any); len(exts) != 1 || exts[0] != HITLExtension {
		t.Errorf("extensions = %v", exts)
	}
	payload := msg["metadata"].(map[string]any)[HITLExtension].(map[string]any)
	answers := payload["answers"].([]any)[0].(map[string]any)["answer"].([]any)
	if payload["type"] != string(TypeAskUserResponse) || payload["id"] != "adk-1" || answers[0] != "PostgreSQL" {
		t.Errorf("payload = %v", payload)
	}
}

func TestSendAnswerToolApprovalShape(t *testing.T) {
	var got map[string]any
	c := serve(t, `{"result":{"task":{"id":"t1"}}}`, func(_ *http.Request, req map[string]any) { got = req })
	err := c.SendAnswer(context.Background(), "ns", "a", "t1", "c1", "m", Answer{Type: TypeToolApprovalResponse, Approvals: map[string]bool{"tool-2": false, "tool-1": false}, Reason: "too risky"})
	if err != nil {
		t.Fatal(err)
	}
	msg := got["params"].(map[string]any)["message"].(map[string]any)
	payload := msg["metadata"].(map[string]any)[HITLExtension].(map[string]any)
	approvals := payload["approvals"].([]any)
	first := approvals[0].(map[string]any)
	if payload["type"] != string(TypeToolApprovalResponse) || first["id"] != "tool-1" || first["approved"] != false || first["rejection_reason"] != "too risky" {
		t.Errorf("payload = %v", payload)
	}
	// A retry must send the same bytes, so the approvals are in a fixed order.
	if len(approvals) != 2 || approvals[1].(map[string]any)["id"] != "tool-2" {
		t.Errorf("approvals = %v", approvals)
	}
	if err := c.SendAnswer(context.Background(), "ns", "a", "t1", "c1", "m", Answer{}); err == nil {
		t.Error("an answer without a type must not be sent")
	}
}

func TestNestedIsPresenceOnly(t *testing.T) {
	for raw, want := range map[string]bool{`{}`: false, `{"nested":null}`: false, `{"nested":false}`: false, `{"nested":{"subagent_name":"x"}}`: true, `{"nested":true}`: true} {
		var r Request
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			t.Fatal(err)
		}
		if r.Nested != want {
			t.Errorf("%s: Nested = %v", raw, r.Nested)
		}
	}
}

// errorBody is a kagent gateway error as a2a-go's JSON-RPC transport writes it.
// ToJSONRPCError (internal/jsonrpc/jsonrpc.go:145 in a2a-go v2.7.0, which kagent v1.0.1
// pins, and :196 in v2.9.1-0.20261201104143-51ce24fbaeea, which kagent v1.1.0 pins) appends
// one ErrorInfo detail (errordetails/errordetails.go:43-65 in both): the a2a reason for
// the error's code, domain a2a-protocol.org, and metadata holding a timestamp plus what
// kagent set with WithErrorInfoMeta. kagent's gateway serves JSON-RPC through
// a2asrv.NewJSONRPCHandler (go/core/internal/a2agateway/http.go:33 at both versions).
func errorBody(code int, message, reason string, metadata map[string]string) string {
	meta := map[string]string{"timestamp": "2026-12-18T00:00:00Z"}
	maps.Copy(meta, metadata)
	body, _ := json.Marshal(map[string]any{"error": map[string]any{"code": code, "message": message, "data": []any{
		map[string]any{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": reason, "domain": "a2a-protocol.org", "metadata": meta},
	}}})
	return string(body)
}

// The "captured" rows are bodies kagent v1.1.0 returned on 2026-12-18, from a kind cluster
// installed with kagent install and agents on the kagent-default Harness. The rest are built
// by errorBody from the errors in go/core/internal/service/session/interactions.go at
// kagent v1.1.0, unless a row says otherwise.
func TestErrorClassificationMatchesKagentsErrors(t *testing.T) {
	tests := []struct {
		name string
		body string
		want Reason
	}{
		// Captured: GetTask of an unknown ID.
		{"not found", `{"error":{"code":-32001,"message":"task not found","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-18T23:32:35Z"},"reason":"TASK_NOT_FOUND"}]}}`, ReasonTaskNotFound},
		// Captured: a message without the HITL payload to a task whose turn failed.
		{"terminal", `{"error":{"code":-32004,"message":"executor setup failed: failed to load exec ctx: task in a terminal state \"TASK_STATE_FAILED\": this operation is not supported","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-18T23:30:46Z"},"reason":"UNSUPPORTED_OPERATION"}]}}`, ReasonTerminal},
		// Captured: an answer to that task.
		{"answer to an ended task", `{"error":{"code":-32602,"message":"HITL decision requires a task that waits for input","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-18T23:30:46Z"},"reason":"INVALID_PARAMS"}]}}`, ReasonUnknown},
		// ErrSendNotAccepted, line 348, and line 247 at v1.0.1.
		{"session locked", errorBody(-32004, "input was not accepted; retry after the session becomes available", "UNSUPPORTED_OPERATION",
			map[string]string{"reason": "KAGENT_SEND_NOT_ACCEPTED", "retryAfterMs": "100"}), ReasonSessionLocked},
		// ErrRuntimeRecovering, line 343.
		{"recovering", errorBody(-32004, "input was not accepted; the runtime is recovering from a crash", "UNSUPPORTED_OPERATION",
			map[string]string{"reason": "KAGENT_SEND_NOT_ACCEPTED", "state": "RECOVERING", "retryAfterMs": "1000"}), ReasonNotAccepted},
		// Captured: a second message to a task whose turn waits on its model.
		{"turn active", `{"error":{"code":-32004,"message":"resource conflict","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"reason":"KAGENT_TURN_ACTIVE","timestamp":"2026-12-18T23:29:27Z"},"reason":"UNSUPPORTED_OPERATION"}]}}`, ReasonConflict},
		// interactionStoreError on database.ErrConflict, line 662, and line 457 at v1.0.1.
		{"conflict", errorBody(-32004, "resource conflict", "UNSUPPORTED_OPERATION", nil), ReasonConflict},
		// The conflict kagent v1.0.0-rc3 returned, which had no details.
		{"conflict without details", `{"error":{"code":-32004,"message":"resource conflict"}}`, ReasonConflict},
		// Captured: a message to a session during kagent agent session upgrade.
		{"lifecycle operation", `{"error":{"code":-32004,"message":"Session cannot accept work during a lifecycle operation","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-18T23:32:10Z"},"reason":"UNSUPPORTED_OPERATION"}]}}`, ReasonNotAccepted},
		// ErrRuntimeCrashed, line 365.
		{"runtime crashed", errorBody(-32603, "The runtime crashed before this turn completed.", "INTERNAL_ERROR",
			map[string]string{"reason": "KAGENT_RUNTIME_CRASHED"}), ReasonRuntimeCrashed},
		// Captured: an opening that reused a message ID with different text.
		{"message ID reused", `{"error":{"code":-32600,"message":"message ID was already used with a different request","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-18T23:29:22Z"},"reason":"INVALID_REQUEST"}]}}`, ReasonMessageIDReused},
		// Captured on 2026-12-19: a send whose contextId is not a UUID.
		{"invalid session", `{"jsonrpc":"2.0","id":"q4-m2","error":{"code":-32600,"message":"Session identifier is invalid","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-19T07:59:21Z"},"reason":"INVALID_REQUEST"}]}}`, ReasonInvalidSession},
		{"another invalid request", errorBody(-32600, "message context does not match task", "INVALID_REQUEST", nil), ReasonUnknown},
		// The gateway's ReasonRuntimeUnavailable: the turn may still finish.
		{"runtime unavailable", errorBody(-32603, "failed", "INTERNAL_ERROR", map[string]string{"reason": "KAGENT_RUNTIME_UNAVAILABLE"}), ReasonUnknown},
		// A kagent reason we don't know yet falls back to TASK_NOT_FOUND, and to nothing else.
		{"unknown kagent reason", errorBody(-32001, "task not found", "TASK_NOT_FOUND", map[string]string{"reason": "KAGENT_SOMETHING_NEW"}), ReasonTaskNotFound},
		{"unknown kagent refusal", errorBody(-32004, "input was not accepted", "UNSUPPORTED_OPERATION", map[string]string{"reason": "KAGENT_SOMETHING_NEW"}), ReasonUnknown},
		{"reason after other details", `{"error":{"code":-32001,"message":"x","data":[{"@type":"y"},{"reason":"TASK_NOT_FOUND"}]}}`, ReasonTaskNotFound},
		{"unclassified", `{"error":{"code":-32000,"message":"internal"}}`, ReasonUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := serve(t, tt.body, nil).GetTask(context.Background(), "n", "a", "t")
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := ReasonOf(err); got != tt.want {
				t.Fatalf("ReasonOf = %q, want %q (%v)", got, tt.want, err)
			}
		})
	}
	if ReasonOf(context.Canceled) != ReasonUnknown {
		t.Error("a non-gateway error has no reason")
	}
}

func TestToolApprovalKey(t *testing.T) {
	r := Request{Tools: []Tool{{ID: "a"}, {ID: "b"}}}
	if r.Key() != "a,b" {
		t.Errorf("Key = %q", r.Key())
	}
}

func TestKeyPrefersMessageID(t *testing.T) {
	if r := (Request{MessageID: "m1", ID: "r1", Tools: []Tool{{ID: "a"}}}); r.Key() != "m1" {
		t.Errorf("Key = %q, want the message ID", r.Key())
	}
	if r := (Request{ID: "r1"}); r.Key() != "r1" {
		t.Errorf("Key = %q, want the request ID", r.Key())
	}
}

func TestCredentials(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte("first\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var auth, user string
	c := serve(t, `{"result":{"id":"t"}}`, func(r *http.Request, _ map[string]any) {
		auth, user = r.Header.Get("Authorization"), r.Header.Get("X-User-Id")
	})
	c.Tokens, c.UserID = TokenFile(file), "dev"
	if _, err := c.GetTask(context.Background(), "n", "a", "t"); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer first" || user != "dev" {
		t.Errorf("auth = %q, user = %q", auth, user)
	}
	// Projected tokens rotate, so the file must be read on every call.
	if err := os.WriteFile(file, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetTask(context.Background(), "n", "a", "t"); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer second" {
		t.Errorf("token not re-read: %q", auth)
	}
}

func TestACallIsAClientSpanThatCarriesTheTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	var traceparent string
	c := serve(t, taskAtPause, func(r *http.Request, _ map[string]any) { traceparent = r.Header.Get("traceparent") })
	c.HTTP = &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport,
		otelhttp.WithTracerProvider(tp), otelhttp.WithPropagators(propagation.TraceContext{}))}
	ctx, activity := tp.Tracer("test").Start(context.Background(), "activity")
	if _, err := c.GetTask(ctx, "ns", "agent", "t1"); err != nil {
		t.Fatal(err)
	}
	activity.End()

	spans := rec.Ended()
	if len(spans) != 2 || spans[0].SpanKind() != trace.SpanKindClient || spans[0].Parent().SpanID() != activity.SpanContext().SpanID() {
		t.Fatalf("spans = %v", spans)
	}
	call := spans[0].SpanContext()
	if want := fmt.Sprintf("00-%s-%s-01", call.TraceID(), call.SpanID()); traceparent != want {
		t.Errorf("traceparent = %q, want %q", traceparent, want)
	}
}

// agentevals groups sessions by trace, so each message to an agent gets a trace of its own,
// linked both ways to the activity span that sent it.
func TestASendStartsALinkedAgentTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	replies := map[string]string{
		"a task":           `{"result":{"task":{"id":"t1","contextId":"c1"}}}`,
		"a JSON-RPC error": `{"error":{"code":-32603,"message":"boom"}}`,
		"not a task":       `{"result":"not a task"}`,
	}
	for reply, body := range replies {
		var traceparent string
		c := serve(t, body, func(r *http.Request, _ map[string]any) { traceparent = r.Header.Get("traceparent") })
		c.HTTP = &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport,
			otelhttp.WithTracerProvider(tp), otelhttp.WithPropagators(propagation.TraceContext{}))}
		sends := map[string]func(context.Context) error{
			"SendOpening": func(ctx context.Context) error {
				_, err := c.SendOpening(ctx, "ns", "agent", Turn{MessageID: "open-1"}, "go", nil)
				return err
			},
			"SendAnswer": func(ctx context.Context) error {
				return c.SendAnswer(ctx, "ns", "agent", "t1", "c1", "answer-1", Answer{Type: TypeAskUserResponse, RequestID: "adk-1", Answers: [][]string{{"yes"}}})
			},
		}
		for op, send := range sends {
			name := op + " answered with " + reply
			rec.Reset()
			ctx, activity := tp.Tracer("test").Start(context.Background(), "activity")
			err := send(ctx)
			activity.End()
			failed := reply != "a task"
			if (err != nil) != failed {
				t.Fatalf("%s: err = %v", name, err)
			}

			run := activity.SpanContext().TraceID()
			var step, call, root sdktrace.ReadOnlySpan
			for _, s := range rec.Ended() {
				switch {
				case s.Name() == "activity":
					step = s
				case s.SpanKind() == trace.SpanKindClient:
					call = s
				default:
					root = s
				}
			}
			if call == nil || root == nil {
				t.Fatalf("%s: spans = %v, want the activity, an agent root and its HTTP call", name, rec.Ended())
			}
			agent := root.SpanContext().TraceID()
			if agent == run || root.Parent().IsValid() || call.Parent().SpanID() != root.SpanContext().SpanID() {
				t.Errorf("%s: the agent call is not in a new trace: root %v parent %v, call parent %v", name, root.SpanContext(), root.Parent(), call.Parent())
			}
			if want := fmt.Sprintf("00-%s-%s-01", agent, call.SpanContext().SpanID()); traceparent != want {
				t.Errorf("%s: traceparent = %q, want %q", name, traceparent, want)
			}
			if links := root.Links(); len(links) != 1 || links[0].SpanContext.SpanID() != activity.SpanContext().SpanID() {
				t.Errorf("%s: links = %v, want one to the activity span", name, links)
			}
			got := ""
			for _, a := range step.Attributes() {
				if a.Key == "kworkflow.agent.trace_id" {
					got = a.Value.AsString()
				}
			}
			if got != agent.String() {
				t.Errorf("%s: activity kworkflow.agent.trace_id = %q, want %q", name, got, agent)
			}
			if isError := root.Status().Code == codes.Error; isError != failed {
				t.Errorf("%s: agent root status = %v, want error %t", name, root.Status(), failed)
			}
		}
	}
}

// A pause carries a request only while the task is input-required and the request is in the
// HITL extension. A malformed request is an error, never "no request".
func TestPendingRequestOnlyOnAStructuredPause(t *testing.T) {
	hitl := map[string]any{HITLExtension: map[string]any{"id": "adk-1", "type": "ask_user_request"}}
	pause := func(state State, metadata map[string]any) *Task {
		var task Task
		task.Status.State = state
		task.Status.Message = &Message{Metadata: metadata}
		return &task
	}
	if req, err := pause(StateInputRequired, hitl).PendingRequest(); err != nil || req == nil || req.Key() != "adk-1" {
		t.Errorf("an input-required task with a HITL request: %+v, %v", req, err)
	}
	if req, err := pause("TASK_STATE_WORKING", hitl).PendingRequest(); req != nil || err != nil {
		t.Errorf("a working task: %+v, %v; want no request", req, err)
	}
	if req, err := pause(StateInputRequired, map[string]any{"other": 1}).PendingRequest(); req != nil || err != nil {
		t.Errorf("a pause without the HITL extension: %+v, %v; want no request", req, err)
	}
	malformed := map[string]any{HITLExtension: map[string]any{"id": "adk-1", "questions": "which?"}}
	if req, err := pause(StateInputRequired, malformed).PendingRequest(); err == nil {
		t.Errorf("a malformed HITL request: %+v; want an error", req)
	}
}

func TestTerminalStates(t *testing.T) {
	for state, want := range map[State]bool{
		StateCompleted: true, StateFailed: true, StateCanceled: true, StateRejected: true,
		StateInputRequired: false, StateAuthRequired: false, "TASK_STATE_WORKING": false, "TASK_STATE_SUBMITTED": false,
	} {
		if state.IsTerminal() != want {
			t.Errorf("%s.IsTerminal() = %v", state, !want)
		}
	}
}

// Every send asks kagent to return at once, so a call never waits on the agent's work, and
// an opening sent again for a retry is the same bytes, which kagent needs to return the
// original task.
func TestSendOpeningWireShape(t *testing.T) {
	var bodies []string
	var params map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		var req map[string]any
		_ = json.Unmarshal(b, &req)
		params = req["params"].(map[string]any)
		_, _ = w.Write([]byte(`{"result":{"task":{"id":"t1","contextId":"c1"}}}`))
	}))
	t.Cleanup(srv.Close)
	c := &Client{BaseURL: srv.URL}
	data := map[string]any{"title": "Fix it", "number": 7, "labels": []string{"a", "b"}}
	for range 2 {
		task, err := c.SendOpening(context.Background(), "ns", "agent", Turn{MessageID: "open-1"}, "Review the PR", data)
		if err != nil {
			t.Fatal(err)
		}
		if task.ID != "t1" || task.ContextID != "c1" {
			t.Errorf("task = %+v", task)
		}
	}
	if bodies[0] != bodies[1] {
		t.Errorf("a retried opening changed:\n%s\n%s", bodies[0], bodies[1])
	}
	if cfg, _ := params["configuration"].(map[string]any); cfg["returnImmediately"] != true {
		t.Errorf("configuration = %v, want returnImmediately", params["configuration"])
	}
	msg := params["message"].(map[string]any)
	if msg["messageId"] != "open-1" || msg["role"] != "ROLE_USER" || msg["taskId"] != nil {
		t.Errorf("message = %v", msg)
	}
	want := "Review the PR\n\n" + dataPreamble + "```json\n{\n  \"labels\": [\n    \"a\",\n    \"b\"\n  ],\n  \"number\": 7,\n  \"title\": \"Fix it\"\n}\n```"
	if parts := msg["parts"].([]any); len(parts) != 1 || parts[0].(map[string]any)["text"] != want {
		t.Errorf("parts = %v, want one text part:\n%s", parts, want)
	}

	if _, err := c.SendOpening(context.Background(), "ns", "agent", Turn{MessageID: "open-2"}, "Review the PR", nil); err != nil {
		t.Fatal(err)
	}
	if parts := params["message"].(map[string]any)["parts"].([]any); len(parts) != 1 {
		t.Errorf("an opening without data has parts %v, want the text alone", parts)
	}
	if msg := params["message"].(map[string]any); msg["contextId"] != nil {
		t.Errorf("an opening without a session names one: %v", msg)
	}

	// A continuation names the session and never the earlier task, which has ended.
	if _, err := c.SendOpening(context.Background(), "ns", "agent", Turn{MessageID: "open-3", ContextID: "c1"}, "Revise it", nil); err != nil {
		t.Fatal(err)
	}
	if msg := params["message"].(map[string]any); msg["contextId"] != "c1" || msg["taskId"] != nil {
		t.Errorf("continuation = %v, want contextId c1 and no taskId", msg)
	}
}

// A blank message reaches no agent, with or without data, because the prompt would be
// empty or the data alone.
func TestSendOpeningRefusesABlankMessage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("an opening reached the gateway: %s", r.URL)
	}))
	t.Cleanup(srv.Close)
	c := &Client{BaseURL: srv.URL}
	for _, text := range []string{"", " \n\t"} {
		for _, data := range []map[string]any{nil, {"diff": "remember the deploy password"}} {
			_, err := c.SendOpening(context.Background(), "ns", "agent", Turn{MessageID: "open"}, text, data)
			if !errors.Is(err, ErrBlankMessage) || !strings.Contains(err.Error(), "ns/agent") {
				t.Errorf("text %q, data %v: error = %v, want ErrBlankMessage naming the agent", text, data, err)
			}
		}
	}
}

// With a token source that fails, nothing reaches the gateway: a call never goes out
// without the identity it should carry.
func TestACallWithoutItsTokenIsNotSent(t *testing.T) {
	sent := false
	c := serve(t, `{"result":{"id":"t"}}`, func(*http.Request, map[string]any) { sent = true })
	c.Tokens = TokenFile(filepath.Join(t.TempDir(), "missing"))
	if _, err := c.GetTask(context.Background(), "n", "a", "t"); err == nil {
		t.Error("GetTask succeeded without its token")
	}
	if sent {
		t.Error("the call reached the gateway without its token")
	}
}

// A proxy in front of kagent can answer with a page instead of JSON-RPC. That is an
// unclassified error, so the caller retries it, and it names the HTTP status.
func TestANonJSONResponseIsAnUnclassifiedError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "<html>Bad Gateway</html>", http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	_, err := (&Client{BaseURL: srv.URL}).GetTask(context.Background(), "n", "a", "t")
	if err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("err = %v, want one naming HTTP 502", err)
	}
	if ReasonOf(err) != ReasonUnknown {
		t.Errorf("ReasonOf = %q, want unclassified", ReasonOf(err))
	}
}

func TestRefusedOnlyForErrorsKagentSendsBeforeATask(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"kagent can't authenticate the caller", http.StatusUnauthorized, "Unauthorized\n", true},
		{"a share token is not allowed", http.StatusForbidden, "Forbidden\n", true},
		{"a proxy timed out a later attempt", http.StatusRequestTimeout, "Request Timeout\n", false},
		{"a proxy limited a later attempt's rate", http.StatusTooManyRequests, "Too Many Requests\n", false},
		{"the gateway could not parse the request", http.StatusOK, `{"error":{"code":-32700,"message":"parse error"}}`, true},
		{"the runtime may reject params after accepting the message", http.StatusOK, `{"error":{"code":-32602,"message":"invalid params"}}`, false},
		{"the agent is missing or the accepted task is unreadable", http.StatusOK, `{"error":{"code":-32001,"message":"task not found"}}`, false},
		{"the request conflicts with an accepted message", http.StatusOK, `{"error":{"code":-32600,"message":"invalid request"}}`, false},
		{"the runtime may refuse the caller after accepting the message", http.StatusOK, `{"error":{"code":-31403,"message":"unauthorized"}}`, false},
		{"a proxy lost kagent's answer", http.StatusBadGateway, "<html>Bad Gateway</html>", false},
		{"kagent failed while handling it", http.StatusOK, `{"error":{"code":-32603,"message":"internal error"}}`, false},
		{"the session was busy", http.StatusOK, `{"error":{"code":-32004,"message":"Session cannot accept work during a lifecycle operation"}}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			t.Cleanup(srv.Close)
			_, err := (&Client{BaseURL: srv.URL}).SendOpening(context.Background(), "n", "a", Turn{MessageID: "m"}, "hi", nil)
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := Refused(err); got != tt.want {
				t.Errorf("Refused(%v) = %v, want %v", err, got, tt.want)
			}
		})
	}
}

func TestToolCalls(t *testing.T) {
	const early, late = "2030-01-02T09:00:00.5Z", "2030-01-02T09:05:00Z"
	artifact := func(at string, parts ...string) string {
		return fmt.Sprintf(`{"metadata":{"kagent.dev/a2a/timeline-position":%q},"parts":[%s]}`, at, strings.Join(parts, ","))
	}
	part := func(kind, id string) string {
		return fmt.Sprintf(`{"data":{"id":%q,"name":"Bash"},"metadata":{"kagent.dev/a2a/part-type":%q}}`, id, kind)
	}
	call := func(id string) string { return part("function_call", id) }
	for name, tt := range map[string]struct {
		artifacts []string
		count     int
		latest    string
	}{
		"none":                    {nil, 0, ""},
		"text and thoughts":       {[]string{artifact(late, `{"text":"Hm.","metadata":{"kagent.dev/a2a/thought":true}}`, `{"text":"Done."}`)}, 0, ""},
		"a result isn't a call":   {[]string{artifact(early, call("a")), artifact(late, part("function_response", "a"))}, 1, early},
		"a result alone":          {[]string{artifact(late, part("function_response", "a"))}, 0, ""},
		"two calls in one event":  {[]string{artifact(late, `{"text":"Both."}`, call("a"), call("b"))}, 2, late},
		"a call saved twice":      {[]string{artifact(early, call("a")), artifact(late, call("a"))}, 1, early},
		"calls without an ID":     {[]string{artifact(early, call("")), artifact(late, call(""))}, 2, late},
		"out of order":            {[]string{artifact(late, call("a")), artifact(early, call("b"))}, 2, late},
		"a runtime with no times": {[]string{`{"parts":[` + call("a") + `]}`, artifact("soon", call("b"))}, 0, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var task Task
			if err := json.Unmarshal([]byte(`{"artifacts":[`+strings.Join(tt.artifacts, ",")+`]}`), &task); err != nil {
				t.Fatal(err)
			}
			count, latest := task.ToolCalls()
			want, _ := time.Parse(time.RFC3339Nano, tt.latest)
			if count != tt.count || !latest.Equal(want) {
				t.Errorf("ToolCalls() = %d, %v, want %d, %v", count, latest, tt.count, want)
			}
		})
	}
}

func TestACancelThatDidNotEndTheTaskFails(t *testing.T) {
	for state, over := range map[string]bool{
		"TASK_STATE_CANCELED": true, "TASK_STATE_COMPLETED": true, "TASK_STATE_FAILED": true, "TASK_STATE_REJECTED": true,
		"TASK_STATE_WORKING": false, "TASK_STATE_INPUT_REQUIRED": false, "": false,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":"cancel","result":{"id":"t","status":{"state":%q}}}`, state)
		}))
		err := (&Client{BaseURL: srv.URL}).CancelTask(t.Context(), "ns", "agent", "t")
		srv.Close()
		if (err == nil) != over {
			t.Errorf("a cancel that left the task in %q returned %v", state, err)
		}
	}
}

// TestWorkLeavesOutInputsAndResults has a task with reasoning, calls with several inputs and results. Work keeps the
// words, the order, the first named input of each call and whether it failed. Only a part with no kind and no mark of reasoning,
// whatever its value, has words of the agent. The text of any other part is not shown, and a result that is only an error, as a call that waits for a person's approval answers, is
// not the end of its call.
func TestWorkLeavesOutInputsAndResults(t *testing.T) {
	artifact := func(parts ...string) string { return `{"parts":[` + strings.Join(parts, ",") + `]}` }
	call := func(id, name, args string) string {
		return fmt.Sprintf(`{"data":{"id":%q,"name":%q,"args":%s},"metadata":{"kagent.dev/a2a/part-type":"function_call"}}`, id, name, args)
	}
	response := func(id string, failed bool) string {
		return fmt.Sprintf(`{"data":{"id":%q,"response":{"isError":%t,"result":"SECRET RESULT"}},"metadata":{"kagent.dev/a2a/part-type":"function_response"}}`, id, failed)
	}
	var task Task
	if err := json.Unmarshal([]byte(`{"artifacts":[`+strings.Join([]string{
		artifact(`{"text":"private reasoning","metadata":{"kagent.dev/a2a/thought":true}}`, `{"text":"  I'll look.  "}`),
		artifact(call("a", "Read", `{"file_path":"x.go","offset":3,"content":"SECRET CONTENT"}`)),
		artifact(call("b", "Bash", `{"description":"d","command":"go test","timeout":5}`)),
		artifact(call("c", "Task", `{"prompt":"SECRET PROMPT"}`)),
		artifact(`{"text":"UNKNOWN KIND","metadata":{"kagent.dev/a2a/part-type":"function_result"}}`, `{"text":"TOOL OUTPUT","metadata":{"kagent.dev/a2a/part-type":"tool_output"}}`),
		artifact(`{"text":"STRING THOUGHT","metadata":{"kagent.dev/a2a/thought":"true"}}`, `{"text":"NUMBER THOUGHT","metadata":{"kagent.dev/a2a/thought":1}}`, `{"text":"  Not a thought.  ","metadata":{"kagent.dev/a2a/thought":false}}`),
		artifact(call("d", "Bash", `{"command":"rm -rf build"}`)),
		artifact(call("g", "Grep", `{"path":"internal","pattern":"TODO"}`), call("h", "Glob", `{"path":"src","pattern":"*.go"}`)),
		artifact(call("i", "Search", `{"path":"src","query":"who"}`), call("j", "Fetch", `{"url":"https://x.io","path":"src"}`)),
		artifact(`{"text":"SECRET RESULT AS TEXT","metadata":{"kagent.dev/a2a/part-type":"function_response"},"data":{"id":"c","response":{"isError":false}}}`),
		artifact(`{"data":{"id":"d","response":{"error":"This tool call requires confirmation."}},"metadata":{"kagent.dev/a2a/part-type":"function_response"}}`),
		artifact(response("a", false), response("b", true)),
		artifact(call("a", "Read", `{"file_path":"again.go"}`)),
		artifact(`{"text":"Then."}`),
	}, ",")+`]}`), &task); err != nil {
		t.Fatal(err)
	}
	want := []Work{
		{Text: "I'll look."},
		{Call: &ToolUse{ID: "a", Name: "Read", Input: "x.go", Done: true}},
		{Call: &ToolUse{ID: "b", Name: "Bash", Input: "go test", Done: true, Failed: true}},
		{Call: &ToolUse{ID: "c", Name: "Task", Done: true}},
		{Text: "Not a thought."},
		{Call: &ToolUse{ID: "d", Name: "Bash", Input: "rm -rf build"}},
		{Call: &ToolUse{ID: "g", Name: "Grep", Input: "TODO"}},
		{Call: &ToolUse{ID: "h", Name: "Glob", Input: "*.go"}},
		{Call: &ToolUse{ID: "i", Name: "Search", Input: "who"}},
		{Call: &ToolUse{ID: "j", Name: "Fetch", Input: "src"}},
		{Text: "Then."},
	}
	if got := task.Work(); !reflect.DeepEqual(got, want) {
		t.Errorf("Work() = %+v, want %+v", got, want)
	}
}
