// Package fakea2a is a scriptable stand-in for the kagent gateway. Its behaviour copies
// what kagent did when called by hand and what its v1.1.0 source does, including the
// failure modes, so tests exercise the real contract and not an idealized one. No test
// checks the fake against a real kagent.
package fakea2a

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

// hitlExtension is spelled out rather than imported, so the fake stays an independent
// check on the wire contract.
const hitlExtension = "https://kagent.dev/extensions/hitl/v1"

// Stage is one state a task reaches. An answer moves a task to its next stage.
type Stage struct {
	State   string
	Request map[string]any
	Text    string
	// Message is the text of the status message, such as why the task failed.
	Message string
	// Artifacts, when set, are the task's artifacts in place of the one Text makes.
	Artifacts []map[string]any
	// Polls is how many GetTask calls this stage survives before moving to the next.
	Polls int
	// For is how long this stage lasts once the task reaches it, like an agent turn that
	// takes time. The first GetTask after that moves the task to its next stage.
	For time.Duration
	// Until, when set, holds the task in this stage until a GetTask finds it true.
	Until func() bool
	// Locked models a session locked by a failed suspend (kagent #3312): the task
	// reads as paused, but every answer is refused until the stage moves on.
	Locked bool
}

// Fault makes the next answer behave abnormally.
type Fault struct {
	// Accept applies the answer before returning the error, like a response lost in transit.
	Accept  bool
	Code    int
	Message string
	// Metadata is what kagent adds to the error's ErrorInfo, such as its own reason.
	Metadata map[string]string
}

// Answer is a received continuation.
type Answer struct {
	TaskID    string
	MessageID string
	Payload   map[string]any
}

type task struct {
	id, context string
	stage       int
	polls       int
	// since is when the task reached its current stage.
	since  time.Time
	stages []Stage
	// ended is the terminal state a task was forced into, or empty while its plan runs.
	ended   string
	history []map[string]any
	opening []map[string]any
	// continues is the session an opening named, or empty for one that opened a session.
	continues string
	// pauseID is the message ID of the current pause's status message.
	pauseID string
}

// Server is a fake gateway.
type Server struct {
	*httptest.Server

	mu sync.Mutex
	// Plan returns the stages for a new task, given how many tasks came before it.
	Plan func(index int) []Stage
	// PlanText, when set, replaces Plan and plans a task from its opening message's text,
	// for tasks that open concurrently in no fixed order.
	PlanText    func(text string) []Stage
	AnswerFault []Fault
	// LoseTasks makes GetTask report every task as not found, like an expired session.
	LoseTasks bool
	// Harness fails a task, as the runtime behind a claude or codex Harness does, when a
	// message is not one it accepts. See harnessAccepts.
	Harness bool

	tasks     map[string]*task
	byMessage map[string]*task
	// sessions holds each session's tasks in order. A deleted session is gone from it.
	sessions map[string][]*task
	opens    []map[string]any
	answers  []Answer
	cancels  []string
	headers  []http.Header
	gets     int
	// open holds the IDs of tasks not in a terminal state.
	open    map[string]bool
	maxOpen int
}

// MaxOpen returns the most tasks that were open at once, counting a task from its opening
// until it reaches a terminal state.
func (s *Server) MaxOpen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxOpen
}

// track records whether t is open after a call touched it. A task changes state only when
// a call touches it, so this keeps the count without rescanning every task.
func (s *Server) track(t *task) {
	switch t.state() {
	case "TASK_STATE_COMPLETED", "TASK_STATE_FAILED", "TASK_STATE_CANCELED":
		delete(s.open, t.id)
	default:
		s.open[t.id] = true
	}
	s.maxOpen = max(s.maxOpen, len(s.open))
}

// New starts a fake gateway.
func New(plan func(int) []Stage) *Server {
	s := &Server{Plan: plan, tasks: map[string]*task{}, byMessage: map[string]*task{}, sessions: map[string][]*task{}, open: map[string]bool{}}
	s.Server = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

// DeleteSession deletes a session, as kagent does when its idle TTL passes.
func (s *Server) DeleteSession(contextID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, contextID)
}

// Opens returns each new task's opening message, with the session it continued, if any.
func (s *Server) Opens() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.opens...)
}

// Answers returns the answers applied to tasks.
func (s *Server) Answers() []Answer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Answer(nil), s.answers...)
}

// Cancels returns the IDs of cancelled tasks.
func (s *Server) Cancels() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cancels...)
}

// Gets returns how many times tasks were read.
func (s *Server) Gets() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gets
}

// LastHeaders returns the headers of the most recent request.
func (s *Server) LastHeaders() http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.headers) == 0 {
		return nil
	}
	return s.headers[len(s.headers)-1]
}

// TaskState returns a task's current state.
func (s *Server) TaskState(id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tasks[id].state()
}

func (t *task) state() string {
	if t.ended != "" {
		return t.ended
	}
	return t.stages[t.stage].State
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID     any             `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// Unlock in a defer, so a panic in a handler fails its request instead of hanging every
	// later one.
	result, rpcErr, hang := func() (any, map[string]any, bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.headers = append(s.headers, r.Header.Clone())
		switch req.Method {
		case "SendMessage":
			result, rpcErr := s.send(req.Params)
			return result, rpcErr, false
		case "GetTask", "CancelTask":
			return s.taskCall(req.Method, req.Params)
		}
		return nil, rpcError(-32601, "unknown method "+req.Method, nil), false
	}()
	if hang {
		<-r.Context().Done()
		return
	}
	out := map[string]any{"jsonrpc": "2.0", "id": req.ID}
	if rpcErr != nil {
		out["error"] = rpcErr
	} else {
		out["result"] = result
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// rpcError builds the error a2a-go's JSON-RPC transport writes for kagent: the a2a reason
// for code, and kagent's metadata, in one ErrorInfo detail (ToJSONRPCError in
// internal/jsonrpc/jsonrpc.go of a2a-go v2.7.0, which kagent v1.0.1 uses, and of the
// v2.9.1 pseudo-version kagent v1.1.0 uses).
func rpcError(code int, message string, metadata map[string]string) map[string]any {
	reason, ok := reasons[code]
	if !ok {
		code, reason = -32603, "INTERNAL_ERROR"
	}
	meta := map[string]string{"timestamp": time.Now().UTC().Format(time.RFC3339)}
	maps.Copy(meta, metadata)
	info := map[string]any{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": reason, "domain": "a2a-protocol.org", "metadata": meta}
	return map[string]any{"code": code, "message": message, "data": []map[string]any{info}}
}

var reasons = map[int]string{
	-32600: "INVALID_REQUEST",
	-32601: "METHOD_NOT_FOUND",
	-32602: "INVALID_PARAMS",
	-32603: "INTERNAL_ERROR",
	-32000: "SERVER_ERROR",
	-32001: "TASK_NOT_FOUND",
	-32004: "UNSUPPORTED_OPERATION",
}

func (s *Server) send(raw json.RawMessage) (any, map[string]any) {
	var params struct {
		Message struct {
			MessageID  string           `json:"messageId"`
			TaskID     string           `json:"taskId"`
			ContextID  string           `json:"contextId"`
			Parts      []map[string]any `json:"parts"`
			Extensions []string         `json:"extensions"`
			Metadata   map[string]any   `json:"metadata"`
		} `json:"message"`
	}
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, rpcError(-32602, err.Error(), nil)
	}
	msg := params.Message
	if msg.TaskID == "" {
		if t, ok := s.byMessage[msg.MessageID]; ok {
			if !reflect.DeepEqual(t.opening, msg.Parts) || t.continues != msg.ContextID {
				return nil, rpcError(-32600, "message ID was already used with a different request", nil)
			}
			return map[string]any{"task": s.view(t)}, nil
		}
		index := len(s.opens)
		t := &task{
			id:        fmt.Sprintf("task-%d", index),
			context:   fmt.Sprintf("ctx-%d", index),
			since:     time.Now(),
			opening:   msg.Parts,
			continues: msg.ContextID,
		}
		// A new turn in a session (kagent v1.1.0, called by hand on 2026-12-19). The message ID
		// check above comes first, so a resent turn gets its task even while it runs. A session
		// that is gone, or another caller's, is not found. kagent refuses a new turn while an
		// earlier one runs, and stores nothing. A failed or cancelled turn doesn't block the
		// next. The fake also counts a paused task as running, which was not tried
		// (TestAContinuationFollowsKagentsSessionRules).
		if msg.ContextID != "" {
			earlier, ok := s.sessions[msg.ContextID]
			if !ok {
				return nil, rpcError(-32001, "task not found", nil)
			}
			if slices.ContainsFunc(earlier, func(e *task) bool { return s.open[e.id] }) {
				return nil, rpcError(-32004, "resource conflict", map[string]string{"reason": "KAGENT_TURN_ACTIVE"})
			}
			t.context = msg.ContextID
		}
		if s.PlanText != nil {
			text, _ := msg.Parts[0]["text"].(string)
			t.stages = s.PlanText(text)
		} else {
			t.stages = s.Plan(index)
		}
		t.history = append(t.history, map[string]any{"messageId": msg.MessageID, "role": "ROLE_USER"})
		s.tasks[t.id] = t
		s.track(t)
		s.byMessage[msg.MessageID] = t
		s.sessions[t.context] = append(s.sessions[t.context], t)
		s.opens = append(s.opens, map[string]any{"messageId": msg.MessageID, "parts": msg.Parts, "contextId": msg.ContextID})
		if s.Harness && !harnessAccepts(nil, msg.Parts, msg.Extensions, msg.Metadata) {
			t.ended = "TASK_STATE_FAILED"
		}
		return map[string]any{"task": s.view(t)}, nil
	}

	t, ok := s.tasks[msg.TaskID]
	if !ok {
		return nil, rpcError(-32001, "task not found", nil)
	}
	defer s.track(t)
	if t.state() == "TASK_STATE_COMPLETED" || t.ended != "" {
		return nil, rpcError(-32004, "task in a terminal state", nil)
	}
	if t.stages[t.stage].Locked {
		return nil, rpcError(-32004, "input was not accepted; retry after the session becomes available",
			map[string]string{"reason": "KAGENT_SEND_NOT_ACCEPTED", "retryAfterMs": "100"})
	}
	// A second answer while one is being applied gets a conflict.
	for _, h := range t.history {
		if h["messageId"] == msg.MessageID {
			return nil, rpcError(-32004, "resource conflict", nil)
		}
	}
	payload, _ := msg.Metadata[hitlExtension].(map[string]any)
	request := t.stages[t.stage].Request
	if s.Harness && !harnessAccepts(request, msg.Parts, msg.Extensions, msg.Metadata) {
		t.ended = "TASK_STATE_FAILED"
		return map[string]any{"task": s.view(t)}, nil
	}

	var fault *Fault
	if len(s.AnswerFault) > 0 {
		f := s.AnswerFault[0]
		s.AnswerFault = s.AnswerFault[1:]
		fault = &f
		if !f.Accept {
			return nil, rpcError(f.Code, f.Message, f.Metadata)
		}
	}

	t.history = append(t.history, map[string]any{"messageId": msg.MessageID, "role": "ROLE_USER"})
	s.answers = append(s.answers, Answer{TaskID: t.id, MessageID: msg.MessageID, Payload: payload})

	// The claude and codex runtimes fail the task on an answer to the wrong request.
	if id, _ := request["id"].(string); id != "" && payload["id"] != id {
		t.ended = "TASK_STATE_FAILED"
	} else {
		t.advance(true)
	}
	if fault != nil {
		return nil, rpcError(fault.Code, fault.Message, fault.Metadata)
	}
	return map[string]any{"task": s.view(t)}, nil
}

// taskCall answers GetTask and CancelTask. hang means the call never answers: a cancel on
// a locked session got no response until the client gave up.
func (s *Server) taskCall(method string, raw json.RawMessage) (result any, rpcErr map[string]any, hang bool) {
	var params struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, rpcError(-32602, err.Error(), nil), false
	}
	t, ok := s.tasks[params.ID]
	if !ok || s.LoseTasks {
		return nil, rpcError(-32001, "task not found", nil), false
	}
	defer s.track(t)
	switch method {
	case "GetTask":
		s.gets++
		if t.ended != "" {
			break
		}
		switch stage := t.stages[t.stage]; {
		case stage.Polls > 0:
			if t.polls++; t.polls > stage.Polls {
				t.advance(false)
			}
		case stage.For > 0 && time.Since(t.since) >= stage.For:
			t.advance(false)
		}
		if stage := t.stages[t.stage]; stage.Until != nil && stage.Until() {
			t.advance(false)
		}
	case "CancelTask":
		s.cancels = append(s.cancels, t.id)
		if t.ended == "" && t.stages[t.stage].Locked {
			return nil, nil, true
		}
		if t.ended == "" && t.state() != "TASK_STATE_COMPLETED" {
			t.ended = "TASK_STATE_CANCELED"
		}
	}
	return s.view(t), nil, false
}

func (t *task) advance(answered bool) {
	prev := t.stages[t.stage]
	t.stage++
	t.polls = 0
	t.since = time.Now()
	switch next := t.stages[t.stage]; {
	case next.Request == nil:
		t.pauseID = ""
	case !answered && prev.Request != nil && reflect.DeepEqual(prev.Request, next.Request):
		// A poll that lands on the same request is the same pause, now unlocked or
		// otherwise changed, not a new one.
		if t.pauseID == "" {
			t.pauseID = fmt.Sprintf("%s/%d", t.id, t.stage-1)
		}
	default:
		t.pauseID = fmt.Sprintf("%s/%d", t.id, t.stage)
	}
}

func (s *Server) view(t *task) map[string]any {
	status := map[string]any{"state": t.state()}
	var artifacts []map[string]any
	if t.ended == "" {
		stage := t.stages[t.stage]
		if stage.Request != nil {
			pauseID := t.pauseID
			if pauseID == "" {
				pauseID = fmt.Sprintf("%s/%d", t.id, t.stage)
			}
			status["message"] = map[string]any{
				"messageId": pauseID,
				"role":      "ROLE_AGENT",
				"metadata":  map[string]any{hitlExtension: stage.Request},
			}
		}
		if stage.Message != "" {
			status["message"] = map[string]any{"role": "ROLE_AGENT", "parts": []map[string]any{{"text": stage.Message}}}
		}
		if stage.Text != "" {
			artifacts = []map[string]any{{"parts": []map[string]any{{"text": stage.Text}}}}
		}
		if stage.Artifacts != nil {
			artifacts = stage.Artifacts
		}
	}
	return map[string]any{
		"id":        t.id,
		"contextId": t.context,
		"status":    status,
		"history":   t.history,
		"artifacts": artifacts,
	}
}

// AskUser builds the request kagent sends for one multiple-choice question.
func AskUser(id, question string, choices ...string) map[string]any {
	return map[string]any{
		"type": "ask_user_request",
		"id":   id,
		"questions": []map[string]any{{
			"question": question,
			"choices":  choices,
			"multiple": false,
		}},
	}
}

// ToolCalls builds the artifacts that kagent v1.1.0's harness saves for tool calls made at these
// times, each with its result, after a word from the agent.
func ToolCalls(at ...time.Time) []map[string]any {
	artifact := func(at time.Time, part map[string]any) map[string]any {
		return map[string]any{"metadata": map[string]any{"kagent.dev/a2a/timeline-position": at.Format(time.RFC3339Nano)}, "parts": []map[string]any{part}}
	}
	activity := func(kind string, data map[string]any) map[string]any {
		return map[string]any{"data": data, "metadata": map[string]any{"kagent.dev/a2a/part-type": kind}}
	}
	out := []map[string]any{artifact(time.Unix(0, 0), map[string]any{"text": "secret words"})}
	for i, t := range at {
		id := fmt.Sprintf("toolu_%d", i)
		out = append(out, artifact(t, activity("function_call", map[string]any{"id": id, "name": "secret_tool", "args": map[string]any{"command": "secret argument"}})),
			artifact(t.Add(time.Second), activity("function_response", map[string]any{"id": id, "name": "secret_tool", "response": map[string]any{"result": "secret result"}})))
	}
	return out
}

// ToolApproval builds the request kagent sends for one tool approval.
func ToolApproval(toolID, name string) map[string]any {
	return map[string]any{
		"type":  "tool_approval_request",
		"tools": []map[string]any{{"id": toolID, "name": name, "args": map[string]any{"path": "/tmp/x"}}},
	}
}

// harnessAccepts reports whether the runtime behind a claude or codex Harness would run a
// message sent while request is pending, or with no request pending when it is nil. It
// follows validateRequest in go/harness/runtime/a2a/executor.go and the HITL checks in
// go/api/a2a/hitl.go at kagent v1.0.1 and v1.1.0, and the claude and codex drivers' check for a blank
// prompt: a new turn is exactly one text part that isn't blank, and an answer is a HITL
// payload that decides the pending request, at most one tool at a time.
// TestHarnessAcceptsOnlyWhatKagentsHarnessAccepts checks these rules.
func harnessAccepts(request map[string]any, parts []map[string]any, extensions []string, metadata map[string]any) bool {
	if request == nil {
		if len(parts) != 1 {
			return false
		}
		text, _ := parts[0]["text"].(string)
		return strings.TrimSpace(text) != ""
	}
	payload, ok := metadata[hitlExtension].(map[string]any)
	if !ok || !slices.Contains(extensions, hitlExtension) {
		return false
	}
	switch request["type"] {
	case "tool_approval_request":
		tools, _ := request["tools"].([]map[string]any)
		approvals, _ := payload["approvals"].([]any)
		if payload["type"] != "tool_approval_response" || len(tools) != 1 || len(approvals) != 1 {
			return false
		}
		approval, _ := approvals[0].(map[string]any)
		_, reason := approval["rejection_reason"]
		return approval["id"] == tools[0]["id"] && (approval["approved"] != true || !reason)
	case "ask_user_request":
		questions, _ := request["questions"].([]map[string]any)
		answers, _ := payload["answers"].([]any)
		if payload["type"] != "ask_user_response" || payload["id"] != request["id"] || len(answers) != len(questions) {
			return false
		}
		for i, a := range answers {
			values, _ := a.(map[string]any)["answer"].([]any)
			if len(values) == 0 || questions[i]["multiple"] != true && len(values) != 1 {
				return false
			}
		}
		return true
	}
	return false
}
